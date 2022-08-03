use anyhow::{Context, Result};
use glib::MainContext;
use gst::glib;
use gst::prelude::*;
use gst::traits::{ElementExt, GstBinExt, PadExt};
use gst::{Element, GhostPad, Pipeline};
use std::collections::HashMap;
use tokio::sync::{mpsc, oneshot};

/// Command to the publishing task
///
/// Sent from the signaling task or gstreamer callbacks
enum Command {
    /// Create a publishing webrtcbin
    CreateWebRtc {
        tx: mpsc::Sender<MediaToSignalingMessage>,
    },
    /// Send a message to the signaling with the given id
    /// used from the message bus callbacke
    SendToSignalingTask(u64, MediaToSignalingMessage),

    /// Send an SDP answer to a webrtcbin object
    WebRtcReceiveAnswer(u64, String),
}

/// Message sent from the publishing task to the signaling task
#[derive(Debug)]
pub enum MediaToSignalingMessage {
    Created { id: u64, offer: String },
    Candidate { mline: u32, candidate: String },
    EndOfCandidates,
}

/// Handle to the publishing pipeline which is managed inside a task
///
/// Sends commands to the glib task which is handling the gstreamer pipeline
#[derive(Clone)]
pub struct PublishingPipelineHandle {
    tx: mpsc::Sender<Command>,
}

impl PublishingPipelineHandle {
    /// Create a new publishing pipeline an return Self
    ///
    /// The pipeline is being controlled on a glib task
    pub async fn create_pipeline(context: MainContext) -> Self {
        // oneshot channel to notify when pipeline is created
        let (tx_created, rx_created) = oneshot::channel();

        // Spawn the actual pipeline task
        context.spawn(async move {
            let (tx, p) = PublishingPipeline::new();
            tx_created.send(tx).expect("create was cancelled");

            // Run the pipeline until the end!
            p.run().await
        });

        // Wait for pipeline creation
        let tx = rx_created.await.expect("pipeline creation failed");

        Self { tx }
    }

    pub async fn create_publish(&self) -> mpsc::Receiver<MediaToSignalingMessage> {
        let (tx, rx) = mpsc::channel(32);

        // Discard result, rx.await will fail since the sender will be dropped if the publishing task is gone
        let _ = self.tx.send(Command::CreateWebRtc { tx }).await;

        rx
    }

    pub async fn receive_answer(&self, id: u64, answer: String) -> Result<()> {
        self.tx
            .send(Command::WebRtcReceiveAnswer(id, answer))
            .await
            .ok()
            .context("failed to send ReceiveAnswer message")
    }
}

/// The pipeline which runs on the glib runtime
struct PublishingPipeline {
    next_id: u64,
    map: HashMap<u64, (Element, mpsc::Sender<MediaToSignalingMessage>)>,
    pipeline: Pipeline,
    rx: mpsc::Receiver<Command>,
}

impl Drop for PublishingPipeline {
    fn drop(&mut self) {
        self.pipeline.set_state(gst::State::Null).unwrap();
    }
}

impl PublishingPipeline {
    fn new() -> (mpsc::Sender<Command>, Self) {
        // Create initial pipline
        // it contains 2 data generators for video and audio which are shared between all webrtcbin using a tee
        let pipeline = gst::parse_launch(
            r#"
            videotestsrc is-live=true pattern=ball ! vp8enc deadline=1 ! tee name=video-tee
            audiotestsrc is-live=true volume=0.02 freq=300 ! opusenc ! tee name=audio-tee
        "#,
        )
        .unwrap();

        let pipeline = pipeline
            .downcast::<gst::Pipeline>()
            .expect("not a pipeline");

        let (tx, rx) = mpsc::channel(128);

        {
            // Get the pipeline bus and register a watch
            // The watch listens for all events on  the pipeline and sends commands back to our task

            let bus = pipeline.bus().unwrap();
            let tx = tx.clone();
            bus.add_watch_local(move |_, msg| {
                let do_continue = true;

                if let gst::MessageView::PropertyNotify(property) = msg.view() {
                    let (obj, name, value) = property.get();

                    // Watch for ice-gathering state changes
                    if name == "ice-gathering-state" {
                        let obj_name = obj.name();

                        // Get the id of the webrtcbin by splitting the name at ':'
                        let id = if obj_name.starts_with("publish:") {
                            if let Some((_, id)) = obj_name.split_once(':') {
                                id.parse::<u64>().ok()
                            } else {
                                None
                            }
                        } else {
                            None
                        };

                        // Convert the value in the property event to the WebRTCICEGatheringState and compare it
                        // If its `Complete` send a `EndOfCandidates` to the signaling task
                        if let Some(id) = id {
                            if let Some(value) = value.and_then(|value| {
                                value.get::<gst_webrtc::WebRTCICEGatheringState>().ok()
                            }) {
                                if value == gst_webrtc::WebRTCICEGatheringState::Complete {
                                    tx.blocking_send(Command::SendToSignalingTask(
                                        id,
                                        MediaToSignalingMessage::EndOfCandidates,
                                    ))
                                    .ok();
                                }
                            }
                        }
                    }
                }

                Continue(do_continue)
            })
            .unwrap();
        }

        let ret = Self {
            next_id: 0,
            map: HashMap::new(),
            pipeline,
            rx,
        };

        (tx, ret)
    }

    /// Receive events from `rx` and process them
    async fn run(mut self) {
        while let Some(msg) = self.rx.recv().await {
            match msg {
                Command::CreateWebRtc { tx } => {
                    // Register new client by creating an id and inserting the sender into
                    // the tx_map so messages can be sent later
                    let id = self.next_id;
                    self.next_id += 1;

                    let name = format!("publish:{id}");

                    let bin = gst::parse_bin_from_description(&format!(r#"
                        webrtcbin name={name}
                                          
                        queue name=video-payloader !
                            rtpvp8pay  !
                            capsfilter caps="application/x-rtp,media=video,encoding-name=VP8,payload=120" !
                            queue !
                            {name}.

                        queue name=audio-payloader !
                            rtpopuspay pt=97  !
                            capsfilter caps="application/x-rtp,media=audio,encoding-name=OPUS,payload=97" !
                            queue !
                            {name}.

                    "#), false).unwrap();

                    // Pause pipeline for our modification (TODO: is this needed?)
                    self.pipeline.set_state(gst::State::Paused).unwrap();

                    // Add the newly created publish bin
                    self.pipeline.add(&bin).unwrap();

                    // Get payloaders and their sink inside the bin
                    let audio_payloader = bin.by_name("audio-payloader").unwrap();
                    let video_payloader = bin.by_name("video-payloader").unwrap();
                    let audio_payloader_sink = audio_payloader.static_pad("sink").unwrap();
                    let video_payloader_sink = video_payloader.static_pad("sink").unwrap();

                    // Add ghostpads to the bin which link to the payloader sinks
                    let audio_payloader_sink_ghost =
                        GhostPad::with_target(None, &audio_payloader_sink).unwrap();
                    let video_payloader_sink_ghost =
                        GhostPad::with_target(None, &video_payloader_sink).unwrap();
                    bin.add_pad(&audio_payloader_sink_ghost).unwrap();
                    bin.add_pad(&video_payloader_sink_ghost).unwrap();

                    // Request src-pads from the tee
                    let audio_tee = self.pipeline.by_name("audio-tee").unwrap();
                    let video_tee = self.pipeline.by_name("video-tee").unwrap();
                    let audio_tee_src = audio_tee.request_pad_simple("src_%u").unwrap();
                    let video_tee_src = video_tee.request_pad_simple("src_%u").unwrap();

                    // Link the newly created srcpads from the tee -> ghostpads in the bin
                    audio_tee_src.link(&audio_payloader_sink_ghost).unwrap();
                    video_tee_src.link(&video_payloader_sink_ghost).unwrap();

                    // Get the webrtcbin
                    let webrtcbin = bin.by_name(&name).unwrap();

                    // https://www.w3.org/TR/webrtc/#rtcbundlepolicy-enum
                    webrtcbin.set_property_from_str("bundle-policy", "max-bundle");

                    // Add property notify watch to webrtcbin to get notified when ice-connection-state changes
                    webrtcbin.add_property_notify_watch(None, true);

                    // Register the new webrtcbin in our map
                    self.map.insert(id, (webrtcbin.clone(), tx.clone()));

                    // Register callback in the webrtcbin
                    webrtcbin.connect(
                        "on-negotiation-needed",
                        true,
                        webrtcbin_on_negotiation_needed(webrtcbin.clone(), id, tx.clone()),
                    );

                    // Handle ice candidates generated by the webrtcbin and send them to the signaling task
                    webrtcbin.connect("on-ice-candidate", true, move |values| {
                        let mline = values[1].get::<u32>().expect("mline_index is guint");
                        let candidate = values[2].get::<String>().expect("candidate is gchararray");

                        tx.blocking_send(MediaToSignalingMessage::Candidate { mline, candidate })
                            .unwrap();

                        None
                    });

                    // Resume pipeline
                    self.pipeline.set_state(gst::State::Playing).unwrap();
                }
                Command::SendToSignalingTask(id, msg) => {
                    // Just forward the message to the appropriate task
                    if let Some((_, tx)) = self.map.get(&id) {
                        tx.send(msg).await.ok();
                    }
                }
                Command::WebRtcReceiveAnswer(id, answer) => {
                    // Call `set-remote-description` on the webrtcbin with the given id
                    if let Some((webrtcbin, _)) = self.map.get(&id) {
                        let answer = gst_webrtc::WebRTCSessionDescription::new(
                            gst_webrtc::WebRTCSDPType::Answer,
                            gst_sdp::SDPMessage::parse_buffer(answer.as_bytes()).unwrap(),
                        );

                        webrtcbin.emit_by_name::<()>(
                            "set-remote-description",
                            &[&answer, &None::<gst::Promise>],
                        );
                    }
                }
            }
        }
    }
}

fn webrtcbin_on_negotiation_needed(
    webrtcbin: Element,
    id: u64,
    tx: mpsc::Sender<MediaToSignalingMessage>,
) -> impl Fn(&[glib::Value]) -> Option<glib::Value> {
    move |_| {
        // Create the callback which is called when create-offer is completed
        let on_create_offer = {
            // Clone webrtcbin and tx once to move it into the Promise
            let tx = tx.clone();
            let webrtcbin = webrtcbin.clone();

            gst::Promise::with_change_func(move |offer| {
                //  ON CREATE OFFER CALLBACK

                // Get the (just created) SDP offer
                let offer = offer
                    .unwrap()
                    .unwrap()
                    .get::<gst_webrtc::WebRTCSessionDescription>("offer")
                    .unwrap();

                //  Set the offer as local description
                webrtcbin
                    .emit_by_name::<()>("set-local-description", &[&offer, &None::<gst::Promise>]);

                // Send SDP offer to the signaling task
                tx.blocking_send(MediaToSignalingMessage::Created {
                    id,
                    offer: offer.sdp().to_string(),
                })
                .unwrap();
            })
        };

        // Call create-offer
        webrtcbin.emit_by_name::<()>("create-offer", &[&None::<gst::Structure>, &on_create_offer]);

        None
    }
}
