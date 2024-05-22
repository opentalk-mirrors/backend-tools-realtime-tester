use crate::metrics::Metrics;
use crate::settings::Settings;
use anyhow::{Context as _, Result};
use gst::bus::BusWatchGuard;
use gst::glib::ControlFlow;
use gst::glib::{self, WeakRef};
use gst::traits::{ElementExt, GstBinExt, PadExt};
use gst::{prelude::*, ClockTime, SystemClock};
use gst::{Element, GhostPad, Pipeline};
use opentelemetry::Context;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// Command to the media task
///
/// Sent from the signaling task or gstreamer callbacks
#[derive(Debug)]
enum Command {
    /// Create a media publish webrtcbin
    WebRtcCreatePublish {
        /// Channel to send events related to the created webrtcbin to
        tx: mpsc::UnboundedSender<MediaToSignalingMessage>,
    },

    /// Send a message to the signaling with the given id
    /// used from the message bus callbacke
    SendToSignalingTask(u64, MediaToSignalingMessage),

    /// Send a SDP answer to a webrtcbin object
    WebRtcReceiveAnswer(u64, String),

    /// Send a SDP candidate - participant, candidate, mlineindex
    WebRtcReceiveCandidate(u64, Option<String>, String, u64),

    /// Send a SDP end-of-candidates - participant, mlineindex
    WebRtcReceiveEndOfCandidates(u64, Option<String>, u64),

    /// Create subscription for given id, participant_id and SDP offer
    WebRtcCreateSubscription(u64, String, String),

    /// Remove the subscription with the given id and participant_id
    WebRtcRemoveSubscription(u64, String),
}

/// Message sent from the publishing task to the signaling task
#[derive(Debug)]
pub enum MediaToSignalingMessage {
    PublishCreated {
        id: u64,
        offer: String,
    },
    Candidate {
        target: Target,
        mline: u32,
        candidate: String,
    },
    EndOfCandidates(Target),
    SubscriptionCreated {
        participant_id: String,
        answer: String,
    },
    MediaReceived {
        participant_id: String,
        media_type: String,
    },
}

#[derive(Debug)]
pub enum Target {
    /// Targeting the publish webrtc stream
    Publish,
    /// Targeting the subscribe webrtcstream for the given participant_id
    Subscribe(String),
}

/// Handle to the media pipeline which is managed inside a task
///
/// Sends commands to the glib task which is running the gstreamer pipeline
#[derive(Clone)]
pub struct MediaPipelineHandle {
    tx: mpsc::UnboundedSender<Command>,
}

impl MediaPipelineHandle {
    /// Create a new pipeline and return Self
    ///
    /// The pipeline is being run on a glib task
    pub async fn create_pipeline(settings: Arc<Settings>, metrics: Arc<Metrics>) -> Self {
        // oneshot channel to notify when pipeline is created
        let (tx_created, rx_created) = oneshot::channel();

        // Spawn the actual pipeline task
        std::thread::spawn(move || {
            let (tx, p) = MediaPipeline::new(settings, metrics);
            tx_created.send(tx).expect("create was cancelled");

            // Run the pipeline until the end!
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(p.run());
        });

        // Wait for pipeline creation
        let tx = rx_created.await.expect("pipeline creation failed");

        Self { tx }
    }

    /// Instruct the media task to create a publish webrtc object
    pub async fn create_publish(&self) -> Result<mpsc::UnboundedReceiver<MediaToSignalingMessage>> {
        let (tx, rx) = mpsc::unbounded_channel();

        // Discard result, rx.await will fail since the sender will be dropped if the media task is gone
        self.tx
            .send(Command::WebRtcCreatePublish { tx })
            .ok()
            .context("Failed to send WebRtcCreatedPublish command")?;

        Ok(rx)
    }

    /// Send a SDP answer to a publish webrtc connection
    pub async fn receive_answer(&self, id: u64, answer: String) -> Result<()> {
        self.tx
            .send(Command::WebRtcReceiveAnswer(id, answer))
            .ok()
            .context("failed to send WebRtcReceiveAnswer message")
    }

    /// Send a SDP answer to a publish webrtc connection
    pub async fn receive_candidate(
        &self,
        id: u64,
        participant_id: Option<String>,
        candidate: String,
        mlineindex: u64,
    ) -> Result<()> {
        self.tx
            .send(Command::WebRtcReceiveCandidate(
                id,
                participant_id,
                candidate,
                mlineindex,
            ))
            .ok()
            .context("failed to send WebRtcReceiveCandidate message")
    }

    /// Send a SDP answer to a publish webrtc connection
    pub async fn receive_end_of_candidates(
        &self,
        id: u64,
        participant_id: Option<String>,
        mlineindex: u64,
    ) -> Result<()> {
        self.tx
            .send(Command::WebRtcReceiveEndOfCandidates(
                id,
                participant_id,
                mlineindex,
            ))
            .ok()
            .context("failed to send WebRtcReceiveAnswer message")
    }

    /// Create a webrtc subscription
    pub async fn create_subscribe(
        &self,
        id: u64,
        participant_id: String,
        offer: String,
    ) -> Result<()> {
        self.tx
            .send(Command::WebRtcCreateSubscription(id, participant_id, offer))
            .ok()
            .context("failed to send WebRtcCreateSubscription message")
    }

    /// Remove a webrtc subscription
    pub async fn remove_subscribe(&self, id: u64, participant_id: String) -> Result<()> {
        self.tx
            .send(Command::WebRtcRemoveSubscription(id, participant_id))
            .ok()
            .context("failed to send WebRtcRemoveSubscription message")
    }
}

/// The pipeline which runs on the glib runtime
struct MediaPipeline {
    metrics: Arc<Metrics>,

    next_client_id: u64,

    /// Mapping of client ids to related data like their publish-webrtcbin
    /// and channel to send them messages
    clients: HashMap<u64, Client>,

    /// GStreamer pipeline in which all the magic happens
    _watch_guard: BusWatchGuard,
    pipeline: Pipeline,

    /// Command receiver
    rx: mpsc::UnboundedReceiver<Command>,
}

struct Client {
    publish_webrtcbin: Element,
    tx: mpsc::UnboundedSender<MediaToSignalingMessage>,

    subscriptions: HashMap<String, Subscription>,
}

struct Subscription {
    bin: gst::Bin,
    webrtcbin: Element,
    // Last packets (received, lost)
    last_stats: Arc<Mutex<HashMap<String, gst::Structure>>>,
}

impl Drop for MediaPipeline {
    fn drop(&mut self) {
        self.pipeline.set_state(gst::State::Null).unwrap();
    }
}

impl MediaPipeline {
    fn new(
        settings: Arc<Settings>,
        metrics: Arc<Metrics>,
    ) -> (mpsc::UnboundedSender<Command>, Self) {
        // Create initial pipeline
        // it contains 2 data generators for video and audio which are shared between all webrtcbin using a tee
        let pipeline = gst::parse_launch(
            &format!(r#"
            videotestsrc is-live=true pattern={} ! video/x-raw,width={},height={} ! vp8enc ! tee name=video-tee allow-not-linked=true
            audiotestsrc is-live=true volume=0.02 freq=300 ! opusenc ! tee name=audio-tee allow-not-linked=true
            "#, settings.stress.media.video_pattern, settings.stress.media.video_width, settings.stress.media.video_height),
        )
        .unwrap();

        let pipeline = pipeline
            .downcast::<gst::Pipeline>()
            .expect("not a pipeline");

        let system_clock = SystemClock::obtain();
        pipeline.use_clock(Some(&system_clock));
        pipeline.set_base_time(ClockTime::ZERO);
        pipeline.set_start_time(None);

        pipeline.set_state(gst::State::Playing).unwrap();

        let (tx, rx) = mpsc::unbounded_channel();

        // Get the pipeline bus and register a watch
        // The watch listens for all events on  the pipeline and sends commands back to our task

        let bus = pipeline.bus().unwrap();
        let tx_clone = tx.clone();
        let pipeline_weak = pipeline.downgrade();
        let watch_guard = bus
            .add_watch(move |_, msg| {
                match msg.view() {
                    gst::MessageView::Latency(_) => {
                        if let Some(pipeline) = pipeline_weak.upgrade() {
                            let _ = pipeline.recalculate_latency();
                        }
                    }
                    gst::MessageView::PropertyNotify(property) => {
                        let (obj, name, value) = property.get();

                        // Watch for ice-gathering state changes
                        if name == "ice-gathering-state" {
                            let obj_name = obj.name();

                            // Get the id and target of the webrtcbin by splitting the name at ':'
                            let id = if obj_name.starts_with("publish:") {
                                if let Some((_, id)) = obj_name.split_once(':') {
                                    Some((id.parse::<u64>().unwrap(), Target::Publish))
                                } else {
                                    None
                                }
                            } else if obj_name.starts_with("subscribe:") {
                                let mut split = obj_name.split(':');

                                // Parse subscribe:{id}:{participant_id} to {id} and {participant_id}
                                let _ = split.next().unwrap();
                                let id = split.next().unwrap();
                                let id = id.parse::<u64>().unwrap();
                                let participant_id = split.next().unwrap();

                                Some((id, Target::Subscribe(participant_id.into())))
                            } else {
                                None
                            };

                            // Convert the value in the property event to the WebRTCICEGatheringState and compare it
                            // If its `Complete` send a `EndOfCandidates` to the signaling task
                            if let Some((id, target)) = id {
                                if let Some(value) = value.and_then(|value| {
                                    value.get::<gst_webrtc::WebRTCICEGatheringState>().ok()
                                }) {
                                    if value == gst_webrtc::WebRTCICEGatheringState::Complete {
                                        tx_clone
                                            .send(Command::SendToSignalingTask(
                                                id,
                                                MediaToSignalingMessage::EndOfCandidates(target),
                                            ))
                                            .unwrap();
                                    }
                                }
                            }
                        }
                    }
                    gst::MessageView::Element(event) => {
                        let src_element = if let Some(src_element) = event.src() {
                            src_element
                        } else {
                            return ControlFlow::Continue;
                        };

                        if !src_element.name().starts_with("debugspy") {
                            return ControlFlow::Continue;
                        }

                        let structure = if let Some(structure) = event.structure() {
                            structure
                        } else {
                            return ControlFlow::Continue;
                        };

                        let caps = if let Ok(caps) = structure.get::<gst::Caps>("caps") {
                            caps
                        } else {
                            return ControlFlow::Continue;
                        };

                        let caps = if let Some(caps) = caps.structure(0) {
                            caps
                        } else {
                            return ControlFlow::Continue;
                        };

                        if caps.name() != "application/x-rtp" {
                            return ControlFlow::Continue;
                        }

                        let media = if let Ok(media) = caps.get::<String>("media") {
                            media
                        } else {
                            return ControlFlow::Continue;
                        };

                        if let Some((_, subscribe_name)) = src_element.name().split_once('-') {
                            src_element.set_property("silent", true);

                            let mut split = subscribe_name.split(':');
                            // Parse subscribe:{id}:{participant_id} to {id} and {participant_id}
                            let _ = split.next().unwrap();
                            let id = split.next().unwrap();
                            let id = id.parse::<u64>().unwrap();
                            let participant_id = split.next().unwrap();

                            tx_clone
                                .send(Command::SendToSignalingTask(
                                    id,
                                    MediaToSignalingMessage::MediaReceived {
                                        participant_id: participant_id.into(),
                                        media_type: media,
                                    },
                                ))
                                .unwrap();
                        }
                    }
                    _ => {}
                }

                ControlFlow::Continue
            })
            .unwrap();

        let ret = Self {
            metrics,
            next_client_id: 0,
            clients: HashMap::new(),
            _watch_guard: watch_guard,
            pipeline,
            rx,
        };

        (tx, ret)
    }

    async fn run(mut self) {
        let mut interval = tokio::time::interval(Duration::from_secs(1));

        loop {
            tokio::select! {
                _ = interval.tick() => self.collect_metrics(),
                msg = self.rx.recv() => {
                    match msg {
                        Some(msg) => self.handle_msg(msg).await,
                        None => return,
                    }
                }
            }
        }
    }

    fn collect_metrics(&self) {
        for (&id, client) in &self.clients {
            let webrtcbin = &client.publish_webrtcbin;

            self.publisher_metrics(id, webrtcbin);

            for subscription in client.subscriptions.values() {
                self.subscriber_metrics(
                    id,
                    &subscription.webrtcbin,
                    subscription.last_stats.clone(),
                );
            }
        }
    }

    fn publisher_metrics(&self, id: u64, webrtcbin: &Element) {
        for pad in webrtcbin.pads() {
            let metrics = self.metrics.clone();

            let on_stats = gst::Promise::with_change_func(move |stats| {
                let stats = stats.unwrap().unwrap();
                let fields = stats.fields().map(|f| f.as_str()).collect::<Vec<&str>>();

                for field in fields {
                    if !field.starts_with("rtp-remote-inbound-stream-stats_") {
                        continue;
                    }

                    let stats: gst::Structure = stats.get(field).unwrap();

                    let fraction_lost: f64 = stats.get("fraction-lost").unwrap();

                    let id_attr = opentelemetry::Key::new("id").i64(id as _);

                    metrics.webrtc_publisher_packet_loss_fraction.record(
                        &Context::current(),
                        fraction_lost,
                        &[id_attr],
                    );
                }
            });

            webrtcbin.emit_by_name::<()>("get-stats", &[&pad, &on_stats]);
        }
    }

    fn subscriber_metrics(
        &self,
        id: u64,
        webrtcbin: &Element,
        last_stats: Arc<Mutex<HashMap<String, gst::Structure>>>,
    ) {
        for pad in webrtcbin.pads() {
            let last_stats = last_stats.clone();
            let metrics = self.metrics.clone();

            let on_stats = gst::Promise::with_change_func(move |stats| {
                let stats = stats.unwrap().unwrap();
                let fields = stats.fields().map(|f| f.as_str()).collect::<Vec<&str>>();

                for field in fields {
                    if !field.starts_with("rtp-inbound-stream-stats_") {
                        continue;
                    }

                    let mut last_stats = last_stats.lock().unwrap();

                    let (last_received, last_lost) = last_stats
                        .get(field)
                        .map(|stats| {
                            let last_received: u64 = stats.get("packets-received").unwrap();
                            let last_lost: i64 = stats.get("packets-lost").unwrap();

                            (last_received, last_lost)
                        })
                        .unwrap_or_default();

                    let stats: gst::Structure = stats.get(field).unwrap();

                    let received: u64 = stats.get("packets-received").unwrap();
                    let lost: i64 = stats.get("packets-lost").unwrap();

                    last_stats.insert(field.into(), stats);

                    let lost = (lost - last_lost) as f64;
                    let received = (received - last_received) as f64;

                    if lost == 0.0 && received == 0.0 {
                        return;
                    }

                    let fraction_lost = lost / (received + lost);

                    let id_attr = opentelemetry::Key::new("id").i64(id as _);

                    metrics.webrtc_subscriber_packet_loss_fraction.record(
                        &Context::current(),
                        fraction_lost,
                        &[id_attr],
                    );
                }
            });

            webrtcbin.emit_by_name::<()>("get-stats", &[&pad, &on_stats]);
        }
    }

    /// Receive events from `rx` and process them
    async fn handle_msg(&mut self, msg: Command) {
        match msg {
            Command::WebRtcCreatePublish { tx } => {
                // Register new client by creating an id and inserting the sender into
                // the tx_map so messages can be sent later
                let id = self.next_client_id;
                self.next_client_id += 1;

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

                // Add the newly created publish bin
                self.pipeline.add(&bin).unwrap();

                // Get payloaders and their sink inside the bin
                let audio_payloader = bin.by_name("audio-payloader").unwrap();
                let video_payloader = bin.by_name("video-payloader").unwrap();
                let audio_payloader_sink = audio_payloader.static_pad("sink").unwrap();
                let video_payloader_sink = video_payloader.static_pad("sink").unwrap();

                // Add ghostpads to the bin which link to the payloader sinks
                let audio_payloader_sink_ghost =
                    GhostPad::builder_with_target(&audio_payloader_sink)
                        .unwrap()
                        .name("audio-sink")
                        .build();
                let video_payloader_sink_ghost =
                    GhostPad::builder_with_target(&video_payloader_sink)
                        .unwrap()
                        .name("video-sink")
                        .build();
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
                self.clients.insert(
                    id,
                    Client {
                        publish_webrtcbin: webrtcbin.clone(),
                        tx: tx.clone(),
                        subscriptions: HashMap::new(),
                    },
                );

                // Register callback in the webrtcbin
                webrtcbin.connect(
                    "on-negotiation-needed",
                    true,
                    webrtcbin_on_negotiation_needed(webrtcbin.downgrade(), id, tx.clone()),
                );

                // Handle ice candidates generated by the webrtcbin and send them to the signaling task
                webrtcbin.connect("on-ice-candidate", true, move |values| {
                    let mline = values[1].get::<u32>().expect("mline_index is guint");
                    let candidate = values[2].get::<String>().expect("candidate is gchararray");

                    tx.send(MediaToSignalingMessage::Candidate {
                        target: Target::Publish,
                        mline,
                        candidate,
                    })
                    .unwrap();

                    None
                });

                bin.set_state(gst::State::Playing).unwrap();
            }
            Command::SendToSignalingTask(id, msg) => {
                // Just forward the message to the appropriate task
                if let Some(client) = self.clients.get(&id) {
                    let _ = client.tx.send(msg);
                }
            }
            Command::WebRtcReceiveAnswer(id, answer) => {
                // Call `set-remote-description` on the webrtcbin with the given id
                if let Some(client) = self.clients.get(&id) {
                    let answer = gst_webrtc::WebRTCSessionDescription::new(
                        gst_webrtc::WebRTCSDPType::Answer,
                        gst_sdp::SDPMessage::parse_buffer(answer.as_bytes()).unwrap(),
                    );

                    client.publish_webrtcbin.emit_by_name::<()>(
                        "set-remote-description",
                        &[&answer, &None::<gst::Promise>],
                    );
                }
            }
            Command::WebRtcCreateSubscription(id, participant_id, offer) => {
                if let Some(client) = self.clients.get_mut(&id) {
                    let name = format!("subscribe:{id}:{participant_id}");

                    // Create a new pipeline for the subscription. This just discard both video and audio streams
                    //
                    // To have some fun with the received data one can use autovideo and autoaudiosink like:
                    //
                    // {name}. ! rtpvp8depay ! vp8dec ! autovideosink
                    // {name}. ! rtpopusdepay ! opusdec ! autoaudiosink
                    let bin = gst::parse_bin_from_description(
                        &format!(
                            r#"
                                webrtcbin name={name}

                                {name}. ! debugspy name=debugspy1-{name} ! fakesink
                                {name}. ! debugspy name=debugspy2-{name} ! fakesink
                                "#
                        ),
                        false,
                    )
                    .unwrap();

                    // Add bin to current pipeline
                    self.pipeline.add(&bin).unwrap();

                    let webrtcbin = bin.by_name(&name).unwrap();

                    // https://www.w3.org/TR/webrtc/#rtcbundlepolicy-enum
                    webrtcbin.set_property_from_str("bundle-policy", "max-bundle");

                    // Add property notify watch to webrtcbin to get notified when ice-connection-state changes
                    webrtcbin.add_property_notify_watch(None, true);

                    //  Parse SDP offer
                    let offer = gst_webrtc::WebRTCSessionDescription::new(
                        gst_webrtc::WebRTCSDPType::Offer,
                        gst_sdp::SDPMessage::parse_buffer(offer.as_bytes()).unwrap(),
                    );

                    // Set element in the bin to playing
                    bin.set_state(gst::State::Playing).unwrap();

                    // Set remote offer as remote description
                    webrtcbin.emit_by_name::<()>(
                        "set-remote-description",
                        &[&offer, &None::<gst::Promise>],
                    );

                    // Create on-create callback
                    let on_create_answer = {
                        let tx = client.tx.clone();
                        let webrtcbin = webrtcbin.clone();
                        let participant_id = participant_id.clone();

                        gst::Promise::with_change_func(move |answer| {
                            //  ON CREATE ANSWER CALLBACK

                            // Get the (just created) SDP answer
                            let answer = answer
                                .unwrap()
                                .unwrap()
                                .get::<gst_webrtc::WebRTCSessionDescription>("answer")
                                .unwrap();

                            // Set the answer as local description
                            webrtcbin.emit_by_name::<()>(
                                "set-local-description",
                                &[&answer, &None::<gst::Promise>],
                            );

                            // Send SDP offer to the signaling task
                            tx.send(MediaToSignalingMessage::SubscriptionCreated {
                                participant_id,
                                answer: answer.sdp().to_string(),
                            })
                            .unwrap();
                        })
                    };

                    // Call create-answer
                    webrtcbin.emit_by_name::<()>(
                        "create-answer",
                        &[&None::<gst::Structure>, &on_create_answer],
                    );

                    client.subscriptions.insert(
                        participant_id,
                        Subscription {
                            bin,
                            webrtcbin,
                            last_stats: Default::default(),
                        },
                    );
                }
            }
            Command::WebRtcRemoveSubscription(id, participant_id) => {
                if let Some(client) = self.clients.get_mut(&id) {
                    if let Some(subscription) = client.subscriptions.remove(&participant_id) {
                        subscription.bin.set_state(gst::State::Null).unwrap();
                        self.pipeline.remove(&subscription.bin).unwrap();
                    }
                }
            }
            Command::WebRtcReceiveCandidate(id, participant_id, candidate, mline) => {
                if let Some(client) = self.clients.get_mut(&id) {
                    let webrtcbin = if let Some(participant_id) = participant_id {
                        if let Some(subscription) = client.subscriptions.get(&participant_id) {
                            &subscription.webrtcbin
                        } else {
                            return;
                        }
                    } else {
                        &client.publish_webrtcbin
                    };

                    webrtcbin
                        .emit_by_name::<()>("add-ice-candidate", &[&(mline as u32), &candidate]);
                }
            }
            Command::WebRtcReceiveEndOfCandidates(id, participant_id, mline) => {
                if let Some(client) = self.clients.get_mut(&id) {
                    let webrtcbin = if let Some(participant_id) = participant_id {
                        if let Some(subscription) = client.subscriptions.get(&participant_id) {
                            &subscription.webrtcbin
                        } else {
                            return;
                        }
                    } else {
                        &client.publish_webrtcbin
                    };

                    webrtcbin.emit_by_name::<()>(
                        "add-ice-candidate",
                        &[&(mline as u32), &None::<String>],
                    );
                }
            }
        }
    }
}

fn webrtcbin_on_negotiation_needed(
    webrtcbin: WeakRef<Element>,
    id: u64,
    tx: mpsc::UnboundedSender<MediaToSignalingMessage>,
) -> impl Fn(&[glib::Value]) -> Option<glib::Value> {
    move |_| {
        let webrtcbin = webrtcbin.upgrade()?;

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
                tx.send(MediaToSignalingMessage::PublishCreated {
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
