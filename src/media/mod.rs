use anyhow::{Context, Result};
use gio::prelude::*;
use gst::glib;
use gst::prelude::*;
use gst_webrtc::WebRTCRTPTransceiverDirection;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::mpsc;
use uuid::Uuid;

mod handle;

pub use handle::{HandleError, HandleEvent, MediaTaskHandle, Target};

enum MediaTaskMsg {
    CreatePublish,
    CreateSubscribe { uuid: Uuid, offer: String },
    RemoveSubscribe { uuid: Uuid },
    ReceivePublishResponse { response: String },
}

struct MediaTask {
    task_tx: mpsc::UnboundedSender<HandleEvent>,
    pipeline: gst::Pipeline,
}

impl Drop for MediaTask {
    fn drop(&mut self) {
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

impl MediaTask {
    fn new(task_tx: mpsc::UnboundedSender<HandleEvent>) -> Self {
        let pipeline = gst::Pipeline::new(Some("nordstream"));

        Self { task_tx, pipeline }
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<MediaTaskMsg>) {
        self.initialize().unwrap();

        while let Some(cmd) = rx.recv().await {
            match cmd {
                MediaTaskMsg::CreatePublish => {
                    if let Err(e) = self.create_publish() {
                        log::error!("failed to create publish, {:?}", e);
                        self.task_tx.send(HandleEvent::Error).ok();
                        break;
                    }
                }
                MediaTaskMsg::CreateSubscribe { uuid, offer } => {
                    if let Err(e) = self.create_subscribe(uuid, offer) {
                        log::error!("failed to create subscribe {}, {:?}", uuid, e);
                        self.task_tx.send(HandleEvent::Error).ok();
                        break;
                    }
                }
                MediaTaskMsg::RemoveSubscribe { uuid } => {
                    if let Err(e) = self.remove_subscribe(uuid) {
                        log::error!("failed to remove subscribe {}, {:?}", uuid, e);
                    }
                }
                MediaTaskMsg::ReceivePublishResponse { response } => {
                    if let Err(e) = self.on_publish_response(response) {
                        log::error!("failed to handle publish response, {:?}", e);
                        self.task_tx.send(HandleEvent::Error).ok();
                        break;
                    }
                }
            }
        }
    }

    fn initialize(&mut self) -> Result<()> {
        // let mixer = gst::ElementFactory::make("audiomixer", Some("subscriber-audiomix"))?;
        // let mixer_fakesink =
        //     gst::ElementFactory::make("fakesink", Some("subscriber-audiomix-fakesink"))?;

        // self.pipeline.add(&mixer)?;
        // self.pipeline.add(&mixer_fakesink)?;

        // mixer
        //     .link_pads(Some("src"), &mixer_fakesink, Some("sink"))
        //     .context("failed to link mixer to fakesink")?;

        // Watch the pipeline bus
        let bus = self.pipeline.bus().context("failed to get pipeline bus")?;

        let task_tx = self.task_tx.clone();

        bus.add_watch_local(move |_, msg| {
            let mut do_continue = true;

            match msg.view() {
                gst::MessageView::Error(error) => {
                    if let Some(source) = error.src() {
                        if source.name() == "rtp-watchdog" {
                            if task_tx.send(HandleEvent::Error).is_err() {
                                log::error!("Unable to send rtp timeout error to signaling");
                            }

                            return Continue(false);
                        }
                    }

                    log::error!("Unhandled pipeline error, {:?}", error);
                }
                gst::MessageView::PropertyNotify(property) => {
                    let (obj, name, value) = property.get();

                    if name == "ice-gathering-state" {
                        let obj_name = obj.name();

                        let target = if obj_name == "webrtc-publish" {
                            Some(Target::Publish)
                        } else if obj_name.starts_with("webrtc-subscribe") {
                            if let Some((_, uuid)) = obj_name.split_once(':') {
                                if let Ok(uuid) = Uuid::from_str(uuid) {
                                    Some(Target::Subscribe(uuid))
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        };

                        if let Some(target) = target {
                            if let Some(value) = value.and_then(|value| {
                                value.get::<gst_webrtc::WebRTCICEGatheringState>().ok()
                            }) {
                                if value == gst_webrtc::WebRTCICEGatheringState::Complete {
                                    do_continue = task_tx
                                        .send(HandleEvent::NoMoreIceCandidates(target))
                                        .is_ok();
                                }
                            }
                        }
                    }
                }
                _ => (),
            }

            Continue(do_continue)
        })?;

        drop(bus);

        self.pipeline.set_state(gst::State::Playing)?;

        Ok(())
    }

    fn create_publish(&mut self) -> Result<()> {
        let publish_bin = r#"
            webrtcbin name=webrtc-publish

            audiotestsrc volume=0.02 freq=300 !
                audio/x-raw,rate=48000,channels=2,layout=interleaved !
                opusenc !
                rtpopuspay pt=97 !
                capsfilter caps="application/x-rtp,media=audio,encoding-name=OPUS,payload=97" !
                queue name=opus-output
        "#;

        let publish_bin = gst::parse_bin_from_description_with_name(publish_bin, false, "publish")
            .context("failed to parse webrtc-publish bin")?;

        self.pipeline.set_state(gst::State::Paused)?;

        self.pipeline.add(&publish_bin)?;

        let webrtc = publish_bin
            .by_name("webrtc-publish")
            .context("webrtc defined in pipeline")?;

        let ice_agent = webrtc
            .property("ice-agent")
            .unwrap()
            .get::<gst::Object>()
            .unwrap();

        // ice_agent.set_property("ice-udp", false).unwrap();
        // ice_agent.set_property("ice-tcp", false).unwrap();
        ice_agent
            .emit_by_name("add-local-ip-address", &[&String::from("10.0.48.24")])
            .unwrap();
        let nice = ice_agent
            .property("agent")
            .unwrap()
            .get::<glib::Object>()
            .unwrap();
        nice.set_property("upnp", false).unwrap();

        let webrtc_sink = webrtc
            .request_pad_simple("sink_%u")
            .context("Unable to request webrtcbin sink pad")?;

        let opus_output = publish_bin
            .by_name("opus-output")
            .context("No opus-output found")?;

        let opus_output_src = opus_output
            .static_pad("src")
            .context("Element without src pad")?;

        opus_output_src.link(&webrtc_sink)?;

        log::error!("INIT PUBLISH");

        // Set transceiver direction to sendonly
        let transceiver = webrtc
            .emit_by_name("get-transceiver", &[&0])?
            .context("no transceiver in 0")?
            .get::<gst_webrtc::WebRTCRTPTransceiver>()?;

        transceiver.set_direction(WebRTCRTPTransceiverDirection::Sendonly);
        transceiver.set_property("do-nack", &false)?;

        let task_tx = self.task_tx.clone();

        webrtc.connect("on-ice-candidate", true, move |values| {
            let mline_index = values[1].get::<u32>().expect("mline_index is guint");
            let candidate = values[2].get::<String>().expect("candidate is gchararray");

            task_tx
                .send(HandleEvent::IceCandidate {
                    target: Target::Publish,
                    candidate,
                    mline_index,
                })
                .ok();

            None
        })?;

        webrtc.add_property_notify_watch(None, true);

        let webrtc_clone = webrtc.clone();
        let task_tx = self.task_tx.clone();
        webrtc.connect("on-negotiation-needed", true, move |_| {
            let webrtc = webrtc_clone.clone();

            let task_tx = task_tx.clone();

            let on_create_offer = gst::Promise::with_change_func(move |offer| {
                let offer = offer.ok().flatten().and_then(|offer| {
                    offer
                        .get::<gst_webrtc::WebRTCSessionDescription>("offer")
                        .ok()
                });

                let offer = if let Some(offer) = offer {
                    offer
                } else {
                    log::error!("create-offer failed");
                    return;
                };

                log::debug!("setting local description to\n{}", offer.sdp());

                if let Err(e) =
                    webrtc.emit_by_name("set-local-description", &[&offer, &None::<gst::Promise>])
                {
                    log::error!("failed to set local description, {}", e);
                }

                if task_tx
                    .send(HandleEvent::PublishOffer(offer.sdp().to_string()))
                    .is_err()
                {
                    log::error!("bug: failed to send sdp offer");
                }
            });

            if let Err(e) = webrtc_clone
                .emit_by_name("create-offer", &[&None::<gst::Structure>, &on_create_offer])
            {
                log::error!("on-negotiation-needed-cb: failed to create offer, {}", e);
            }

            None
        })?;

        self.pipeline.set_state(gst::State::Playing)?;
        log::error!("HELLO?");

        // std::fs::write(
        //     "test",
        //     &self
        //         .pipeline
        //         .debug_to_dot_data(gst::DebugGraphDetails::all())
        //         .to_string(),
        // )
        // .unwrap();

        Ok(())
    }

    fn on_publish_response(&mut self, response: String) -> Result<()> {
        let webrtc = self
            .pipeline
            .by_name("webrtc-publish")
            .context("webrtc-publish must be in pipeline")?;

        let response = gst_webrtc::WebRTCSessionDescription::new(
            gst_webrtc::WebRTCSDPType::Answer,
            gst_sdp::SDPMessage::parse_buffer(response.as_bytes())?,
        );

        log::debug!("setting remote description to\n{}", response.sdp());

        webrtc.emit_by_name(
            "set-remote-description",
            &[&response, &None::<gst::Promise>],
        )?;

        Ok(())
    }

    fn create_subscribe(&mut self, uuid: Uuid, offer: String) -> Result<()> {
        let subscribe_bin = format!(
            r#"
            webrtcbin name=webrtc-subscribe:{uuid} !
            
            rtpopusdepay name=opus-input !
                opusdec !
                audio/x-raw,clock-rate=48000,channels=2,layout=interleaved !
                fakesink
            "#,
            uuid = uuid
        );

        let subscribe_bin = gst::parse_bin_from_description_with_name(
            &subscribe_bin,
            false,
            &format!("subscribe:{}", uuid),
        )
        .context("failed to parse webrtc-subscribe bin")?;

        self.pipeline.set_state(gst::State::Paused)?;

        self.pipeline.add(&subscribe_bin)?;

        let webrtc = subscribe_bin
            .by_name(&format!("webrtc-subscribe:{}", uuid))
            .context("webrtc defined in pipeline")?;
        let ice_agent = webrtc
            .property("ice-agent")
            .unwrap()
            .get::<gst::Object>()
            .unwrap();

        // ice_agent.set_property("ice-udp", false).unwrap();
        // ice_agent.set_property("ice-tcp", false).unwrap();
        ice_agent
            .emit_by_name("add-local-ip-address", &[&String::from("10.0.48.24")])
            .unwrap();
        let nice = ice_agent
            .property("agent")
            .unwrap()
            .get::<glib::Object>()
            .unwrap();
        nice.set_property("upnp", false).unwrap();
        // ==== LINK audio-output -> mixer.sink_%u

        let offer = gst_sdp::SDPMessage::parse_buffer(offer.as_bytes())?;
        let offer =
            gst_webrtc::WebRTCSessionDescription::new(gst_webrtc::WebRTCSDPType::Offer, offer);

        self.pipeline.set_state(gst::State::Playing)?;

        log::debug!("settings remote description to \n{}", offer.sdp());

        webrtc.emit_by_name("set-remote-description", &[&offer, &None::<gst::Promise>])?;

        let webrtc_clone = webrtc.clone();
        let task_tx = self.task_tx.clone();
        let promise = gst::Promise::with_change_func(move |answer| {
            let answer = answer.ok().flatten().and_then(|answer| {
                answer
                    .get::<gst_webrtc::WebRTCSessionDescription>("answer")
                    .ok()
            });

            let answer = if let Some(answer) = answer {
                answer
            } else {
                log::error!("create-answer failed");
                return;
            };

            log::debug!("setting local description to\n{}", answer.sdp());

            if let Err(e) =
                webrtc.emit_by_name("set-local-description", &[&answer, &None::<gst::Promise>])
            {
                log::error!("failed to set local description, {}", e);
            }

            if task_tx
                .send(HandleEvent::SubscribeAnswer {
                    uuid,
                    answer: answer.sdp().to_string(),
                })
                .is_err()
            {
                log::error!("bug: failed to send sdp offer");
            }
        });

        if let Err(e) =
            webrtc_clone.emit_by_name("create-answer", &[&None::<gst::Structure>, &promise])
        {
            log::error!("failed to create answer, {}", e);
        }

        Ok(())
    }

    fn remove_subscribe(&mut self, uuid: Uuid) -> Result<()> {
        let subscribe_bin =
            if let Some(subscribe_bin) = self.pipeline.by_name(&format!("subscribe:{}", uuid)) {
                subscribe_bin
            } else {
                log::warn!("tried to remove nonexistent subscribe:{}", uuid);
                return Ok(());
            };

        let mixer = self
            .pipeline
            .by_name("subscriber-audiomix")
            .context("no audiomixer in pipeline")?;

        self.pipeline.set_state(gst::State::Paused)?;

        let res = || -> Result<()> {
            // Unlink subscribe_bin from mixer and remove it frm the pipeline
            subscribe_bin.unlink(&mixer);
            self.pipeline.remove(&subscribe_bin)?;

            // Set subscribe_bin to Ready, then Null - destroying it
            subscribe_bin.set_state(gst::State::Ready)?;
            subscribe_bin.set_state(gst::State::Null)?;
            Ok(())
        }();

        self.pipeline.set_state(gst::State::Playing)?;

        // Check result of subscribe-bin removal
        res?;

        Ok(())
    }
}

pub fn spawn_task(main_ctx: &glib::MainContext) -> MediaTaskHandle {
    let (handle_tx, task_rx) = mpsc::unbounded_channel();
    let (task_tx, handle_rx) = mpsc::unbounded_channel();

    let handle_tx = Arc::new(handle_tx);
    main_ctx.spawn(MediaTask::new(task_tx).run(task_rx));

    MediaTaskHandle {
        tx: handle_tx,
        rx: handle_rx,
    }
}
