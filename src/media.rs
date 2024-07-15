use std::{
    collections::HashMap,
    io::Cursor,
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime},
};

use anyhow::{Context as _, Result};
use bytes::Bytes;
use slotmap::DefaultKey;
use tokio::{
    sync::{mpsc, Notify},
    time::{interval, sleep},
};
use webrtc::{
    api::{
        interceptor_registry::register_default_interceptors,
        media_engine::{MediaEngine, MIME_TYPE_OPUS, MIME_TYPE_VP8},
        APIBuilder, API,
    },
    ice_transport::{
        ice_candidate::RTCIceCandidateInit, ice_connection_state::RTCIceConnectionState,
        ice_server::RTCIceServer,
    },
    interceptor::registry::Registry,
    media::{
        io::{ivf_reader::IVFReader, ogg_reader::OggReader},
        Sample,
    },
    peer_connection::{
        configuration::RTCConfiguration, peer_connection_state::RTCPeerConnectionState,
        policy::bundle_policy::RTCBundlePolicy, sdp::session_description::RTCSessionDescription,
        RTCPeerConnection,
    },
    rtp_transceiver::{
        rtp_codec::{RTCRtpCodecCapability, RTCRtpCodecParameters, RTPCodecType},
        RTCPFeedback,
    },
    track::track_local::{track_local_static_sample::TrackLocalStaticSample, TrackLocal},
};

use crate::status::GlobalStatus;

/// Message sent from the publishing task to the signaling task
#[derive(Debug)]
pub enum MediaToSignalingMessage {
    Candidate {
        target: Target,
        mline: u32,
        candidate: String,
    },
    EndOfCandidates(Target),

    MediaReceived {
        participant_id: String,
        #[allow(dead_code)]
        media_type: String,
    },

    Disconnected(Target),
}

#[derive(Debug)]
pub enum Target {
    /// Targeting the publish webrtc stream
    Publish,
    /// Targeting the subscribe webrtcstream for the given participant_id
    Subscribe(DefaultKey, String),
}

pub struct MediaPipeline {
    status: Arc<GlobalStatus>,
    index: usize,

    api: API,
    config: RTCConfiguration,

    tx: mpsc::UnboundedSender<MediaToSignalingMessage>,

    publish: Option<RTCPeerConnection>,
    subscriptions: HashMap<String, Subscription>,
}

impl Drop for MediaPipeline {
    fn drop(&mut self) {
        let mut connections = vec![];

        if let Some(publish) = self.publish.take() {
            connections.push(publish);
        }

        for (_, sub) in self.subscriptions.drain() {
            connections.push(sub.pc);
        }

        if !connections.is_empty() {
            tokio::spawn(async move {
                for connection in connections {
                    let _ = connection.close().await;
                }
            });
        }
    }
}

struct Subscription {
    pc: RTCPeerConnection,
    key: DefaultKey,
}

impl MediaPipeline {
    pub fn new(
        status: Arc<GlobalStatus>,
        ice_server: Vec<RTCIceServer>,
        index: usize,
    ) -> Result<(Self, mpsc::UnboundedReceiver<MediaToSignalingMessage>)> {
        // Create a MediaEngine object to configure the supported codec
        let mut m = MediaEngine::default();

        m.register_default_codecs()?;

        let video_rtcp_feedback = vec![
            RTCPFeedback {
                typ: "goog-remb".to_owned(),
                parameter: "".to_owned(),
            },
            RTCPFeedback {
                typ: "ccm".to_owned(),
                parameter: "fir".to_owned(),
            },
            RTCPFeedback {
                typ: "nack".to_owned(),
                parameter: "".to_owned(),
            },
            RTCPFeedback {
                typ: "nack".to_owned(),
                parameter: "pli".to_owned(),
            },
        ];

        m.register_codec(
            RTCRtpCodecParameters {
                capability: RTCRtpCodecCapability {
                    mime_type: MIME_TYPE_VP8.to_owned(),
                    clock_rate: 90000,
                    channels: 0,
                    sdp_fmtp_line: "".to_owned(),
                    rtcp_feedback: video_rtcp_feedback.clone(),
                },
                payload_type: 96,
                ..Default::default()
            },
            RTPCodecType::Video,
        )?;

        m.register_codec(
            RTCRtpCodecParameters {
                capability: RTCRtpCodecCapability {
                    mime_type: MIME_TYPE_OPUS.to_owned(),
                    clock_rate: 48000,
                    channels: 2,
                    sdp_fmtp_line: "minptime=10;useinbandfec=1".to_owned(),
                    rtcp_feedback: vec![],
                },
                payload_type: 111,
                ..Default::default()
            },
            RTPCodecType::Audio,
        )?;

        // Create a InterceptorRegistry. This is the user configurable RTP/RTCP Pipeline.
        // This provides NACKs, RTCP Reports and other features. If you use `webrtc.NewPeerConnection`
        // this is enabled by default. If you are manually managing You MUST create a InterceptorRegistry
        // for each PeerConnection.
        let mut registry = Registry::new();

        // Use the default set of Interceptors
        registry = register_default_interceptors(registry, &mut m)?;

        // Create the API object with the MediaEngine
        let api = APIBuilder::new()
            .with_media_engine(m)
            .with_interceptor_registry(registry)
            .build();

        // Prepare the configuration
        let config = RTCConfiguration {
            ice_servers: ice_server,
            bundle_policy: RTCBundlePolicy::MaxBundle,
            ..Default::default()
        };

        let (tx, rx) = mpsc::unbounded_channel();

        Ok((
            Self {
                status,
                index,
                api,
                config,
                publish: None,
                tx,
                subscriptions: HashMap::new(),
            },
            rx,
        ))
    }

    pub fn status_key_of_subscription(&self, id: &str) -> Option<DefaultKey> {
        self.subscriptions.get(id).map(|s| s.key)
    }

    /// Instruct the media task to create a publish webrtc object
    pub async fn create_publish(&mut self) -> Result<String> {
        let peer_connection = self.api.new_peer_connection(self.config.clone()).await?;

        let notify_tx = Arc::new(Notify::new());
        let notify_video = notify_tx.clone();
        let notify_audio = notify_tx.clone();

        let base_time = SystemTime::now();

        // Create a video track
        let video_track = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_VP8.to_owned(),
                ..Default::default()
            },
            "video".to_owned(),
            "opentalk".to_owned(),
        ));

        // Add this newly created track to the PeerConnection
        let rtp_sender = peer_connection
            .add_track(Arc::clone(&video_track) as Arc<dyn TrackLocal + Send + Sync>)
            .await?;

        // Read incoming RTCP packets
        // Before these packets are returned they are processed by interceptors. For things
        // like NACK this needs to be called.
        tokio::spawn(async move {
            let mut rtcp_buf = vec![0u8; 1500];
            while let Ok((_, _)) = rtp_sender.read(&mut rtcp_buf).await {}
            Result::<()>::Ok(())
        });

        tokio::spawn(async move {
            if let Err(e) = send_video_task(base_time, notify_video, video_track).await {
                println!("Send video task failed: {e:?}");
            }
        });

        // Create a audio track
        let audio_track = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_OPUS.to_owned(),
                ..Default::default()
            },
            "audio".to_owned(),
            "webrtc-rs".to_owned(),
        ));

        // Add this newly created track to the PeerConnection
        let rtp_sender = peer_connection
            .add_track(Arc::clone(&audio_track) as Arc<dyn TrackLocal + Send + Sync>)
            .await?;

        // Read incoming RTCP packets
        // Before these packets are returned they are processed by interceptors. For things
        // like NACK this needs to be called.
        tokio::spawn(async move {
            let mut rtcp_buf = vec![0u8; 1500];
            while let Ok((_, _)) = rtp_sender.read(&mut rtcp_buf).await {}
            Result::<()>::Ok(())
        });

        tokio::spawn(async move {
            if let Err(e) = send_audio_task(base_time, notify_audio, audio_track).await {
                println!("Send audio task failed, {e:?}");
            }
        });

        // Set the handler for ICE connection state
        // This will notify you when the peer has connected/disconnected
        let status = self.status.clone();
        let index = self.index;
        let mut disconnected_timeout = None;
        let tx = self.tx.clone();
        peer_connection.on_ice_connection_state_change(Box::new(
            move |connection_state: RTCIceConnectionState| {
                use RTCIceConnectionState::*;

                status.publish_status(index).ice_connection_state = connection_state;

                if matches!(connection_state, Connected | Failed) {
                    notify_tx.notify_waiters();
                }

                if matches!(connection_state, Disconnected) {
                    if disconnected_timeout.is_none() {
                        let tx = tx.clone();

                        disconnected_timeout = Some(tokio::spawn(async move {
                            sleep(Duration::from_secs(10)).await;
                            let _ = tx.send(MediaToSignalingMessage::Disconnected(Target::Publish));
                        }));
                    }
                } else if let Some(disconnected_timeout) = disconnected_timeout.take() {
                    disconnected_timeout.abort();
                }

                Box::pin(async {})
            },
        ));

        // Set the handler for Peer connection state
        // This will notify you when the peer has connected/disconnected
        let status = self.status.clone();
        let index = self.index;
        peer_connection.on_peer_connection_state_change(Box::new(
            move |connection_state: RTCPeerConnectionState| {
                status.publish_status(index).peer_connection_state = connection_state;

                Box::pin(async {})
            },
        ));

        let on_ice_candidate_tx = self.tx.clone();
        peer_connection.on_ice_candidate(Box::new(move |candidate| {
            let on_ice_candidate_tx = on_ice_candidate_tx.clone();
            Box::pin(async move {
                let msg = if let Some(candidate) = candidate.and_then(|c| c.to_json().ok()) {
                    MediaToSignalingMessage::Candidate {
                        target: Target::Publish,
                        mline: candidate.sdp_mline_index.unwrap_or(0) as _,
                        candidate: candidate.candidate,
                    }
                } else {
                    MediaToSignalingMessage::EndOfCandidates(Target::Publish)
                };

                let _ = on_ice_candidate_tx.send(msg);
            })
        }));

        let offer = peer_connection
            .create_offer(None)
            .await
            .context("Failed to create WebRtc offer")?;

        peer_connection.set_local_description(offer.clone()).await?;

        self.publish = Some(peer_connection);

        Ok(offer.sdp)
    }

    /// Send a SDP answer to a publish webrtc connection
    pub async fn receive_answer(&self, answer: String) -> Result<()> {
        let publish = self
            .publish
            .as_ref()
            .context("Tried to receive answer before publishing")?;

        publish
            .set_remote_description(
                RTCSessionDescription::answer(answer).context("Failed to parse SDP answer")?,
            )
            .await
            .context("Failed to set remote description")
    }

    /// Send a SDP answer to a publish webrtc connection
    pub async fn receive_candidate(
        &self,
        participant_id: Option<String>,
        candidate: String,
        mlineindex: u64,
    ) -> Result<()> {
        let pc = if let Some(id) = participant_id {
            &self
                .subscriptions
                .get(&id)
                .context("Tried to receive candidate for unknown subscription")?
                .pc
        } else {
            self.publish
                .as_ref()
                .context("Tried to receive candidate before publishing")?
        };

        pc.add_ice_candidate(RTCIceCandidateInit {
            candidate,
            sdp_mid: None,
            sdp_mline_index: Some(mlineindex as _),
            username_fragment: None,
        })
        .await
        .context("Failed to set remote description")
    }

    /// Send a SDP answer to a publish webrtc connection
    pub async fn receive_end_of_candidates(
        &self,
        _participant_id: Option<String>,
        _mlineindex: u64,
    ) -> Result<()> {
        // ?
        Ok(())
    }

    /// Create a webrtc subscription
    pub async fn create_subscribe(
        &mut self,
        participant_id: String,
        offer: String,
    ) -> Result<String> {
        let peer_connection = self.api.new_peer_connection(self.config.clone()).await?;

        if let Some(sub) = self.subscriptions.remove(&participant_id) {
            let connection = sub.pc;
            self.status.remove_subscribe(self.index, sub.key);

            tokio::spawn(async move {
                let _ = connection.close().await;
            });
        }

        let key = self.status.add_subscribe(self.index);

        // Allow us to receive 1 audio track, and 1 video track
        peer_connection
            .add_transceiver_from_kind(RTPCodecType::Audio, None)
            .await?;
        peer_connection
            .add_transceiver_from_kind(RTPCodecType::Video, None)
            .await?;

        // Set the handler for ICE connection state
        // This will notify you when the peer has connected/disconnected
        let status = self.status.clone();
        let index = self.index;
        let id = participant_id.clone();
        let mut disconnected_timeout = None;
        let tx = self.tx.clone();
        peer_connection.on_ice_connection_state_change(Box::new(
            move |connection_state: RTCIceConnectionState| {
                use RTCIceConnectionState::*;

                status.update_subscribe(index, key, |s| s.ice_connection_state = connection_state);

                if matches!(connection_state, Disconnected) {
                    if disconnected_timeout.is_none() {
                        let tx = tx.clone();
                        let id = id.clone();
                        let key = key;
                        disconnected_timeout = Some(tokio::spawn(async move {
                            sleep(Duration::from_secs(10)).await;
                            let _ = tx.send(MediaToSignalingMessage::Disconnected(
                                Target::Subscribe(key, id),
                            ));
                        }));
                    }
                } else if let Some(disconnected_timeout) = disconnected_timeout.take() {
                    disconnected_timeout.abort();
                }

                Box::pin(async {})
            },
        ));

        let status = self.status.clone();
        let index = self.index;
        peer_connection.on_peer_connection_state_change(Box::new(
            move |connection_state: RTCPeerConnectionState| {
                status.update_subscribe(index, key, |s| s.peer_connection_state = connection_state);

                Box::pin(async {})
            },
        ));

        let on_ice_candidate_tx = self.tx.clone();
        let on_ice_candidate_participant_id = participant_id.clone();
        let key_ = key;
        peer_connection.on_ice_candidate(Box::new(move |candidate| {
            let on_ice_candidate_tx = on_ice_candidate_tx.clone();
            let on_ice_candidate_participant_id = on_ice_candidate_participant_id.clone();
            Box::pin(async move {
                let msg = if let Some(candidate) = candidate.and_then(|c| c.to_json().ok()) {
                    MediaToSignalingMessage::Candidate {
                        target: Target::Subscribe(key_, on_ice_candidate_participant_id),
                        mline: candidate.sdp_mline_index.unwrap_or(0) as _,
                        candidate: candidate.candidate,
                    }
                } else {
                    MediaToSignalingMessage::EndOfCandidates(Target::Subscribe(
                        key_,
                        on_ice_candidate_participant_id,
                    ))
                };

                let _ = on_ice_candidate_tx.send(msg);
            })
        }));

        let on_track_tx = self.tx.clone();
        let on_track_participant_id = participant_id.clone();
        peer_connection.on_track(Box::new(move |track, _rtp_receiver, _rtp_transmitter| {
            let _ = on_track_tx.send(MediaToSignalingMessage::MediaReceived {
                participant_id: on_track_participant_id.clone(),
                media_type: track.kind().to_string(),
            });

            Box::pin(async move {})
        }));

        peer_connection
            .set_remote_description(
                RTCSessionDescription::offer(offer).context("Failed to parse SDP offer")?,
            )
            .await
            .context("Failed to set remote description")?;

        let answer = peer_connection
            .create_answer(None)
            .await
            .context("Failed to create SDP answer")?;

        peer_connection
            .set_local_description(answer.clone())
            .await?;

        self.subscriptions.insert(
            participant_id,
            Subscription {
                pc: peer_connection,
                key,
            },
        );

        Ok(answer.sdp)
    }

    /// Remove a webrtc subscription
    pub async fn remove_subscribe(&mut self, participant_id: String) -> Result<()> {
        if let Some(sub) = self.subscriptions.remove(&participant_id) {
            self.status.remove_subscribe(self.index, sub.key);
        }

        Ok(())
    }
}

async fn send_audio_task(
    _base_time: SystemTime,
    notify_audio: Arc<Notify>,
    audio_track: Arc<TrackLocalStaticSample>,
) -> Result<()> {
    let media_data = MediaData::get();

    notify_audio.notified().await;

    const OGG_PAGE_DURATION: Duration = Duration::from_millis(20);
    let mut ticker = interval(OGG_PAGE_DURATION);

    for _n in 0.. {
        for (frame, duration) in media_data.audio.iter() {
            audio_track
                .write_sample(&Sample {
                    data: frame.clone(),
                    duration: *duration,
                    // timestamp: base_time + (OGG_PAGE_DURATION * n),
                    ..Default::default()
                })
                .await?;

            ticker.tick().await;
        }
    }

    Ok(())
}

async fn send_video_task(
    _base_time: SystemTime,
    notify_video: Arc<Notify>,
    video_track: Arc<TrackLocalStaticSample>,
) -> Result<()> {
    let media_data = MediaData::get();

    notify_video.notified().await;

    let mut ticker = interval(media_data.video_delta);

    for _n in 0.. {
        for (frame, duration) in media_data.video_data.iter() {
            video_track
                .write_sample(&Sample {
                    data: frame.clone(),
                    duration: *duration,
                    // timestamp: base_time + (media_datav * n), // TODO: ??
                    ..Default::default()
                })
                .await?;

            ticker.tick().await;
        }
    }

    Ok(())
}

#[derive(Clone)]
pub struct MediaData {
    audio: Box<[(Bytes, Duration)]>,

    video_data: Box<[(Bytes, Duration)]>,
    video_delta: Duration,
}

impl MediaData {
    pub fn get() -> &'static Self {
        static DATA: OnceLock<MediaData> = OnceLock::new();

        DATA.get_or_init(|| {
            let (video_delta, video_data) = Self::load_video();

            Self {
                audio: Self::load_audio().into_boxed_slice(),
                video_data: video_data.into_boxed_slice(),
                video_delta,
            }
        })
    }

    fn load_audio() -> Vec<(Bytes, Duration)> {
        const OGG: &[u8] = include_bytes!("../assets/audio.ogg");

        let mut samples = vec![];

        let reader = Cursor::new(OGG);
        let (mut ogg, _) = OggReader::new(reader, true).unwrap();

        let mut last_granule: u64 = 0;

        while let Ok((page_data, page_header)) = ogg.parse_next_page() {
            // The amount of samples is the difference between the last and current timestamp
            let sample_count = page_header.granule_position - last_granule;
            last_granule = page_header.granule_position;
            let sample_duration = Duration::from_millis(sample_count * 1000 / 48000);

            samples.push((page_data.freeze(), sample_duration));
        }

        samples
    }

    fn load_video() -> (Duration, Vec<(Bytes, Duration)>) {
        const IVF: &[u8] = include_bytes!("../assets/video.ivf");

        let mut samples = vec![];

        let reader = Cursor::new(IVF);
        let (mut ivf, header) = IVFReader::new(reader).unwrap();

        let sleep_time = Duration::from_millis(
            ((1000 * header.timebase_numerator) / header.timebase_denominator) as u64,
        );

        while let Ok((frame, _header)) = ivf.parse_next_frame() {
            samples.push((frame.freeze(), Duration::from_secs(1)));
        }

        (sleep_time, samples)
    }
}
