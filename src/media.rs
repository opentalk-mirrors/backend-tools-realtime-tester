// SPDX-FileCopyrightText: OpenTalk GmbH <mail@opentalk.eu>
//
// SPDX-License-Identifier: EUPL-1.2

use std::{
    io::Cursor,
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime},
};

use anyhow::{Context as _, Result};
use bytes::Bytes;
use tokio::{
    sync::{mpsc, watch},
    time::{interval, sleep},
};
use webrtc::{
    api::{
        API, APIBuilder,
        interceptor_registry::register_default_interceptors,
        media_engine::{MIME_TYPE_OPUS, MIME_TYPE_VP8, MediaEngine},
    },
    ice_transport::{
        ice_candidate::RTCIceCandidateInit, ice_connection_state::RTCIceConnectionState,
        ice_server::RTCIceServer,
    },
    interceptor::registry::Registry,
    media::{
        Sample,
        io::{ivf_reader::IVFReader, ogg_reader::OggReader},
    },
    peer_connection::{
        RTCPeerConnection, configuration::RTCConfiguration,
        peer_connection_state::RTCPeerConnectionState, policy::bundle_policy::RTCBundlePolicy,
        sdp::session_description::RTCSessionDescription,
    },
    rtp_transceiver::{
        RTCPFeedback,
        rtp_codec::{RTCRtpCodecCapability, RTCRtpCodecParameters, RTPCodecType},
    },
    track::track_local::{TrackLocal, track_local_static_sample::TrackLocalStaticSample},
};

use crate::status::{self, GlobalStatus};

/// Message sent from the publishing task to the signaling task
#[derive(Debug)]
pub enum MediaToSignalingMessage {
    Candidate {
        target: Target,
        mline: u32,
        candidate: String,
    },
    EndOfCandidates(Target),
    Disconnected,
}

#[derive(Debug)]
pub enum Target {
    /// Targeting the publish webrtc stream
    Publish,
    /// Targeting the subscribe webrtcstream for the given participant_id
    Subscribe,
}

pub struct MediaPipeline {
    status: Arc<GlobalStatus>,

    api: API,
    config: RTCConfiguration,

    tx: mpsc::UnboundedSender<MediaToSignalingMessage>,

    publish: Option<RTCPeerConnection>,
    pub subscriptions: Option<RTCPeerConnection>,
}

impl Drop for MediaPipeline {
    fn drop(&mut self) {
        let mut connections = vec![];

        if let Some(publish) = self.publish.take() {
            connections.push(publish);
        }

        if let Some(pc) = self.subscriptions.take() {
            connections.push(pc);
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

impl MediaPipeline {
    pub fn new(
        status: Arc<GlobalStatus>,
        ice_servers: Vec<RTCIceServer>,
    ) -> Result<(Self, mpsc::UnboundedReceiver<MediaToSignalingMessage>)> {
        // Create a MediaEngine object to configure the supported codec
        let mut m = MediaEngine::default();

        m.register_default_codecs()?;

        let video_rtcp_feedback = vec![
            RTCPFeedback {
                typ: "goog-remb".to_owned(),
                parameter: String::new(),
            },
            RTCPFeedback {
                typ: "ccm".to_owned(),
                parameter: "fir".to_owned(),
            },
            RTCPFeedback {
                typ: "nack".to_owned(),
                parameter: String::new(),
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
                    clock_rate: 90_000,
                    channels: 0,
                    sdp_fmtp_line: String::new(),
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
                    clock_rate: 48_000,
                    channels: 2,
                    sdp_fmtp_line: "minptime=10;useinbandfec=1".to_string(),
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
            ice_servers,
            bundle_policy: RTCBundlePolicy::MaxBundle,
            ..Default::default()
        };

        let (tx, rx) = mpsc::unbounded_channel();

        Ok((
            Self {
                status,
                api,
                config,
                publish: None,
                tx,
                subscriptions: None,
            },
            rx,
        ))
    }

    /// Instruct the media task to create a publish webrtc object
    #[allow(clippy::too_many_lines)]
    pub async fn create_publish(&mut self, index: u64) -> Result<String> {
        const MTU: usize = 1500;

        let peer_connection = self.api.new_peer_connection(self.config.clone()).await?;

        let state = watch::channel(RTCPeerConnectionState::New).0;
        let notify_audio = state.subscribe();
        let notify_video = state.subscribe();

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
            let mut rtcp_buf = vec![0u8; MTU];
            while let Ok((_, _)) = rtp_sender.read(&mut rtcp_buf).await {}
            Result::<()>::Ok(())
        });

        tokio::spawn(async move {
            if let Err(e) = send_video_task(base_time, notify_video, video_track).await {
                log::warn!("Send video task failed: {e:?}");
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
            let mut rtcp_buf = vec![0u8; MTU];
            while let Ok((_, _)) = rtp_sender.read(&mut rtcp_buf).await {}
            Result::<()>::Ok(())
        });

        tokio::spawn(async move {
            if let Err(e) = send_audio_task(base_time, notify_audio, audio_track).await {
                log::warn!("Send audio task failed, {e:?}");
            }
        });

        // Set the handler for ICE connection state
        // This will notify you when the peer has connected/disconnected
        let status = self.status.clone();
        let mut disconnected_timeout = None;
        let tx = self.tx.clone();
        peer_connection.on_ice_connection_state_change(Box::new(
            move |connection_state: RTCIceConnectionState| {
                log::debug!("Publish ice connection state: {connection_state:?}");
                let inner = &mut status.inner.lock();
                inner
                    .insert_or_get_participant(index, None)
                    .connection
                    .ice_connection = Some(connection_state);

                if matches!(connection_state, RTCIceConnectionState::Disconnected) {
                    if disconnected_timeout.is_none() {
                        let tx = tx.clone();

                        disconnected_timeout = Some(tokio::spawn(async move {
                            sleep(Duration::from_secs(10)).await;
                            let _ = tx.send(MediaToSignalingMessage::Disconnected);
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
        peer_connection.on_peer_connection_state_change(Box::new(
            move |connection_state: RTCPeerConnectionState| {
                log::debug!("Publish peer connection state: {connection_state:?}");

                let inner = &mut status.inner.lock();
                inner
                    .insert_or_get_participant(index, None)
                    .connection
                    .peer_connection = Some(connection_state);

                state.send_replace(connection_state);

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
                        mline: candidate.sdp_mline_index.unwrap_or(0).into(),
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
        is_subscription: bool,
        candidate: String,
        mlineindex: u64,
    ) -> Result<()> {
        let pc = if is_subscription {
            self.subscriptions
                .as_ref()
                .context("Tried to receive candidate for unknown subscription")?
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
        .context("Failed to receive candidate")
    }

    /// Create a webrtc subscription
    pub async fn create_subscribe(&mut self, offer: String, index: u64) -> Result<String> {
        log::trace!("create subscribe");

        let peer_connection = if let Some(pc) = &mut self.subscriptions {
            pc
        } else {
            let peer_connection = self.api.new_peer_connection(self.config.clone()).await?;

            let status = self.status.clone();
            peer_connection.on_ice_connection_state_change(Box::new(
                move |connection_state: RTCIceConnectionState| {
                    log::debug!("Subscription ice state change {connection_state}");

                    let mut inner = status.inner.lock();
                    inner
                        .insert_or_get_participant(index, None)
                        .connection
                        .ice_connection = Some(connection_state);

                    Box::pin(async {})
                },
            ));

            let status = self.status.clone();
            peer_connection.on_peer_connection_state_change(Box::new(
                move |connection_state: RTCPeerConnectionState| {
                    log::debug!("Subscription state change {connection_state}");

                    let mut inner = status.inner.lock();
                    inner
                        .insert_or_get_participant(index, None)
                        .connection
                        .peer_connection = Some(connection_state);

                    Box::pin(async {})
                },
            ));

            let on_ice_candidate_tx = self.tx.clone();
            peer_connection.on_ice_candidate(Box::new(move |candidate| {
                let on_ice_candidate_tx = on_ice_candidate_tx.clone();
                Box::pin(async move {
                    let msg = if let Some(candidate) = candidate.and_then(|c| c.to_json().ok()) {
                        MediaToSignalingMessage::Candidate {
                            target: Target::Subscribe,
                            mline: candidate.sdp_mline_index.unwrap_or(0).into(),
                            candidate: candidate.candidate,
                        }
                    } else {
                        MediaToSignalingMessage::EndOfCandidates(Target::Subscribe)
                    };

                    let _ = on_ice_candidate_tx.send(msg);
                })
            }));

            let status = self.status.clone();
            peer_connection.on_track(Box::new(move |track, _rtp_receiver, _rtp_transmitter| {
                log::debug!("subscription on track {}", track.id());

                let mut inner = status.inner.lock();
                inner.insert_or_get_participant(index, Some(status::JoinedState::Connected));

                Box::pin(async move {})
            }));

            self.subscriptions.insert(peer_connection)
        };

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

        Ok(answer.sdp)
    }
}

async fn send_audio_task(
    _base_time: SystemTime,
    mut notify_audio: watch::Receiver<RTCPeerConnectionState>,
    audio_track: Arc<TrackLocalStaticSample>,
) -> Result<()> {
    const OGG_PAGE_DURATION: Duration = Duration::from_millis(20);

    let media_data = MediaData::get();

    notify_audio
        .wait_for(|c| *c == RTCPeerConnectionState::Connected)
        .await?;

    let mut ticker = interval(OGG_PAGE_DURATION);

    for _n in 0.. {
        for (frame, duration) in &media_data.audio {
            audio_track
                .write_sample(&Sample {
                    data: frame.clone(),
                    duration: *duration,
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
    mut notify_video: watch::Receiver<RTCPeerConnectionState>,
    video_track: Arc<TrackLocalStaticSample>,
) -> Result<()> {
    let media_data = MediaData::get();

    notify_video
        .wait_for(|c| *c == RTCPeerConnectionState::Connected)
        .await?;

    let mut ticker = interval(media_data.video_delta);

    for _n in 0.. {
        for (frame, duration) in &media_data.video_data {
            video_track
                .write_sample(&Sample {
                    data: frame.clone(),
                    duration: *duration,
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

        let sleep_time = Duration::from_millis(u64::from(
            (1000 * header.timebase_numerator) / header.timebase_denominator,
        ));

        while let Ok((frame, _header)) = ivf.parse_next_frame() {
            samples.push((frame.freeze(), Duration::from_secs(1)));
        }

        (sleep_time, samples)
    }
}
