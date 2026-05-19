// SPDX-FileCopyrightText: OpenTalk GmbH <mail@opentalk.eu>
//
// SPDX-License-Identifier: EUPL-1.2

use std::{ops::Range, pin::Pin, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use futures::future::pending;
use livekit_api::signal_client::SignalEvent;
use livekit_protocol::{DisconnectReason, leave_request::Action, signal_response::Message};
use opentalk_client::{
    Event, OpenTalkEvent, OpenTalkRecordingServiceEvent, RecorderAction, Room,
    types::signaling::{chat::Scope, recording::StreamStatus},
};
use rand::RngExt;
use serde::Deserialize;
use serde_json::json;
use tokio::{
    select,
    sync::{Mutex, broadcast, mpsc},
    time::sleep,
};

use crate::{
    Recorder,
    livekit::LiveKitCommunicationApi,
    media::{MediaPipeline, MediaToSignalingMessage},
    room::RoomData,
    settings::Settings,
    status::GlobalStatus,
};

pub(crate) struct RealtimeTestRoom<'a> {
    pub(crate) room: &'a mut Room,
    pub(crate) recorder: Option<Recorder>,
    pub(crate) media_handle: MediaPipeline,
    pub(crate) receiver: mpsc::UnboundedReceiver<MediaToSignalingMessage>,
    pub(crate) room_data: Arc<Mutex<RoomData>>,

    settings: Arc<Settings>,
    next_chat_message: Pin<Box<dyn Future<Output = ()> + Send>>,
    video_subscription_range: Range<usize>,
}

impl<'a> RealtimeTestRoom<'a> {
    pub(crate) fn new(
        room: &'a mut Room,
        settings: Arc<Settings>,
        status: &Arc<GlobalStatus>,
    ) -> Result<Self> {
        let recorder = room
            .recording_api()
            .map(|streams| streams.streams().keys().copied().collect())
            .map(Recorder::new);

        let amount_participants = room.active_participants().len();

        let (media_handle, rx) =
            MediaPipeline::new(status.clone(), settings.stress.ice_server.clone())?;

        let video_subscription_range = random_page_range(amount_participants);
        let next_chat_message = calculate_next_chat_message_delta(&settings);

        Ok(Self {
            room,
            recorder,
            next_chat_message,
            video_subscription_range,
            media_handle,
            receiver: rx,
            settings,
            room_data: Arc::new(Mutex::new(RoomData::default())),
        })
    }

    pub(crate) async fn start_recorder(&mut self) -> Result<()> {
        let Some(ref mut recorder) = self.recorder else {
            bail!("no recorder available");
        };

        let target_ids = recorder.target_ids.clone();

        self.room
            .recording_api()
            .context("failed to get recording api")?
            .update_stream(RecorderAction::Start, target_ids)
            .await?;

        recorder.started = true;

        Ok(())
    }

    pub(crate) async fn stop_recorder(&mut self) -> Result<()> {
        let Some(ref mut recorder) = self.recorder else {
            bail!("no recorder available");
        };

        let target_ids = recorder.target_ids.clone();

        self.room
            .recording_api()
            .context("failed to get recording api")?
            .update_stream(RecorderAction::Stop, target_ids)
            .await?;

        recorder.started = false;

        Ok(())
    }

    async fn handle_opentalk_event(
        &mut self,
        livekit_api: Option<&mut LiveKitCommunicationApi<'_>>,
        event: OpenTalkEvent,
    ) -> Result<()> {
        let Some(livekit_api) = livekit_api else {
            return Ok(());
        };

        match event {
            OpenTalkEvent::ParticipantJoined(participant) => {
                let room = self.room_data.lock().await;
                if room.publishes(&participant) {
                    let (track_sids, participant_tracks) = room.participant_tracks(&participant.id);
                    livekit_api.subscribe(track_sids, participant_tracks).await;
                }
            }
            OpenTalkEvent::ParticipantUpdated { previous, updated } => {
                let room = self.room_data.lock().await;
                if room.publishes(&previous) && !room.publishes(&updated) {
                    let (track_sids, participant_tracks) = room.participant_tracks(&previous.id);

                    livekit_api
                        .unsubscribe(track_sids, participant_tracks)
                        .await;
                } else if room.publishes(&updated) && !room.publishes(&previous) {
                    let (track_sids, participant_tracks) = room.participant_tracks(&updated.id);
                    livekit_api.subscribe(track_sids, participant_tracks).await;
                }

                change_page(
                    Some(livekit_api),
                    &*self.room_data.lock().await,
                    &room.video_tracks,
                    &mut self.video_subscription_range,
                    self.room.participants().len(),
                )
                .await?;
            }
            OpenTalkEvent::ParticipantLeft(participant_id) => {
                let room = self.room_data.lock().await;
                let (track_sids, participant_tracks) = room.participant_tracks(&participant_id);
                livekit_api
                    .unsubscribe(track_sids, participant_tracks)
                    .await;
            }
            OpenTalkEvent::MovedToWaitingRoom
            | OpenTalkEvent::WaitingRoomAccepted
            | OpenTalkEvent::TranscriptionService(_)
            | OpenTalkEvent::LiveKit(_)
            | OpenTalkEvent::Chat(_) => {}
            OpenTalkEvent::Recording(event) => match event {
                opentalk_client::OpenTalkRecordingEvent::StreamTargetsUpdated {
                    stream_target,
                    previous_status: _,
                } => {
                    if stream_target.status == StreamStatus::Active {
                        self.room.set_recording_consent(true).await?;
                    }
                }
            },
            OpenTalkEvent::RecordingService(open_talk_recording_service_event) => {
                match open_talk_recording_service_event {
                    OpenTalkRecordingServiceEvent::StartStreams { target_ids: _ } => {
                        self.start_recorder().await?;
                    }
                    OpenTalkRecordingServiceEvent::PauseStreams { target_ids: _ } => {}
                    OpenTalkRecordingServiceEvent::StopStreams { target_ids: _ } => {
                        self.stop_recorder().await?;
                    }
                }
            }
            OpenTalkEvent::Disconnected(_) => {
                livekit_api
                    .send_leave_request(
                        true,
                        DisconnectReason::ClientInitiated.into(),
                        Action::Disconnect.into(),
                        None,
                    )
                    .await;
            }
        }

        Ok(())
    }

    async fn handle_livekit_event(
        &mut self,
        livekit_api: Option<&mut LiveKitCommunicationApi<'_>>,
        msg: SignalEvent,
        index: u64,
    ) -> Result<()> {
        let Some(livekit_api) = livekit_api else {
            return Ok(());
        };

        let message = match msg {
            SignalEvent::Message(message) => *message,
            SignalEvent::Close(message) => {
                bail!("Livekit Signaling Server: {message}");
            }
        };

        match message {
            Message::Join(..) => {
                log::trace!("Joined.");
                Ok(())
            }
            Message::Answer(session_description) => {
                self.media_handle
                    .receive_answer(session_description.sdp)
                    .await?;

                Ok(())
            }
            Message::Offer(session_description) => {
                let answer = self
                    .media_handle
                    .create_subscribe(session_description.sdp, index)
                    .await?;

                livekit_api
                    .send_session_description_answer("answer".into(), answer)
                    .await;

                Ok(())
            }
            Message::Trickle(trickle_request) => {
                #[derive(Deserialize)]
                struct CandidateInit {
                    #[serde(rename = "sdpMLineIndex")]
                    sdp_mline_index: u64,
                    candidate: String,
                }

                let init: CandidateInit = serde_json::from_str(&trickle_request.candidate_init)?;

                self.media_handle
                    .receive_candidate(
                        trickle_request.target == 1,
                        init.candidate,
                        init.sdp_mline_index,
                    )
                    .await?;

                Ok(())
            }
            Message::Update(participant_update) => {
                for participant in participant_update.participants {
                    for track in participant.tracks {
                        match track.r#type() {
                            livekit_protocol::TrackType::Audio => {
                                if track.muted {
                                    continue;
                                }
                                log::debug!("push audio track {:?}", track.sid);
                                self.room_data.lock().await.audio_tracks.push(track.sid);
                            }
                            livekit_protocol::TrackType::Video => {
                                log::debug!("push video track {:?}", track.sid);
                                self.room_data.lock().await.video_tracks.push(track.sid);
                            }
                            livekit_protocol::TrackType::Data => {}
                        }
                    }
                }

                Ok(())
            }
            Message::TrackPublished(track_published) => {
                log::trace!("track published: {}", track_published.cid);
                Ok(())
            }
            Message::TrackUnpublished(track_unpublished) => {
                log::trace!("track unpublished: {}", track_unpublished.track_sid);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    async fn handle_media_task_msg(
        &mut self,
        livekit_api: Option<&LiveKitCommunicationApi<'_>>,
        msg: MediaToSignalingMessage,
    ) -> Result<()> {
        let Some(livekit_api) = livekit_api else {
            return Ok(());
        };

        match msg {
            MediaToSignalingMessage::Candidate {
                target,
                mline,
                candidate,
            } => {
                livekit_api
                    .send_trickle_request(
                        target,
                        json!({
                            "candidate": candidate,
                            "sdpMid": "",
                            "sdpMLineIndex": mline,
                            "usernameFragment": null
                        })
                        .to_string(),
                        false,
                    )
                    .await;
            }
            MediaToSignalingMessage::EndOfCandidates(target) => {
                livekit_api
                    .send_trickle_request(target, String::new(), true)
                    .await;
            }
            MediaToSignalingMessage::Disconnected => {
                log::trace!("Disconnecting...");
                livekit_api
                    .send_leave_request(
                        true,
                        DisconnectReason::ClientInitiated.into(),
                        Action::Disconnect.into(),
                        None,
                    )
                    .await;
            }
        }

        Ok(())
    }

    async fn livekit_recv(
        livekit_api: Option<&mut LiveKitCommunicationApi<'_>>,
    ) -> Option<SignalEvent> {
        let Some(livekit_api) = livekit_api else {
            pending().await
        };

        livekit_api.recv().await
    }

    /// Run the signaling task until terminated via the shutdown signal
    pub(crate) async fn run(
        &mut self,
        mut shutdown: broadcast::Receiver<()>,
        mut livekit_api: Option<LiveKitCommunicationApi<'_>>,
        index: u64,
    ) -> Result<()> {
        loop {
            select! {
                msg = self.room.recv() => {
                    match msg? {
                        Event::OpenTalk(open_talk_event) => {
                            self.handle_opentalk_event(livekit_api.as_mut(), open_talk_event).await?;
                        }
                        Event::LiveKit(live_kit_event) => log::debug!("received: {live_kit_event:?}"),
                    }
                }
                livekit_msg = Self::livekit_recv(livekit_api.as_mut()) => {
                    self.handle_livekit_event(livekit_api.as_mut(), livekit_msg.unwrap(), index).await?;
                }
                media_msg = self.receiver.recv() => self.handle_media_task_msg(livekit_api.as_ref(), media_msg.unwrap()).await?,
                () = &mut self.next_chat_message => {
                    self.room
                        .chat_api()
                        .unwrap()
                        .send_message("Hello, this is a hardcoded test message!".to_string(), Scope::Global).await?;

                    self.next_chat_message = calculate_next_chat_message_delta(&self.settings);
                }
                _ = shutdown.recv() => {
                    self.stop_recorder().await?;
                    return Ok(())
                }
            }
        }
    }
}

/// Will be called on any peer-participant change
///
/// Simulate the currents K3K's frontend by subscribing to video of a single page
/// (at most 9 participants). This is done by choosing a random page and configuring ALL
/// participants accordingly.
pub(crate) async fn change_page(
    livekit_api: Option<&mut LiveKitCommunicationApi<'_>>,
    room: &RoomData,
    video_tracks: &[String],
    video_subscription_range: &mut Range<usize>,
    participants_size: usize,
) -> Result<()> {
    if participants_size < 1 {
        return Ok(());
    }

    // Avoid unneeded reconfiguring where we end at the same end-result
    if *video_subscription_range == (0..9) && participants_size <= 9 {
        return Ok(());
    }

    let new = random_page_range(video_tracks.len());
    log::trace!("Range: {new:?}");

    if *video_subscription_range == new {
        return Ok(());
    }

    *video_subscription_range = new;

    if video_tracks.is_empty() {
        return Ok(());
    }

    livekit_api
        .unwrap()
        .subscribe(
            room.video_tracks[video_subscription_range.clone()].to_vec(),
            room.participant_tracks.clone(),
        )
        .await;

    Ok(())
}

pub(crate) fn calculate_next_chat_message_delta(
    settings: &Settings,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    if let Some(secs) = settings.stress.chat_message_delta_secs {
        let secs = secs as f32;
        let jitter = settings.stress.chat_message_jitter.max(0.01);
        let jitter = rand::rng().random_range((1.0 - jitter)..(1.0 + jitter));

        Box::pin(sleep(Duration::from_secs((secs * jitter) as u64)))
    } else {
        Box::pin(pending())
    }
}

pub(crate) fn random_page_range(len: usize) -> Range<usize> {
    if len <= 9 {
        return 0..len;
    }

    // Calculate the total amount of pages in the conference
    let mut pages = len / 9;
    let rem = len % 9;

    if rem != 0 {
        pages += 1;
    }

    // Choose a random page
    let page = rand::rng().random_range(0..pages);

    if page == pages - 1 && rem != 0 {
        // Special case: subscribe to last page but the number of participants is not divisible by 9
        let last_page_first_participant = (page - 1) * 9 + rem;
        last_page_first_participant..last_page_first_participant + 9
    } else {
        page * 9..page * 9 + 9
    }
}
