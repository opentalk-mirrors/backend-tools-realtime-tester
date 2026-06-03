// SPDX-FileCopyrightText: OpenTalk GmbH <mail@opentalk.eu>
//
// SPDX-License-Identifier: EUPL-1.2

use livekit_api::signal_client::{SignalClient, SignalEvent, SignalOptions};
use livekit_protocol::{
    AddTrackRequest, AudioTrackFeature, BackupCodecPolicy, JoinResponse, LeaveRequest,
    ParticipantTracks, RegionSettings, SessionDescription, TrickleRequest, UpdateSubscription,
    signal_request::Message,
};
use opentalk_client::types::signaling::livekit::Credentials;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::media::Target;

#[derive(Debug)]
pub(crate) struct LiveKitClient {
    livekit: SignalClient,
    receiver: UnboundedReceiver<SignalEvent>,
}

impl LiveKitClient {
    pub(crate) async fn connect(credentials: &Credentials) -> Option<(Self, JoinResponse)> {
        let Ok((livekit_client, response, receiver)) = SignalClient::connect(
            &credentials.public_url,
            &credentials.token,
            SignalOptions::default(),
        )
        .await
        else {
            return None;
        };

        Some((
            Self {
                livekit: livekit_client,
                receiver,
            },
            response,
        ))
    }

    pub(crate) fn livekit_api(&mut self) -> LiveKitCommunicationApi<'_> {
        LiveKitCommunicationApi { client: self }
    }
}

pub(crate) struct LiveKitCommunicationApi<'a> {
    pub(crate) client: &'a mut LiveKitClient,
}

impl LiveKitCommunicationApi<'_> {
    pub(crate) async fn recv(&mut self) -> Option<SignalEvent> {
        self.client.receiver.recv().await
    }

    pub(crate) async fn subscribe(
        &self,
        track_sids: Vec<String>,
        participant_tracks: Vec<ParticipantTracks>,
    ) {
        self.client
            .livekit
            .send(Message::Subscription(UpdateSubscription {
                track_sids,
                subscribe: true,
                participant_tracks,
            }))
            .await;
    }

    pub(crate) async fn unsubscribe(
        &self,
        track_sids: Vec<String>,
        participant_tracks: Vec<ParticipantTracks>,
    ) {
        self.client
            .livekit
            .send(Message::Subscription(UpdateSubscription {
                track_sids,
                subscribe: false,
                participant_tracks,
            }))
            .await;
    }

    pub(crate) async fn send_session_description_answer(&self, type_: String, answer: String) {
        self.client
            .livekit
            .send(Message::Answer(SessionDescription {
                r#type: type_,
                sdp: answer,
                id: 0, // Undocumented, but livekit themselves use it with 0 as well
                mid_to_track_id: Default::default(), // Livekit also uses the default here
            }))
            .await;
    }

    pub(crate) async fn send_session_description_offer(&self, type_: String, answer: String) {
        self.client
            .livekit
            .send(Message::Offer(SessionDescription {
                r#type: type_,
                sdp: answer,
                id: 0, // Undocumented, but livekit themselves use it with 0 as well
                mid_to_track_id: Default::default(), // Livekit also uses the default here
            }))
            .await;
    }

    pub(crate) async fn send_add_track_request(
        &self,
        cid: String,
        source: i32,
        type_: i32,
        width: u32,
        height: u32,
    ) {
        self.client
            .livekit
            .send(Message::AddTrack(AddTrackRequest {
                cid,
                name: String::new(),
                r#type: type_,
                width,
                height,
                muted: false,
                #[allow(deprecated)]
                disable_dtx: true,
                source,
                layers: vec![],
                simulcast_codecs: vec![],
                sid: String::new(),
                #[allow(deprecated)]
                stereo: false,
                disable_red: true,
                encryption: 0,
                stream: String::new(),
                backup_codec_policy: BackupCodecPolicy::PreferRegression.into(),
                audio_features: vec![
                    AudioTrackFeature::TfStereo.into(),
                    AudioTrackFeature::TfNoDtx.into(),
                ],
                packet_trailer_features: vec![],
            }))
            .await;
    }

    pub(crate) async fn send_trickle_request(
        &self,
        target: Target,
        candidate_init: String,
        r#final: bool,
    ) {
        let target = match target {
            Target::Publish => 0,
            Target::Subscribe => 1,
        };

        self.client
            .livekit
            .send(Message::Trickle(TrickleRequest {
                candidate_init,
                target,
                r#final,
            }))
            .await;
    }

    pub(crate) async fn send_leave_request(
        &self,
        can_reconnect: bool,
        reason: i32,
        action: i32,
        regions: Option<RegionSettings>,
    ) {
        self.client
            .livekit
            .send(Message::Leave(LeaveRequest {
                can_reconnect,
                reason,
                action,
                regions,
            }))
            .await;
    }
}
