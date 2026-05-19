// SPDX-FileCopyrightText: OpenTalk GmbH <mail@opentalk.eu>
//
// SPDX-License-Identifier: EUPL-1.2

use livekit_protocol::ParticipantTracks;
use opentalk_client::{Participant, types::signaling::ParticipantId};

#[allow(clippy::struct_field_names)]
#[derive(Debug, Default)]
pub(crate) struct RoomData {
    pub(crate) audio_tracks: Vec<String>,
    pub(crate) video_tracks: Vec<String>,
    pub(crate) participant_tracks: Vec<ParticipantTracks>,
}

impl RoomData {
    pub(crate) fn publishes(&self, participant: &Participant) -> bool {
        self.participant_tracks
            .iter()
            .any(|track| track.participant_sid == participant.id.to_string())
    }

    pub(crate) fn participant_tracks(
        &self,
        participant: &ParticipantId,
    ) -> (Vec<String>, Vec<ParticipantTracks>) {
        let track_sids = self
            .participant_tracks
            .iter()
            .filter_map(|pt| {
                if pt.participant_sid == participant.to_string() {
                    Some(pt.track_sids.clone())
                } else {
                    None
                }
            })
            .filter(|tracks| tracks.iter().any(|track| self.video_tracks.contains(track)))
            .flatten()
            .collect();

        let participant_tracks = self
            .participant_tracks
            .iter()
            .filter(|track| track.participant_sid != participant.to_string())
            .cloned()
            .collect();

        (track_sids, participant_tracks)
    }
}
