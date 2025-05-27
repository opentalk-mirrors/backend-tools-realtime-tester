use livekit_protocol::ParticipantTracks;

use crate::signaling::proto;

#[derive(Debug, Default)]
pub(crate) struct Room {
    pub(crate) name: String,
    pub(crate) audio_tracks: Vec<String>,
    pub(crate) video_tracks: Vec<String>,
    pub(crate) participant_tracks: Vec<ParticipantTracks>,
}

impl Room {
    pub(crate) fn publishes(&self, participant: &proto::Participant) -> bool {
        self.participant_tracks
            .iter()
            .any(|track| track.participant_sid == participant.id)
    }

    pub(crate) fn create_unsubscribe_request(
        &self,
        old: &proto::Participant,
    ) -> livekit_protocol::signal_request::Message {
        let track_sids = self
            .participant_tracks
            .iter()
            .filter_map(|pt| {
                if pt.participant_sid == old.id {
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
            .filter(|track| track.participant_sid != old.id)
            .cloned()
            .collect();

        livekit_protocol::signal_request::Message::Subscription(
            livekit_protocol::UpdateSubscription {
                track_sids,
                subscribe: false,
                participant_tracks,
            },
        )
    }
    pub(crate) fn create_subscribe_request(
        &self,
        new: &proto::Participant,
    ) -> livekit_protocol::signal_request::Message {
        let track_sids = self
            .participant_tracks
            .iter()
            .filter_map(|pt| {
                if pt.participant_sid == new.id {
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
            .filter(|track| track.participant_sid == new.id)
            .cloned()
            .collect();

        livekit_protocol::signal_request::Message::Subscription(
            livekit_protocol::UpdateSubscription {
                track_sids,
                subscribe: true,
                participant_tracks,
            },
        )
    }
}
