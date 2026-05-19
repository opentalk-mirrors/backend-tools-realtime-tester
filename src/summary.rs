// SPDX-FileCopyrightText: OpenTalk GmbH <mail@opentalk.eu>
//
// SPDX-License-Identifier: EUPL-1.2

use std::fmt::Display;

use webrtc::{
    ice_transport::ice_connection_state::RTCIceConnectionState,
    peer_connection::peer_connection_state::RTCPeerConnectionState,
};

use crate::status::{InnerGlobalStatus, JoinedState};

#[derive(Debug, Default, Clone)]
pub(crate) struct SignalingConnectionCounter {
    pub(crate) pending: usize,
    pub(crate) connected: usize,
    pub(crate) disconnected: usize,
    pub(crate) failed: usize,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct IceConnectionCounter {
    pub(crate) pending: usize,
    pub(crate) connected: usize,
    pub(crate) disconnected: usize,
    pub(crate) failed: usize,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct PeerConnectionCounter {
    pub(crate) pending: usize,
    pub(crate) connected: usize,
    pub(crate) disconnected: usize,
    pub(crate) failed: usize,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Summary {
    pub(crate) total_expected_participants: u64,
    pub(crate) signaling: SignalingConnectionCounter,
    pub(crate) ice_connection: IceConnectionCounter,
    pub(crate) peer_connection: PeerConnectionCounter,
    pub(crate) errors: Vec<String>,
    pub(crate) rooms: u64,
}

impl Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f)?;
        writeln!(
            f,
            "Connected Participants: {} / {}",
            self.signaling.connected, self.total_expected_participants,
        )?;
        writeln!(f, "Total Rooms: {}", self.rooms)?;
        writeln!(f)?;
        writeln!(f, "Signaling Connections:")?;
        writeln!(f, "\tPending: {}", self.signaling.pending)?;
        writeln!(f, "\tConnected: {}", self.signaling.connected)?;
        writeln!(f, "\tDisconnected: {}", self.signaling.disconnected)?;
        writeln!(f, "\tFailed: {}", self.signaling.failed)?;
        writeln!(f)?;
        writeln!(f, "Ice Connections:")?;
        writeln!(f, "\tPending: {}", self.ice_connection.pending)?;
        writeln!(f, "\tConnected: {}", self.ice_connection.connected)?;
        writeln!(f, "\tDisconnected: {}", self.ice_connection.disconnected)?;
        writeln!(f, "\tFailed: {}", self.ice_connection.failed)?;
        writeln!(f)?;
        writeln!(f, "Peer Connections:")?;
        writeln!(f, "\tPending: {}", self.peer_connection.pending)?;
        writeln!(f, "\tConnected: {}", self.peer_connection.connected)?;
        writeln!(f, "\tDisconnected: {}", self.peer_connection.disconnected)?;
        writeln!(f, "\tFailed: {}", self.peer_connection.failed)?;
        if !self.errors.is_empty() {
            writeln!(f, "Errors:")?;
            for error in &self.errors {
                writeln!(f, "\t{error}")?;
            }
        }

        Ok(())
    }
}

impl Summary {
    #[allow(clippy::too_many_lines)]
    pub fn new(status: &InnerGlobalStatus) -> Self {
        let ice_connected = status
            .participants
            .iter()
            .filter(|(_, state)| {
                state
                    .connection
                    .ice_connection
                    .unwrap_or(RTCIceConnectionState::Unspecified)
                    == RTCIceConnectionState::Connected
            })
            .count();
        let ice_pending = status
            .participants
            .iter()
            .filter(|(_, state)| {
                let state = state
                    .connection
                    .ice_connection
                    .unwrap_or(RTCIceConnectionState::Unspecified);

                state == RTCIceConnectionState::New || state == RTCIceConnectionState::Checking
            })
            .count();
        let ice_failed = status
            .participants
            .iter()
            .filter(|(_, state)| {
                state
                    .connection
                    .ice_connection
                    .unwrap_or(RTCIceConnectionState::Unspecified)
                    == RTCIceConnectionState::Failed
            })
            .count();
        let ice_disconnected = status
            .participants
            .iter()
            .filter(|(_, state)| {
                let state = state
                    .connection
                    .ice_connection
                    .unwrap_or(RTCIceConnectionState::Unspecified);

                state == RTCIceConnectionState::Completed
                    || state == RTCIceConnectionState::Disconnected
                    || state == RTCIceConnectionState::Closed
            })
            .count();
        let peer_connected = status
            .participants
            .iter()
            .filter(|(_, state)| {
                state
                    .connection
                    .peer_connection
                    .unwrap_or(RTCPeerConnectionState::Unspecified)
                    == RTCPeerConnectionState::Connected
            })
            .count();
        let peer_pending = status
            .participants
            .iter()
            .filter(|(_, state)| {
                let state = state
                    .connection
                    .peer_connection
                    .unwrap_or(RTCPeerConnectionState::Unspecified);

                state == RTCPeerConnectionState::New || state == RTCPeerConnectionState::Connecting
            })
            .count();
        let peer_failed = status
            .participants
            .iter()
            .filter(|(_, state)| {
                state
                    .connection
                    .peer_connection
                    .unwrap_or(RTCPeerConnectionState::Unspecified)
                    == RTCPeerConnectionState::Failed
            })
            .count();
        let peer_disconnected = status
            .participants
            .iter()
            .filter(|(_, state)| {
                let state = state
                    .connection
                    .peer_connection
                    .unwrap_or(RTCPeerConnectionState::Unspecified);

                state == RTCPeerConnectionState::Closed
                    || state == RTCPeerConnectionState::Disconnected
            })
            .count();

        let signaling_pending = status
            .participants
            .iter()
            .filter(|(_, state)| state.joined_state == JoinedState::Pending)
            .count();
        let signaling_connected = status
            .participants
            .iter()
            .filter(|(_, state)| state.joined_state == JoinedState::Connected)
            .count();
        let signaling_disconnected = status
            .participants
            .iter()
            .filter(|(_, state)| state.joined_state == JoinedState::Disconnected)
            .count();
        let signaling_failed = status
            .participants
            .iter()
            .filter(|(_, state)| state.joined_state == JoinedState::Failed)
            .count();

        let mut errors = Vec::new();

        for (error_text, occurrences) in &status.errors {
            errors.push(format!("Participant task restarted {occurrences} times, because of the following error: {error_text}"));
        }

        Self {
            signaling: SignalingConnectionCounter {
                pending: signaling_pending,
                connected: signaling_connected,
                disconnected: signaling_disconnected,
                failed: signaling_failed,
            },
            ice_connection: IceConnectionCounter {
                pending: ice_pending,
                connected: ice_connected,
                disconnected: ice_disconnected,
                failed: ice_failed,
            },
            peer_connection: PeerConnectionCounter {
                pending: peer_pending,
                connected: peer_connected,
                disconnected: peer_disconnected,
                failed: peer_failed,
            },
            errors,
            rooms: status.rooms,
            total_expected_participants: status.participants.len() as u64,
        }
    }
}
