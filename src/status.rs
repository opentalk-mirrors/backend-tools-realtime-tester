// SPDX-FileCopyrightText: OpenTalk GmbH <mail@opentalk.eu>
//
// SPDX-License-Identifier: EUPL-1.2

use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    sync::Arc,
    thread,
    time::Duration,
};

use anyhow::Result;
use axum::routing::get;
use parking_lot::Mutex;
use webrtc::{
    ice_transport::ice_connection_state::RTCIceConnectionState,
    peer_connection::peer_connection_state::RTCPeerConnectionState,
};

use crate::summary::Summary;

#[derive(Default)]
pub struct GlobalStatus {
    pub inner: Mutex<InnerGlobalStatus>,
}

#[derive(Debug, Clone)]
pub struct ParticipantStatus {
    pub connection: WebRtcStatus,
    pub joined_state: JoinedState,
}

#[derive(Default, Debug, Clone)]
pub struct InnerGlobalStatus {
    pub participants: BTreeMap<u64, ParticipantStatus>,
    pub errors: HashMap<String, u64>,
    pub rooms: u64,
}

impl InnerGlobalStatus {
    pub fn insert_or_get_participant(
        &mut self,
        index: u64,
        joined_state: Option<JoinedState>,
    ) -> &mut ParticipantStatus {
        self.participants
            .entry(index)
            .or_insert_with(|| ParticipantStatus {
                connection: WebRtcStatus::default(),
                joined_state: joined_state
                    .expect("joined state must be given when there's no participant in map"),
            })
    }
}

#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub enum JoinedState {
    #[default]
    Unspecified,
    Pending,
    Connected,
    Disconnected,
    Failed,
}

impl From<RTCIceConnectionState> for JoinedState {
    fn from(ice_connection_state: RTCIceConnectionState) -> JoinedState {
        match ice_connection_state {
            RTCIceConnectionState::Unspecified => JoinedState::Unspecified,
            RTCIceConnectionState::New | RTCIceConnectionState::Checking => JoinedState::Pending,
            RTCIceConnectionState::Connected => JoinedState::Connected,
            RTCIceConnectionState::Closed
            | RTCIceConnectionState::Disconnected
            | RTCIceConnectionState::Completed => JoinedState::Disconnected,
            RTCIceConnectionState::Failed => JoinedState::Failed,
        }
    }
}

impl From<RTCPeerConnectionState> for JoinedState {
    fn from(peer_connection_state: RTCPeerConnectionState) -> JoinedState {
        match peer_connection_state {
            RTCPeerConnectionState::Unspecified => JoinedState::Unspecified,
            RTCPeerConnectionState::Connecting | RTCPeerConnectionState::New => {
                JoinedState::Pending
            }
            RTCPeerConnectionState::Connected => JoinedState::Connected,
            RTCPeerConnectionState::Closed | RTCPeerConnectionState::Disconnected => {
                JoinedState::Disconnected
            }
            RTCPeerConnectionState::Failed => JoinedState::Failed,
        }
    }
}

pub struct PrometheusState {
    registry: prometheus::Registry,
    ice_connections: TestingStatus,
    peer_connections: TestingStatus,
    participants: SignalingState,
    rooms: prometheus::Counter,
}

#[derive(Debug)]
pub struct SignalingState {
    pending: prometheus::Counter,
    connected: prometheus::Counter,
    disconnected: prometheus::Counter,
    failed: prometheus::Counter,
    successful: prometheus::Counter,
}

impl SignalingState {
    pub fn register(&self, registry: &mut prometheus::Registry) -> Result<()> {
        registry.register(Box::new(self.pending.clone()))?;
        registry.register(Box::new(self.connected.clone()))?;
        registry.register(Box::new(self.disconnected.clone()))?;
        registry.register(Box::new(self.failed.clone()))?;
        registry.register(Box::new(self.successful.clone()))?;

        Ok(())
    }
}

impl Default for SignalingState {
    fn default() -> Self {
        Self {
            pending: prometheus::Counter::new(
                "signaling_pending",
                "The total amount of signaling connections about to connect",
            )
            .unwrap(),
            connected: prometheus::Counter::new(
                "signaling_connected",
                "The total amount of signaling connections that are connected",
            )
            .unwrap(),
            disconnected: prometheus::Counter::new(
                "signaling_disconnected",
                "The total amount of signaling connections that are disconnected",
            )
            .unwrap(),
            failed: prometheus::Counter::new(
                "signaling_failed",
                "The total amount of signaling connections whose connection failed",
            )
            .unwrap(),
            successful: prometheus::Counter::new(
                "signaling_successful",
                "The total amount of signaling connections that are in a successful state",
            )
            .unwrap(),
        }
    }
}

impl From<&InnerGlobalStatus> for PrometheusState {
    // The conversion is quite verbose
    #[allow(clippy::too_many_lines)]
    fn from(status: &InnerGlobalStatus) -> PrometheusState {
        let state = PrometheusState::default();

        let Summary {
            signaling,
            ice_connection,
            peer_connection,
            rooms,
            errors: _,
            total_expected_participants: _,
        } = Summary::new(status);

        state
            .ice_connections
            .established
            .inc_by(ice_connection.connected as f64);
        state
            .ice_connections
            .connected_failed
            .inc_by(ice_connection.failed as f64);
        state
            .ice_connections
            .connections_disconnected
            .inc_by(ice_connection.disconnected as f64);
        state
            .ice_connections
            .connection_pending
            .inc_by(ice_connection.pending as f64);

        let ice_successful = ice_connection.connected + ice_connection.disconnected;
        state
            .ice_connections
            .connected_successful
            .inc_by(ice_successful as f64);

        state
            .peer_connections
            .established
            .inc_by(peer_connection.connected as f64);
        state
            .peer_connections
            .connected_failed
            .inc_by(peer_connection.failed as f64);
        state
            .peer_connections
            .connections_disconnected
            .inc_by(peer_connection.disconnected as f64);
        state
            .peer_connections
            .connection_pending
            .inc_by(peer_connection.pending as f64);
        let peer_successful = peer_connection.connected + peer_connection.disconnected;

        state
            .peer_connections
            .connected_successful
            .inc_by(peer_successful as f64);

        state.participants.pending.inc_by(signaling.pending as f64);
        state
            .participants
            .connected
            .inc_by(signaling.connected as f64);
        state
            .participants
            .disconnected
            .inc_by(signaling.disconnected as f64);
        state.participants.failed.inc_by(signaling.failed as f64);

        let signaling_successful = signaling.connected + signaling.disconnected;
        state
            .participants
            .successful
            .inc_by(signaling_successful as f64);

        state.rooms.inc_by(rooms as f64);

        state
    }
}

impl Default for PrometheusState {
    fn default() -> Self {
        let mut s = Self {
            registry: prometheus::Registry::new(),
            ice_connections: TestingStatus::new("ice"),
            peer_connections: TestingStatus::new("peer"),
            participants: SignalingState::default(),
            rooms: prometheus::Counter::new("rooms", "The total amount of rooms").unwrap(),
        };

        s.ice_connections.register(&mut s.registry).unwrap();
        s.peer_connections.register(&mut s.registry).unwrap();
        s.participants.register(&mut s.registry).unwrap();
        s.registry.register(Box::new(s.rooms.clone())).unwrap();

        s
    }
}

// Tracker for Status
#[derive(Debug, Clone)]
pub struct TestingStatus {
    pub established: prometheus::Counter,
    pub connected_successful: prometheus::Counter,
    pub connected_failed: prometheus::Counter,
    pub connections_disconnected: prometheus::Counter,
    pub connection_pending: prometheus::Counter,
}

impl TestingStatus {
    fn new(prefix: &str) -> Self {
        Self {
            established: prometheus::Counter::new(
                format!("{prefix}_established"),
                "All established connections",
            )
            .unwrap(),
            connected_successful: prometheus::Counter::new(
                format!("{prefix}_connected_successful"),
                "All successful connections",
            )
            .unwrap(),
            connected_failed: prometheus::Counter::new(
                format!("{prefix}_connected_failed"),
                "All failed connections",
            )
            .unwrap(),
            connections_disconnected: prometheus::Counter::new(
                format!("{prefix}_connections_disconnected"),
                "All disconnected connections",
            )
            .unwrap(),
            connection_pending: prometheus::Counter::new(
                format!("{prefix}_connection_pending"),
                "All pending connections",
            )
            .unwrap(),
        }
    }

    pub fn register(&self, registry: &mut prometheus::Registry) -> Result<()> {
        registry.register(Box::new(self.established.clone()))?;
        registry.register(Box::new(self.connected_successful.clone()))?;
        registry.register(Box::new(self.connected_failed.clone()))?;
        registry.register(Box::new(self.connections_disconnected.clone()))?;
        registry.register(Box::new(self.connection_pending.clone()))?;

        Ok(())
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct WebRtcStatus {
    pub ice_connection: Option<RTCIceConnectionState>,
    pub peer_connection: Option<RTCPeerConnectionState>,
}

pub fn init(without_media: bool, address: SocketAddr) -> Arc<GlobalStatus> {
    let status = Arc::new(GlobalStatus::default());

    let s = status.clone();
    thread::spawn(move || run(&s, without_media));

    let s = status.clone();
    tokio::spawn(async move {
        let app = axum::Router::new().route("/metrics", get(async move || get_metrics(&s)));

        match tokio::net::TcpListener::bind(address).await {
            Ok(listener) => {
                log::info!("Metrics-Server: Listening on {address}");
                axum::serve(listener, app).await.unwrap();
            }
            Err(e) => {
                log::error!("Metric server could not be started: {e}");
            }
        }
    });

    status
}

fn run(status: &Arc<GlobalStatus>, _without_media: bool) -> ! {
    loop {
        thread::sleep(Duration::from_secs(2));
        let summary = Summary::new(&status.inner.lock());

        log::info!("--------- START ---------");
        log::info!("{summary}");
        log::info!("---------- END ----------");
    }
}

fn get_metrics(s: &Arc<GlobalStatus>) -> String {
    let prometheus_state = PrometheusState::from(&*s.inner.lock());
    let encoder = prometheus::TextEncoder::new();
    let mut buffer = String::new();
    let metric_families = prometheus_state.registry.gather();
    encoder.encode_utf8(&metric_families, &mut buffer).unwrap();

    buffer
}
