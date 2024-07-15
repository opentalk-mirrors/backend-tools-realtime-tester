use std::{collections::BTreeMap, fmt::Write, sync::Arc, thread, time::Duration};

use anyhow::Result;
use axum::routing::get;
use parking_lot::{MappedMutexGuard, Mutex, MutexGuard};
use slotmap::{DefaultKey, SlotMap};
use webrtc::{
    ice_transport::ice_connection_state::RTCIceConnectionState,
    peer_connection::peer_connection_state::RTCPeerConnectionState,
};

#[derive(Default)]
pub struct GlobalStatus {
    pub participants: Mutex<Vec<ParticipantStatus>>,
}

impl GlobalStatus {
    pub fn has_subscribe(&self, index: usize, key: DefaultKey) -> bool {
        self.participants
            .lock()
            .get(index)
            .map(|p| p.subscribe_status.contains_key(key))
            .unwrap_or_default()
    }

    pub fn participant(&self, index: usize) -> MappedMutexGuard<'_, ParticipantStatus> {
        MutexGuard::map(self.participants.lock(), |p| &mut p[index])
    }

    pub fn publish_status(&self, index: usize) -> MappedMutexGuard<'_, WebRtcStatus> {
        MappedMutexGuard::map(self.participant(index), |p| &mut p.publish_status)
    }

    pub fn update_subscribe(
        &self,
        index: usize,
        key: DefaultKey,
        f: impl FnOnce(&mut WebRtcStatus),
    ) {
        let mut lock = self.participants.lock();
        if let Some(status) = lock.get_mut(index) {
            if let Some(status) = status.subscribe_status.get_mut(key) {
                f(status);
            }
        }
    }

    #[must_use]
    pub fn add_subscribe(&self, index: usize) -> DefaultKey {
        let mut lock = self.participants.lock();
        let status = lock.get_mut(index).unwrap();

        status.subscribe_status.insert(WebRtcStatus {
            created: true,
            webrtcup: false,
            receiving: false,
            ice_connection_state: RTCIceConnectionState::Unspecified,
            peer_connection_state: RTCPeerConnectionState::Unspecified,
        })
    }

    pub fn remove_subscribe(&self, index: usize, key: DefaultKey) {
        let mut lock = self.participants.lock();
        if let Some(status) = lock.get_mut(index) {
            status.subscribe_status.remove(key);
        }
    }
}

#[derive(Default, Clone)]
pub struct ParticipantStatus {
    pub connected: bool,
    pub joined: bool,

    pub error: Option<String>,

    pub publish_status: WebRtcStatus,
    pub subscribe_status: SlotMap<DefaultKey, WebRtcStatus>,
}

#[derive(Default, Clone, Copy)]
pub struct WebRtcStatus {
    pub created: bool,
    pub webrtcup: bool,
    pub receiving: bool,
    pub ice_connection_state: RTCIceConnectionState,
    pub peer_connection_state: RTCPeerConnectionState,
}

pub fn init(without_media: bool) -> Result<Arc<GlobalStatus>> {
    let status = Arc::new(GlobalStatus::default());

    let s = status.clone();
    thread::spawn(move || run(s, without_media));

    let s = status.clone();
    tokio::spawn(async move {
        let app = axum::Router::new().route("/metrics", get(move || get_metrics(s.clone())));

        let listener = tokio::net::TcpListener::bind("0.0.0.0:9100").await.unwrap();
        axum::serve(listener, app).await.unwrap();
    });

    Ok(status)
}

fn run(status: Arc<GlobalStatus>, without_media: bool) -> ! {
    loop {
        thread::sleep(Duration::from_secs(1));

        let state = status.participants.lock();

        let Metrics {
            errors,
            participant_error,
            websocket_connections,
            rooms_joined,
            webrtc_publish_created,
            webrtc_publish_up,
            webrtc_publish_receiving,
            ice_connection_states,
            peer_connection_states,
            webrtc_subscription_created,
            webrtc_subscription_up,
            webrtc_subscription_receiving,
        } = collect_metrics(&state);

        println!();
        println!(
            "Status update:\n\
            Participants error'd:     {participant_error}\n\
            Websocket connections:    {websocket_connections}\n\
            Room joined:              {rooms_joined}"
        );

        if !without_media {
            println!(
                "WebRTC publish created:        {webrtc_publish_created}\n\
                WebRTC publish up:              {webrtc_publish_up}\n\
                WebRTC publish receiving:       {webrtc_publish_receiving}\n\
                WebRTC subscriptions created:   {webrtc_subscription_created}\n\
                WebRTC subscriptions up:        {webrtc_subscription_up}\n\
                WebRTC subscriptions receiving: {webrtc_subscription_receiving}"
            );

            println!("\nICE connection states:");
            for (state, n) in ice_connection_states {
                let state = RTCIceConnectionState::from(state);

                println!("  {state:?}:\t{n}");
            }
            println!("\nPeer connection states:");
            for (state, n) in peer_connection_states {
                let state = RTCPeerConnectionState::from(state);

                println!("  {state:?}:\t{n}");
            }
        }

        for (e, n) in errors {
            println!("\nGot following error on {n} participants:\n{e}");
        }
    }
}

struct Metrics<'i> {
    errors: BTreeMap<&'i str, u32>,
    participant_error: i32,
    websocket_connections: i32,
    rooms_joined: i32,
    webrtc_publish_created: i32,
    webrtc_publish_up: i32,
    webrtc_publish_receiving: i32,
    ice_connection_states: BTreeMap<u8, u32>,
    peer_connection_states: BTreeMap<u8, u32>,
    webrtc_subscription_created: i32,
    webrtc_subscription_up: i32,
    webrtc_subscription_receiving: i32,
}

fn collect_metrics(last_state: &Vec<ParticipantStatus>) -> Metrics {
    let mut errors: BTreeMap<&str, u32> = BTreeMap::new();

    let mut participant_error = 0;

    let mut websocket_connections = 0;
    let mut rooms_joined = 0;

    let mut webrtc_publish_created = 0;
    let mut webrtc_publish_up = 0;
    let mut webrtc_publish_receiving = 0;

    let mut ice_connection_states: BTreeMap<u8, u32> = BTreeMap::new();
    let mut peer_connection_states: BTreeMap<u8, u32> = BTreeMap::new();

    let mut webrtc_subscription_created = 0;
    let mut webrtc_subscription_up = 0;
    let mut webrtc_subscription_receiving = 0;

    for p in last_state {
        if let Some(e) = &p.error {
            participant_error += 1;
            *errors.entry(e.as_str()).or_default() += 1;
            continue;
        }

        if !p.connected {
            continue;
        }

        websocket_connections += 1;

        if p.joined {
            rooms_joined += 1;
        }

        if p.publish_status.created {
            webrtc_publish_created += 1;
        }

        if p.publish_status.webrtcup {
            webrtc_publish_up += 1;
        }

        if p.publish_status.receiving {
            webrtc_publish_receiving += 1;
        }

        *ice_connection_states
            .entry(p.publish_status.ice_connection_state as u8)
            .or_default() += 1;

        *peer_connection_states
            .entry(p.publish_status.peer_connection_state as u8)
            .or_default() += 1;

        for sub in p.subscribe_status.values() {
            if sub.created {
                webrtc_subscription_created += 1;
            }

            if sub.webrtcup {
                webrtc_subscription_up += 1;
            }

            if sub.receiving {
                webrtc_subscription_receiving += 1;
            }

            *ice_connection_states
                .entry(sub.ice_connection_state as u8)
                .or_default() += 1;
            *peer_connection_states
                .entry(sub.peer_connection_state as u8)
                .or_default() += 1;
        }
    }

    Metrics {
        errors,
        participant_error,
        websocket_connections,
        rooms_joined,
        webrtc_publish_created,
        webrtc_publish_up,
        webrtc_publish_receiving,
        ice_connection_states,
        peer_connection_states,
        webrtc_subscription_created,
        webrtc_subscription_up,
        webrtc_subscription_receiving,
    }
}

async fn get_metrics(s: Arc<GlobalStatus>) -> String {
    let Metrics {
        errors: _,
        participant_error: _,
        websocket_connections,
        rooms_joined,
        webrtc_publish_created,
        webrtc_publish_up,
        webrtc_publish_receiving,
        ice_connection_states,
        peer_connection_states,
        webrtc_subscription_created,
        webrtc_subscription_up,
        webrtc_subscription_receiving,
    } = collect_metrics(&s.participants.lock());

    let mut dyn_metrics = String::new();

    for (state, n) in ice_connection_states {
        let state = RTCIceConnectionState::from(state);

        writeln!(
            &mut dyn_metrics,
            "ice_connection_state{{state=\"{state}\"}} {n}"
        )
        .unwrap();
    }

    for (state, n) in peer_connection_states {
        let state = RTCPeerConnectionState::from(state);

        writeln!(
            &mut dyn_metrics,
            "peer_connection_state{{state=\"{state}\"}} {n}"
        )
        .unwrap();
    }

    format!(
        "{dyn_metrics}\
        websocket_connections {websocket_connections}\n\
        participants_joined {rooms_joined}\n\
        webrtc_publish_created {webrtc_publish_created}\n\
        webrtc_publish_up {webrtc_publish_up}\n\
        webrtc_publish_receiving {webrtc_publish_receiving}\n\
        webrtc_subscription_created {webrtc_subscription_created}\n\
        webrtc_subscription_up {webrtc_subscription_up}\n\
        webrtc_subscription_receiving {webrtc_subscription_receiving}\n\
        "
    )
}
