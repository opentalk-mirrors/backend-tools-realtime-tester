use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use anyhow::Result;
use parking_lot::{MappedMutexGuard, Mutex, MutexGuard};
use webrtc::{
    ice_transport::ice_connection_state::RTCIceConnectionState,
    peer_connection::peer_connection_state::RTCPeerConnectionState,
};

#[derive(Default)]
pub struct GlobalStatus {
    pub participants: Mutex<Vec<ParticipantStatus>>,
}

impl GlobalStatus {
    pub fn participant(&self, index: usize) -> MappedMutexGuard<'_, ParticipantStatus> {
        MutexGuard::map(self.participants.lock(), |p| &mut p[index])
    }

    pub fn publish_status(&self, index: usize) -> MappedMutexGuard<'_, WebRtcStatus> {
        MappedMutexGuard::map(self.participant(index), |p| &mut p.publish_status)
    }

    pub fn update_subscribe(&self, index: usize, id: &str, f: impl FnOnce(&mut WebRtcStatus)) {
        let mut lock = self.participants.lock();
        if let Some(status) = lock.get_mut(index) {
            if let Some(status) = status.subscribe_status.get_mut(id) {
                f(status);
            }
        }
    }

    pub fn add_subscribe(&self, index: usize, id: String) {
        let mut lock = self.participants.lock();
        if let Some(status) = lock.get_mut(index) {
            status.subscribe_status.insert(
                id,
                WebRtcStatus {
                    created: true,
                    webrtcup: false,
                    receiving: false,
                    ice_connection_state: RTCIceConnectionState::Unspecified,
                    peer_connection_state: RTCPeerConnectionState::Unspecified,
                },
            );
        }
    }

    pub fn remove_subscribe(&self, index: usize, id: &str) {
        let mut lock = self.participants.lock();
        if let Some(status) = lock.get_mut(index) {
            status.subscribe_status.remove(id);
        }
    }
}

#[derive(Default, Clone, PartialEq)]
pub struct ParticipantStatus {
    pub connected: bool,
    pub joined: bool,

    pub error: Option<String>,

    pub publish_status: WebRtcStatus,
    pub subscribe_status: HashMap<String, WebRtcStatus>,
}

#[derive(Default, Clone, Copy, PartialEq)]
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

    Ok(status)
}

fn run(status: Arc<GlobalStatus>, without_media: bool) -> ! {
    let mut last_state = status.participants.lock().clone();

    let mut last_write = Instant::now();

    loop {
        thread::sleep(Duration::from_secs(1));

        let current_state = status.participants.lock();

        if last_state != *current_state {
            last_state.clone_from(&current_state);
        } else if last_write.elapsed() < Duration::from_secs(30) {
            continue;
        }

        drop(current_state);

        last_write = Instant::now();

        let mut errors: BTreeMap<&str, u32> = BTreeMap::new();

        let mut participant_error = 0;

        let mut active_websocket_connections = 0;
        let mut rooms_joined = 0;

        let mut webrtc_publish_created = 0;
        let mut webrtc_publish_up = 0;
        let mut webrtc_publish_receiving = 0;

        let mut ice_connection_states: BTreeMap<u8, u32> = BTreeMap::new();
        let mut peer_connection_states: BTreeMap<u8, u32> = BTreeMap::new();

        let mut webrtc_subscription_created = 0;
        let mut webrtc_subscription_up = 0;
        let mut webrtc_subscription_receiving = 0;

        for p in &last_state {
            if let Some(e) = &p.error {
                participant_error += 1;
                *errors.entry(e.as_str()).or_default() += 1;
                continue;
            }

            if !p.connected {
                continue;
            }

            active_websocket_connections += 1;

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

        println!();
        println!(
            "Status update:\n\
            Participants error'd:     {participant_error}\n\
            Websocket connections:    {active_websocket_connections}\n\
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
