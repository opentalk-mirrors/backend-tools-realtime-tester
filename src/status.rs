use anyhow::Result;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Default)]
pub struct GlobalStatus {
    pub participants: Mutex<Vec<ParticipantStatus>>,
}

impl GlobalStatus {
    pub fn update_publish(&self, number: usize, f: impl FnOnce(&mut WebRtcStatus)) {
        let mut lock = self.participants.lock().unwrap();
        if let Some(status) = lock.get_mut(number) {
            f(&mut status.publish_status);
        }
    }

    pub fn update_subscribe(&self, number: usize, id: &str, f: impl FnOnce(&mut WebRtcStatus)) {
        let mut lock = self.participants.lock().unwrap();
        if let Some(status) = lock.get_mut(number) {
            if let Some(status) = status.subscribe_status.get_mut(id) {
                f(status);
            }
        }
    }

    pub fn add_subscribe(&self, number: usize, id: String) {
        let mut lock = self.participants.lock().unwrap();
        if let Some(status) = lock.get_mut(number) {
            status.subscribe_status.insert(
                id,
                WebRtcStatus {
                    created: true,
                    completed: false,
                    webrtcup: false,
                },
            );
        }
    }

    pub fn remove_subscribe(&self, number: usize, id: &str) {
        let mut lock = self.participants.lock().unwrap();
        if let Some(status) = lock.get_mut(number) {
            status.subscribe_status.remove(id);
        }
    }
}

#[derive(Default, Clone, PartialEq)]
pub struct ParticipantStatus {
    pub connected: bool,
    pub joined: bool,

    pub error: bool,

    pub publish_status: WebRtcStatus,
    pub subscribe_status: HashMap<String, WebRtcStatus>,
}

#[derive(Default, Clone, Copy, PartialEq)]
pub struct WebRtcStatus {
    pub created: bool,
    pub completed: bool,
    pub webrtcup: bool,
}

pub fn init() -> Result<Arc<GlobalStatus>> {
    let status = Arc::new(GlobalStatus::default());

    DrawThread::init(status.clone())?.spawn();

    Ok(status)
}

struct DrawThread {
    status: Arc<GlobalStatus>,
}

impl DrawThread {
    pub fn init(status: Arc<GlobalStatus>) -> Result<Self> {
        Ok(Self { status })
    }

    pub fn spawn(self) -> thread::JoinHandle<()> {
        thread::spawn(|| self.run())
    }

    fn run(self) -> ! {
        let mut last_state = self.status.participants.lock().unwrap().clone();

        let mut last_write = Instant::now();

        loop {
            thread::sleep(Duration::from_secs(1));

            let current_state = self.status.participants.lock().unwrap();

            if last_state != *current_state {
                last_state.clone_from(&current_state);
            } else if last_write.elapsed() < Duration::from_secs(30) {
                continue;
            }

            drop(current_state);

            last_write = Instant::now();

            let mut participant_error = 0;

            let mut active_websocket_connections = 0;
            let mut rooms_joined = 0;

            let mut webrtc_publish_created = 0;
            let mut webrtc_publish_completed = 0;
            let mut webrtc_publish_up = 0;

            let mut webrtc_subscription_created = 0;
            let mut webrtc_subscription_completed = 0;
            let mut webrtc_subscription_up = 0;

            for p in &last_state {
                if p.error {
                    participant_error += 1;
                    continue;
                }

                if p.connected {
                    active_websocket_connections += 1;
                }

                if p.joined {
                    rooms_joined += 1;
                }

                if p.publish_status.created {
                    webrtc_publish_created += 1;
                }

                if p.publish_status.completed {
                    webrtc_publish_completed += 1;
                }

                if p.publish_status.webrtcup {
                    webrtc_publish_up += 1;
                }

                for sub in p.subscribe_status.values() {
                    if sub.created {
                        webrtc_subscription_created += 1;
                    }

                    if sub.completed {
                        webrtc_subscription_completed += 1;
                    }

                    if sub.webrtcup {
                        webrtc_subscription_up += 1;
                    }
                }
            }

            println!(
                "Status update\n\
                      Participants error'd:     {participant_error}\n\
                      Websocket connections:    {active_websocket_connections}\n\
                      Room joined:              {rooms_joined}\n\
                      WebRTC publish created:   {webrtc_publish_created}\n\
                      WebRTC publish completed: {webrtc_publish_completed}\n\
                      WebRTC publish up:        {webrtc_publish_up}\n\
                      WebRTC subscriptions up:  {webrtc_subscription_created}\n\
                      WebRTC subscriptions up:  {webrtc_subscription_completed}\n\
                      WebRTC subscriptions up:  {webrtc_subscription_up}\n\
            "
            );
        }
    }
}
