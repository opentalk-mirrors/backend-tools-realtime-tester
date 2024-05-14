use anyhow::Result;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::{fmt, thread};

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
    pub publish_status: WebRtcStatus,
    pub subscribe_status: HashMap<String, WebRtcStatus>,
}

impl fmt::Display for ParticipantStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "publish: {}/{}/{} ",
            if self.publish_status.created { 1 } else { 0 },
            if self.publish_status.completed { 1 } else { 0 },
            if self.publish_status.webrtcup { 1 } else { 0 }
        )?;

        let created = self
            .subscribe_status
            .iter()
            .filter(|(_, x)| x.created)
            .count();
        let completed = self
            .subscribe_status
            .iter()
            .filter(|(_, x)| x.completed)
            .count();
        let webrtcup = self
            .subscribe_status
            .iter()
            .filter(|(_, x)| x.webrtcup)
            .count();

        writeln!(
            f,
            "subscriptions: status={}/{}/{} len={}",
            created,
            completed,
            webrtcup,
            self.subscribe_status.len()
        )
    }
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

    fn run(self) {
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

            let participants: String = last_state
                .iter()
                .map(|participants| participants.to_string())
                .collect();

            println!("Status update:\n{participants}");
        }
    }
}
