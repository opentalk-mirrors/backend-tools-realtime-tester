use crate::http::start;
use crate::media::{HandleEvent, MediaTaskHandle, Target};
use crate::settings::Settings;
use crate::websocket::{Participant, Websocket, WebsocketEvent};
use anyhow::Result;
use rand::Rng;
use reqwest::Client;
use std::future::pending;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::{interval, Interval, Sleep};

/// State of the signaling task
enum State {
    /// Running until state changes
    Running,

    /// An error occurred and the SIP session has to be terminated
    Quitting,
}

/// Per Call main-loop
///
/// Handles all the signaling associated with SIP (after accepting the Call)
/// and the websocket connection to the controller.
pub struct Signaling {
    settings: Arc<Settings>,

    /// Reqwest HTTP client
    client: Client,

    /// Name of the user (usually the phone number or Anonymous)
    name: Option<String>,

    /// The websocket connection to the controller
    /// Will be initialized once the user typed in
    /// the correct digits to enter a room
    websocket: Option<Websocket>,

    /// Handle to the media task
    media: MediaTaskHandle,

    /// Current state of the signaling
    state: State,

    /// DTMF ID is set before connecting the websocket
    dtmf_id: String,
    /// DTMF ID is set before connecting the websocket
    dtmf_pw: String,

    /// List of participants inside the room,
    /// unused before initiating the websocket connection
    participants: Vec<Participant>,

    /// Interval in which actions are taken
    action_interval: Interval,

    timeout: Pin<Box<Sleep>>,

    /// Application shutdown signal
    shutdown: broadcast::Receiver<()>,
}

impl Signaling {
    /// Create a new Signaling from a newly established SIP session
    pub fn new(
        settings: Arc<Settings>,
        client: Client,
        name: Option<String>,
        media: MediaTaskHandle,
        shutdown: broadcast::Receiver<()>,
        timeout: Sleep,
    ) -> Self {
        Self {
            settings,
            client,
            name,
            websocket: None,
            media,
            state: State::Running,
            dtmf_id: String::new(),
            dtmf_pw: String::new(),
            participants: Vec::new(),
            action_interval: interval(Duration::from_secs(5)),
            timeout: Box::pin(timeout),
            shutdown,
        }
    }

    /// Run until completion
    pub async fn run(&mut self) -> Result<()> {
        while matches!(self.state, State::Running) {
            tokio::select! {
                _ = self.action_interval.tick() => {
                    self.take_random_action().await?;
                }
                _ = &mut self.timeout => {
                    // self.state = State::Quitting;
                }
                event = self.media.poll_event() => {
                    if let Err(e) = self.handle_media_event(event).await {
                        log::error!("failed to handle media event, {:?}", e);
                        self.state = State::Quitting;
                    }
                }
                event = websocket_receive(&mut self.websocket) => {
                    if let Err(e) = self.handle_websocket_event(event).await {
                        log::error!("failed to handle websocket event, {:?}", e);
                        self.state = State::Quitting;
                    }
                }
                _ = self.shutdown.recv() => {
                    self.state = State::Quitting;
                }
            }
        }

        if let Some(websocket) = &mut self.websocket {
            websocket.close().await?;
        }

        Ok(())
    }

    pub async fn join_(&mut self, id: String, pw: String) -> Result<()> {
        self.dtmf_id = id;
        self.dtmf_pw = pw;

        self.join().await?;

        // Send publish command to media task
        self.media.send_create_publish()?;

        // Websocket is set on join
        let websocket = self.websocket.as_mut().unwrap();

        // Subscribe to all participants that currently publish
        for participant in &self.participants {
            if participant.control.left_at.is_none() && participant.media.video.is_some() {
                websocket.subscribe(participant.id).await?;
            }
        }

        Ok(())
    }

    async fn handle_media_event(&mut self, event: HandleEvent) -> Result<()> {
        match event {
            HandleEvent::Error => {
                self.state = State::Quitting;
            }
            HandleEvent::IceCandidate {
                target,
                candidate,
                mline_index,
            } => {
                if let Some(websocket) = &mut self.websocket {
                    match target {
                        Target::Publish => {
                            websocket
                                .send_ice_candidate(None, candidate, mline_index)
                                .await?
                        }
                        Target::Subscribe(uuid) => {
                            websocket
                                .send_ice_candidate(Some(uuid), candidate, mline_index)
                                .await?
                        }
                    }
                }
            }
            HandleEvent::NoMoreIceCandidates(target) => {
                if let Some(websocket) = &mut self.websocket {
                    match target {
                        Target::Publish => {
                            websocket.publish_complete().await?;
                        }
                        Target::Subscribe(uuid) => {
                            websocket.subscribe_complete(uuid).await?;
                        }
                    }
                }
            }
            HandleEvent::PublishOffer(offer) => {
                if let Some(websocket) = &mut self.websocket {
                    websocket.publish(&offer).await?;
                }
            }
            HandleEvent::SubscribeAnswer { uuid, answer } => {
                if let Some(websocket) = &mut self.websocket {
                    websocket.subscribe_answer(uuid, answer).await?;
                }
            }
        }

        Ok(())
    }

    async fn handle_websocket_event(&mut self, event: Result<WebsocketEvent>) -> Result<()> {
        let websocket = self.websocket.as_mut().expect("websocket must be set");

        match event? {
            WebsocketEvent::SubscribeOffer { offer, uuid } => {
                self.media.send_create_subscribe(uuid, offer)?;
            }
            WebsocketEvent::PublishResponse { response } => {
                self.media.send_publish_response(response)?;
            }
            WebsocketEvent::Joined(participant) => {
                log::debug!("Participant {} joined!", participant.id);

                if participant.media.video.is_some() {
                    websocket.subscribe(participant.id).await?;
                }

                self.participants.push(participant);
            }
            WebsocketEvent::Update(updated) => {
                if let Some(current) = self.participants.iter_mut().find(|p| p.id == updated.id) {
                    match (&current.media.video, &updated.media.video) {
                        (Some(_), None) => {
                            log::debug!("Participant {} no longer publishing!", updated.id);

                            self.media.send_remove_subscribe(updated.id)?;
                        }
                        (None, Some(_)) => {
                            log::debug!("Participant {} is now publishing!", updated.id);

                            websocket.subscribe(updated.id).await?;
                        }
                        _ => {
                            // ignore
                        }
                    }

                    // update participant state
                    *current = updated;
                } else {
                    log::warn!("received update for unknown participant");
                }
            }
            WebsocketEvent::Left(assoc) => {
                if let Some(i) = self.participants.iter().position(|p| p.id == assoc.id) {
                    let participant = self.participants.remove(i);

                    if participant.media.video.is_some() {
                        self.media.send_remove_subscribe(participant.id)?;
                    }
                }
            }
        }

        Ok(())
    }

    async fn join(&mut self) -> Result<()> {
        let ticket = start(
            &self.client,
            &self.settings.controller,
            &self.dtmf_id,
            &self.dtmf_pw,
        )
        .await?;

        let mut websocket = Websocket::connect(&self.settings.controller, ticket).await?;

        let name = self.name.as_deref().unwrap_or("Anonymous");

        self.participants = websocket.join(name).await?;

        self.websocket = Some(websocket);

        Ok(())
    }

    async fn take_random_action(&mut self) -> Result<()> {
        if let Some(websocket) = &mut self.websocket {
            let x: i32 = {
                let mut x = rand::thread_rng();
                x.gen_range(0..2)
            };

            match x {
                0 => {
                    // if self.settings.stress.send_chat_messages {
                    //     websocket.send_chat_message().await
                    // } else {
                    //     Ok(())
                    // }
                    Ok(())
                }
                1 => {
                    // if self.settings.stress.send_chat_messages {
                    //     // websocket.send_mute(rand::random(), false).await

                    // } else {
                    //     Ok(())
                    // }

                    Ok(())
                }
                _ => unreachable!(),
            }
        } else {
            Ok(())
        }
    }
}

async fn websocket_receive(websocket: &mut Option<Websocket>) -> Result<WebsocketEvent> {
    if let Some(websocket) = websocket {
        websocket.receive().await
    } else {
        pending().await
    }
}
