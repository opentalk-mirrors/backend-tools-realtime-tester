use crate::media::{MediaPipelineHandle, MediaToSignalingMessage, Target};
use crate::settings::ControllerSettings;
use anyhow::{bail, Context, Result};
use futures::{SinkExt, StreamExt};
use reqwest::header::SEC_WEBSOCKET_PROTOCOL;
use serde_json::json;
use std::fmt::Display;
use tokio::net::TcpStream;
use tokio::select;
use tokio::sync::{broadcast, mpsc};
use tt::tungstenite::http::Request;
use tt::tungstenite::Message;
use tt::{MaybeTlsStream, WebSocketStream};

/// Signaling to the K3K-Controller
pub struct Signaling {
    /// Id of this Signaling connection in the conference
    participant_id: String,

    /// internal media ID (for the media pipeline)
    media_id: Option<u64>,

    /// Handle to the media pipeline
    media_handle: MediaPipelineHandle,

    /// channel receiver which will contain events sent from the media task
    media_receiver: mpsc::Receiver<MediaToSignalingMessage>,

    /// Websocket connection
    websocket: WebSocketStream<MaybeTlsStream<TcpStream>>,

    /// List of all remote participant states
    participants: Vec<proto::Participant>,

    /// Application shutdown signal
    shutdown: broadcast::Receiver<()>,
}

impl Signaling {
    /// Connect to the k3K controller with the given settings and parameters
    pub async fn connect(
        settings: &ControllerSettings,
        shutdown: broadcast::Receiver<()>,
        publish_handle: MediaPipelineHandle,
        ticket: String,
        display_name: String,
    ) -> Result<Self> {
        // Construct websocket uri
        let uri = if settings.insecure {
            format!("ws://{}/signaling", settings.domain)
        } else {
            format!("wss://{}/signaling", settings.domain)
        };

        // Build initial websocket HTTP request
        let request = Request::get(uri)
            .header(
                SEC_WEBSOCKET_PROTOCOL,
                format!("k3k-signaling-json-v1.0,ticket#{ticket}"),
            )
            .body(())?;

        // Connect using the request to the K3K-Controller
        let (mut websocket, _) = tt::connect_async(request).await?;

        // Send the join message
        send(
            &mut websocket,
            json!({
                "namespace": "control",
                "payload": {
                    "action": "join",
                    "display_name": display_name
                }}
            ),
        )
        .await?;

        // Wait for the response to the join and extract our participant id from the response!
        let (participant_id, participants) = if let proto::Payload::Control {
            payload: proto::ControlPayload::JoinSuccess { id, participants },
        } = recv_payload(&mut websocket).await?
        {
            (id, participants)
        } else {
            bail!("unexpected message after join");
        };

        // Prepare the publishing of media
        let publish_receiver = publish_handle.create_publish().await;

        Ok(Self {
            participant_id,
            media_handle: publish_handle,
            media_id: None,
            media_receiver: publish_receiver,
            participants,
            websocket,
            shutdown,
        })
    }

    /// Run the signaling task until terminated via the shutdown signal
    pub async fn run(&mut self) -> Result<()> {
        loop {
            select! {
                msg = recv_payload(&mut self.websocket) => {
                    let msg = msg?;

                    self.handle_websocket_msg(msg).await?;
                }
                msg = self.media_receiver.recv() => {
                    self.handle_media_task_msg(msg.unwrap()).await?
                }
                _ = self.shutdown.recv() => {
                    return Ok(())
                }
            }
        }
    }

    async fn handle_websocket_msg(&mut self, msg: proto::Payload) -> Result<()> {
        match msg {
            proto::Payload::Control { payload } => match payload {
                proto::ControlPayload::JoinSuccess { .. } => {}
                proto::ControlPayload::Update(participant) => {
                    if let Some(idx) = self
                        .participants
                        .iter()
                        .position(|p| p.id == participant.id)
                    {
                        let old = std::mem::replace(&mut self.participants[idx], participant);
                        let new = &self.participants[idx];

                        if old.publishes() && !new.publishes() {
                            self.media_handle
                                .remove_subscribe(
                                    self.media_id.context("missing media_id")?,
                                    old.id,
                                )
                                .await?;
                        } else if new.publishes() && !old.publishes() {
                            subscribe_to(&mut self.websocket, &new.id).await?;
                        }
                    }
                }
                proto::ControlPayload::Joined(participant) => {
                    if participant.publishes() {
                        subscribe_to(&mut self.websocket, &participant.id).await?;
                    }

                    self.participants.push(participant);
                }
                proto::ControlPayload::Left(participant) => {
                    if let Some(idx) = self
                        .participants
                        .iter()
                        .position(|p| p.id == participant.id)
                    {
                        self.participants.remove(idx);
                        self.media_handle
                            .remove_subscribe(
                                self.media_id.context("missing media_id")?,
                                participant.id,
                            )
                            .await?;
                    }
                }
            },
            proto::Payload::Media { payload } => match payload {
                proto::MediaPayload::SdpOffer(offer) => {
                    if let Some(id) = self.media_id {
                        self.media_handle
                            .create_subscribe(id, offer.source, offer.sdp)
                            .await?;
                    }
                }
                proto::MediaPayload::SdpAnswer(answer) => {
                    if let Some(id) = self.media_id {
                        self.media_handle.receive_answer(id, answer.sdp).await?;
                    }
                }
            },
        }
        Ok(())
    }

    /// Handle messages from the publishing task
    async fn handle_media_task_msg(&mut self, msg: MediaToSignalingMessage) -> Result<()> {
        match msg {
            MediaToSignalingMessage::PublishCreated { id, offer } => {
                self.media_id = Some(id);

                send(
                    &mut self.websocket,
                    json!({
                        "namespace": "media",
                        "payload": {
                            "action": "publish",
                            "target": self.participant_id,
                            "media_session_type": "video",
                            "sdp": offer
                        }
                    }),
                )
                .await?;

                // For every publishing participant send subscribe request
                for participant in &self.participants {
                    if participant.publishes() {
                        subscribe_to(&mut self.websocket, &participant.id).await?;
                    }
                }
            }
            MediaToSignalingMessage::Candidate {
                target,
                mline,
                candidate,
            } => {
                let target_id = match &target {
                    Target::Publish => &self.participant_id,
                    Target::Subscribe(participant_id) => participant_id,
                };

                send(
                    &mut self.websocket,
                    json!({
                        "namespace": "media",
                        "payload": {
                            "action": "sdp_candidate",
                            "candidate": {
                                "candidate": candidate,
                                "sdpMLineIndex": mline,
                            },
                            "target": target_id,
                            "media_session_type": "video",
                        }
                    }),
                )
                .await?;
            }
            MediaToSignalingMessage::EndOfCandidates(target) => {
                let target_id = match &target {
                    Target::Publish => &self.participant_id,
                    Target::Subscribe(participant_id) => participant_id,
                };

                send(
                    &mut self.websocket,
                    json!({
                        "namespace": "media",
                        "payload": {
                            "action": "sdp_end_of_candidates",
                            "target": target_id,
                            "media_session_type": "video",
                        }
                    }),
                )
                .await?;

                if let Target::Publish = target {
                    send(
                        &mut self.websocket,
                        json!({
                            "namespace": "media",
                            "payload": {
                                "action": "publish_complete",
                                "media_session_type": "video",
                                "media_session_state": {
                                    "audio": true,
                                    "video": true
                                }
                            }
                        }),
                    )
                    .await?;
                }
            }
            MediaToSignalingMessage::SubscriptionCreated {
                participant_id,
                answer,
            } => {
                send(
                    &mut self.websocket,
                    json!({
                        "namespace": "media",
                        "payload": {
                            "action": "sdp_answer",
                            "sdp": answer,
                            "target": participant_id,
                            "media_session_type": "video",
                        }
                    }),
                )
                .await?;
            }
        }

        Ok(())
    }

    /// Close the signaling connection
    pub async fn close(mut self) -> Result<()> {
        self.websocket.close(None).await?;
        Ok(())
    }
}

/// Write any `impl Display` to the websocket
async fn send(
    websocket: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    data: impl Display,
) -> Result<()> {
    // println!("Send: {data}");

    websocket
        .send(Message::Text(data.to_string()))
        .await
        .context("Failed to send data to websocket")?;
    Ok(())
}

/// Receive text data and parse it into the Payload type
async fn recv_payload(
    websocket: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
) -> Result<proto::Payload> {
    loop {
        let payload = recv(websocket).await?;

        // println!("Receive: {payload}");

        if let Ok(payload) = serde_json::from_str(&payload) {
            return Ok(payload);
        }
    }
}

// Receive any text data from the websocket and handle other events silently
async fn recv(websocket: &mut WebSocketStream<MaybeTlsStream<TcpStream>>) -> Result<String> {
    loop {
        match websocket
            .next()
            .await
            .transpose()
            .context("Failed to receive data from websocket")?
        {
            Some(Message::Ping(data)) => websocket.send(Message::Pong(data)).await?,
            Some(Message::Text(data)) => {
                return Ok(data);
            }
            Some(msg) => {
                eprintln!("ignored websocket message {msg:?}");
            }
            None => bail!("websocket connection closed"),
        }
    }
}

async fn subscribe_to(
    websocket: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    participant_id: &str,
) -> Result<()> {
    send(
        websocket,
        json!({
            "namespace": "media",
            "payload": {
                "action": "subscribe",
                "target": participant_id,
                "media_session_type": "video",
            }
        }),
    )
    .await
}

/// Incoming types from the controller to us
mod proto {
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    #[serde(tag = "namespace")]
    pub enum Payload {
        #[serde(rename = "control")]
        Control { payload: ControlPayload },
        #[serde(rename = "media")]
        Media { payload: MediaPayload },
    }

    #[derive(Debug, Deserialize)]
    #[serde(tag = "message")]
    pub enum MediaPayload {
        #[serde(rename = "sdp_offer")]
        SdpOffer(Sdp),
        #[serde(rename = "sdp_answer")]
        SdpAnswer(Sdp),
    }

    #[derive(Debug, Deserialize)]
    pub struct Sdp {
        pub sdp: String,
        pub source: String,
    }

    #[derive(Debug, Deserialize)]
    #[serde(tag = "message", rename_all = "snake_case")]
    pub enum ControlPayload {
        JoinSuccess {
            id: String,
            participants: Vec<Participant>,
        },
        Update(Participant),
        Joined(Participant),
        Left(AssociatedParticipant),
    }

    #[derive(Debug, Deserialize)]
    pub struct AssociatedParticipant {
        pub id: String,
    }

    #[derive(Debug, Deserialize)]
    pub struct Participant {
        pub id: String,

        pub control: ControlData,

        #[serde(default)]
        pub media: MediaData,
    }

    impl Participant {
        pub fn publishes(&self) -> bool {
            self.control.left_at.is_none() && self.media.video.is_some()
        }
    }

    #[derive(Debug, Deserialize)]
    pub struct ControlData {
        pub left_at: Option<String>,
    }

    #[derive(Debug, Default, Deserialize)]
    pub struct MediaData {
        pub video: Option<MediaSessionState>,
        pub screen: Option<MediaSessionState>,
    }

    #[derive(Debug, Deserialize)]
    pub struct MediaSessionState {
        pub video: bool,
        pub audio: bool,
    }
}
