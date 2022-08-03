use crate::publish::{MediaToSignalingMessage, PublishingPipelineHandle};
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
use uuid::Uuid;

/// Signaling to the K3K-Controller
pub struct Signaling {
    /// Id of this Signaling connection in the conference
    participant_id: Uuid,

    /// internal publish ID (for the publishing pipeline)
    publish_id: Option<u64>,

    /// Handle to the publishing pipeline
    publish_handle: PublishingPipelineHandle,

    /// channel receiver which will contain events sent from the gstreamer task
    publish_receiver: mpsc::Receiver<MediaToSignalingMessage>,

    /// Websocket connection
    websocket: WebSocketStream<MaybeTlsStream<TcpStream>>,

    /// Application shutdown signal
    shutdown: broadcast::Receiver<()>,
}

impl Signaling {
    /// Connect to the k3K controller with the given settings and parameters
    pub async fn connect(
        settings: &ControllerSettings,
        shutdown: broadcast::Receiver<()>,
        publish_handle: PublishingPipelineHandle,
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
        let participant_id = if let proto::Payload::Control {
            payload: proto::ControlPayload::JoinSuccess { id },
        } = recv_payload(&mut websocket).await?
        {
            id
        } else {
            bail!("unexpected message after join");
        };

        let publish_receiver = publish_handle.create_publish().await;

        Ok(Self {
            participant_id,
            publish_handle,
            publish_id: None,
            publish_receiver,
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
                msg = self.publish_receiver.recv() => {
                    self.handle_publish_msg(msg.unwrap()).await?
                }
                _ = self.shutdown.recv() => {
                    return Ok(())
                }
            }
        }
    }

    async fn handle_websocket_msg(&mut self, msg: proto::Payload) -> Result<()> {
        match msg {
            proto::Payload::Control { payload: _ } => {}
            proto::Payload::Media { payload } => match payload {
                proto::MediaPayload::SdpOffer(_offer) => todo!(),
                proto::MediaPayload::SdpAnswer(answer) => {
                    if let Some(id) = self.publish_id {
                        self.publish_handle.receive_answer(id, answer.sdp).await?;
                    }
                }
            },
        }
        Ok(())
    }

    /// Handle messages from the publishing task
    async fn handle_publish_msg(&mut self, msg: MediaToSignalingMessage) -> Result<()> {
        match msg {
            MediaToSignalingMessage::Created { id, offer } => {
                self.publish_id = Some(id);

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
            }
            MediaToSignalingMessage::Candidate { mline, candidate } => {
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
                            "target": self.participant_id,
                            "media_session_type": "video",
                        }
                    }),
                )
                .await?;
            }
            MediaToSignalingMessage::EndOfCandidates => {
                send(
                    &mut self.websocket,
                    json!({
                        "namespace": "media",
                        "payload": {
                            "action": "sdp_end_of_candidates",
                            "target": self.participant_id,
                            "media_session_type": "video",
                        }
                    }),
                )
                .await?;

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

/// Incoming types from the controller to us
mod proto {
    use serde::Deserialize;
    use uuid::Uuid;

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
        pub source: Uuid,
    }

    #[derive(Debug, Deserialize)]
    #[serde(tag = "message", rename_all = "snake_case")]
    pub enum ControlPayload {
        JoinSuccess { id: Uuid },
        Update(Participant),
        Joined(Participant),
        Left(AssociatedParticipant),
    }

    #[derive(Debug, Deserialize)]
    pub struct AssociatedParticipant {
        pub id: Uuid,
    }

    #[derive(Debug, Deserialize)]
    pub struct Participant {
        pub id: Uuid,

        pub control: ControlData,

        #[serde(default)]
        pub media: MediaData,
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
