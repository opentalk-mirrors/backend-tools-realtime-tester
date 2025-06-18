use anyhow::{Context, Result};
use futures::SinkExt;
use serde_json::json;
use tokio::net::TcpStream;
use tt::{MaybeTlsStream, WebSocketStream, tungstenite::Message};
use types_common::streaming::StreamingTargetId;

pub(crate) enum Action {
    Start,
    Stop,
}

impl std::fmt::Display for Action {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Action::Start => "start_stream",
            Action::Stop => "stop_stream",
        })
    }
}

#[derive(Debug, Default)]
pub(crate) struct Recorder {
    pub(crate) streaming_id: Option<StreamingTargetId>,
    pub(crate) started: bool,
}

impl Recorder {
    pub(crate) async fn start_recording(
        &mut self,
        websocket: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> Result<()> {
        self.recorder_action(Action::Start, websocket).await?;
        self.started = true;
        Ok(())
    }

    pub(crate) async fn stop_recording(
        &mut self,
        websocket: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> Result<()> {
        self.recorder_action(Action::Stop, websocket).await?;
        self.started = false;
        Ok(())
    }

    async fn recorder_action(
        &self,
        action: Action,
        websocket: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> Result<()> {
        let json = json!({
            "namespace": "recording",
            "payload": {
                "target_ids": [ self.streaming_id.clone() ],
                "action": action.to_string()
            },
        });
        websocket
            .send(Message::Text(json.to_string()))
            .await
            .context("Failed to send data to websocket")
    }
}
