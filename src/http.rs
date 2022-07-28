//! HTTP calls made by this library (except for websockets)

use crate::settings::ControllerSettings;
use crate::websocket::Ticket;
use anyhow::{bail, Result};
use reqwest::StatusCode;
use reqwest::{header::AUTHORIZATION, Client};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Error returned by the `start` function when the given digits were incorrect
#[derive(Debug, thiserror::Error)]
#[error("given credentials were invalid")]
pub struct InvalidCredentials;

#[derive(Serialize)]
struct StartRequest<'s> {
    sip_id: &'s str,
    password: &'s str,
}

#[derive(Deserialize)]
struct StartResponse {
    ticket: String,
}

/// Request a signaling ticket with the given DTMF digits `sip_id` and `password`
///
/// The ticket is then used to establish a websocket connection
pub async fn start(
    client: &Client,
    settings: &ControllerSettings,
    sip_id: &str,
    password: &str,
) -> Result<Ticket> {
    let uri = if settings.insecure {
        format!("http://{}/v1/rooms/sip/start", settings.domain)
    } else {
        format!("https://{}/v1/rooms/sip/start", settings.domain)
    };

    let response = client
        .post(uri)
        .header("content-type", "application/json")
        .body(serde_json::to_string(&StartRequest { sip_id, password })?)
        .send()
        .await?;

    if response.status() == StatusCode::UNAUTHORIZED {
        bail!(InvalidCredentials);
    }

    let body = response.bytes().await?;

    let response: StartResponse = serde_json::from_slice(&body)?;

    Ok(Ticket(response.ticket))
}

pub async fn create_room(
    client: &Client,
    settings: &ControllerSettings,
) -> Result<(Uuid, String, String)> {
    let uri = if settings.insecure {
        format!("http://{}/v1/rooms", settings.domain)
    } else {
        format!("https://{}/v1/rooms", settings.domain)
    };

    let response = client
        .post(&uri)
        .header("content-type", "application/json")
        .header(AUTHORIZATION, format!("Bearer {}", settings.access_token))
        .body(serde_json::to_string(&serde_json::json!({
            "password": "stress-test",
            "enable_sip": true,
        }))?)
        .send()
        .await?;

    if response.status() != StatusCode::OK {
        bail!("failed to create room");
    }

    let body = response.bytes().await?;
    let value: serde_json::Value = serde_json::from_slice(&body)?;

    let room: Uuid = value["id"].as_str().unwrap().parse()?;

    let response = client
        .get(format!("{uri}/{room}/sip"))
        .header(AUTHORIZATION, format!("Bearer {}", settings.access_token))
        .send()
        .await?;

    if response.status() != StatusCode::OK {
        bail!("failed to get room sip config");
    }

    let body = response.bytes().await?;
    let value: serde_json::Value = serde_json::from_slice(&body)?;

    let room = value["room"].as_str().unwrap().parse()?;
    let id = value["sip_id"].as_str().unwrap().to_owned();
    let password = value["password"].as_str().unwrap().to_owned();

    Ok((room, id, password))
}

pub async fn delete_room(client: &Client, settings: &ControllerSettings, uuid: Uuid) -> Result<()> {
    let uri = if settings.insecure {
        format!("http://{}/v1/rooms/{uuid}", settings.domain)
    } else {
        format!("https://{}/v1/rooms/{uuid}", settings.domain)
    };

    let response = client
        .delete(format!("{uri}/sip"))
        .header(AUTHORIZATION, format!("Bearer {}", settings.access_token))
        .send()
        .await?;

    if !response.status().is_success() {
        bail!("failed to delete rooms sip_config");
    }

    let response = client
        .delete(uri)
        .header(AUTHORIZATION, format!("Bearer {}", settings.access_token))
        .send()
        .await?;

    if !response.status().is_success() {
        bail!("failed to delete room");
    } else {
        Ok(())
    }
}
