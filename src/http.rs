//! HTTP calls made by this library (except for websockets)

use crate::settings::ControllerSettings;
use anyhow::{bail, Result};
use reqwest::StatusCode;
use reqwest::{header::AUTHORIZATION, Client};
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct StartResponse {
    ticket: String,
}

/// Request a signaling ticket with the given DTMF digits `sip_id` and `password`
///
/// The ticket is then used to establish a websocket connection
pub async fn start_room_call_in(
    client: &Client,
    settings: &ControllerSettings,
    call_in_id: &str,
    call_in_pw: &str,
) -> Result<String> {
    let uri = if settings.insecure {
        format!("http://{}/v1/rooms/sip/start", settings.domain)
    } else {
        format!("https://{}/v1/rooms/sip/start", settings.domain)
    };

    let response = client
        .post(uri)
        .json(&json!({
            "sip_id": call_in_id,
            "password": call_in_pw
        }))
        .send()
        .await?;

    if response.status() == StatusCode::UNAUTHORIZED {
        bail!("InvalidCredentials");
    }

    if !response.status().is_success() {
        bail!(
            "Non-Success response from sip start endpoint: {:?}",
            response
        )
    }

    let body = response.bytes().await?;

    let response: StartResponse = serde_json::from_slice(&body)?;

    Ok(response.ticket)
}

/// Get a ticket for the given room-id and password
///
/// Requires a valid access_token to be set
pub async fn start_room_authorized(
    client: &Client,
    settings: &ControllerSettings,
    room_id: &str,
    password: Option<&str>,
) -> Result<String> {
    let access_token = match &settings.access_token {
        Some(token) => token,
        None => bail!("No access token configured"),
    };

    let uri = if settings.insecure {
        format!("http://{}/v1/rooms/{}/start", settings.domain, room_id,)
    } else {
        format!("https://{}/v1/rooms/{}/start", settings.domain, room_id,)
    };

    let response = client
        .post(uri)
        .header(AUTHORIZATION, format!("Bearer {}", access_token))
        .json(&json!({
            "password": password,
            "breakout": null,
            "resumption_token": null
        }))
        .send()
        .await?;

    if !response.status().is_success() {
        bail!(
            "Non-Success response from room start endpoint: {:?}",
            response
        )
    }

    let body = response.bytes().await?;

    let response: StartResponse = serde_json::from_slice(&body)?;

    Ok(response.ticket)
}
