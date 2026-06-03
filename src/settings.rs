// SPDX-FileCopyrightText: OpenTalk GmbH <mail@opentalk.eu>
//
// SPDX-License-Identifier: EUPL-1.2

use std::net::SocketAddr;

use config::{Config, ConfigError, Environment, File, FileFormat};
use openidconnect::{ClientId, ClientSecret, IssuerUrl, ResourceOwnerUsername};
use opentalk_client::ControllerConfig;
use serde::Deserialize;
use webrtc::ice_transport::ice_server::RTCIceServer;

#[derive(Debug, Clone, Deserialize)]
pub struct Settings {
    pub auth: AuthSettings,
    pub controller: ControllerSettings,
    pub stress: Stress,
    #[serde(default)]
    pub metrics: Metrics,
}

impl Settings {
    pub fn load(file_name: &str) -> Result<Self, ConfigError> {
        Config::builder()
            .add_source(File::new(file_name, FileFormat::Toml))
            .add_source(
                Environment::with_prefix("K3K_STRESS")
                    .prefix_separator("_")
                    .separator("__"),
            )
            .build()?
            .try_deserialize()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthSettings {
    pub issuer: IssuerUrl,
    pub client_id: ClientId,
    pub client_secret: ClientSecret,

    pub username: ResourceOwnerUsername,
    pub password: String, //ResourceOwnerPassword, Deserialize not implemented for that password
}

#[derive(Debug, Clone, Deserialize)]
pub struct ControllerSettings {
    pub domain: String,
    #[serde(default)]
    pub insecure: bool,
}

impl From<ControllerSettings> for ControllerConfig {
    fn from(settings: ControllerSettings) -> Self {
        ControllerConfig {
            domain: settings.domain,
            insecure: settings.insecure,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Stress {
    #[serde(default)]
    pub join_delay_ms: u64,

    #[serde(default = "default_name_prefix")]
    pub name_prefix: String,

    pub rooms: usize,
    pub reuse_existing_rooms: bool,
    pub participants_per_room: usize,

    #[serde(default)]
    pub without_media: bool,
    #[serde(default)]
    pub chat_message_delta_secs: Option<u32>,
    #[serde(default)]
    pub chat_message_jitter: f32,
    #[serde(default)]
    pub ice_server: Vec<RTCIceServer>,

    #[serde(default = "default_endpoint_timeout")]
    pub endpoint_timeout_secs: u64,

    #[serde(default)]
    pub with_recorder: bool,
}

fn default_endpoint_timeout() -> u64 {
    90
}

fn default_name_prefix() -> String {
    "Stress Test Participant".into()
}

#[derive(Debug, Clone, Deserialize)]
pub struct Metrics {
    #[serde(default = "default_address")]
    pub address: SocketAddr,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            address: default_address(),
        }
    }
}

fn default_address() -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], 9100))
}
