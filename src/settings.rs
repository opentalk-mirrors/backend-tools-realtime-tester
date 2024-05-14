use config::{Config, ConfigError, Environment, File, FileFormat};
use openidconnect::{ClientId, ClientSecret, IssuerUrl, ResourceOwnerUsername};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct Settings {
    pub auth: AuthSettings,
    pub controller: ControllerSettings,
    pub stress: Stress,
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

#[derive(Debug, Clone, Deserialize)]
pub struct Stress {
    #[serde(flatten)]
    pub media: MediaSettings,
    #[serde(default)]
    pub join_delay_ms: u64,

    #[serde(default = "default_name_prefix")]
    pub name_prefix: String,

    pub rooms: usize,
    pub reuse_existing_rooms: bool,
    pub participants_per_room: usize,
    pub unmuted_per_room: usize,

    #[serde(default)]
    pub without_media: bool,
    #[serde(default)]
    pub chat_message_delta_secs: Option<u32>,
    #[serde(default)]
    pub chat_message_jitter: f32,
}

fn default_name_prefix() -> String {
    "Stress Test Participant".into()
}

#[derive(Debug, Clone, Deserialize)]
pub struct MediaSettings {
    pub video_width: u32,
    pub video_height: u32,
    #[serde(default = "default_video_pattern")]
    pub video_pattern: String,
}

fn default_video_pattern() -> String {
    "ball".into()
}
