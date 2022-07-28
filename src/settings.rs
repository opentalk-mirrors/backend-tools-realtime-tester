use config::{Config, ConfigError, Environment, File};
use serde::Deserialize;
use std::path::Path;
use uuid::Uuid;

#[derive(Deserialize)]
pub struct Settings {
    pub controller: ControllerSettings,
    pub stress: Vec<StressSettings>,
}

impl Settings {
    pub fn load<P: AsRef<Path>>(file_name: P) -> Result<Self, ConfigError> {
        let mut cfg = Config::new();

        cfg.merge(File::from(file_name.as_ref()))?;

        let env = Environment::with_prefix("K3K_OBLSK").separator("__");

        cfg.merge(env)?;

        cfg.try_into()
    }
}

#[derive(Deserialize)]
pub struct ControllerSettings {
    pub domain: String,
    #[serde(default)]
    pub insecure: bool,

    pub access_token: String,
}

#[derive(Deserialize, Clone)]
pub struct StressSettings {
    pub rooms: Option<u32>,
    pub room: Option<Uuid>,
    pub participants_per_room: u32,
    #[serde(default)]
    pub send_chat_messages: bool,
    #[serde(default)]
    pub use_webrtc: bool,
}
