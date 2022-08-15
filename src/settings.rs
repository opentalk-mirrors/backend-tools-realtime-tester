use config::{Config, ConfigError, Environment, File};
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct Settings {
    pub controller: ControllerSettings,
    pub stress: Stress,
}

impl Settings {
    pub fn load<P: AsRef<Path>>(file_name: P) -> Result<Self, ConfigError> {
        let mut cfg = Config::new();

        cfg.merge(File::from(file_name.as_ref()))?;

        let env = Environment::with_prefix("K3K_STRESS").separator("__");

        cfg.merge(env)?;

        cfg.try_into()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ControllerSettings {
    pub domain: String,
    #[serde(default)]
    pub insecure: bool,
    pub access_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Stress {
    #[serde(flatten)]
    pub strategy: Strategy,

    #[serde(flatten)]
    pub media: MediaSettings,
    #[serde(default)]
    pub join_delay_ms: u64,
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

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "strategy", rename_all = "snake_case")]
pub enum Strategy {
    SingleRoom(SingleRoomStressSettings),
    MultiRoom(MultiRoomStressSettings),
}

impl Strategy {
    pub fn unmuted_per_room(&self) -> u32 {
        match self {
            Strategy::SingleRoom(x) => x.unmuted,
            Strategy::MultiRoom(x) => x.unmuted_per_room,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Basic {
    pub room_id: String,
    pub room_pw: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CallIn {
    pub call_in_id: String,
    pub call_in_pw: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "authentication", rename_all = "snake_case")]
pub enum AuthenticationSettings {
    AccessToken(Basic),
    CallIn(CallIn),
}

#[derive(Debug, Clone, Deserialize)]
pub struct SingleRoomStressSettings {
    #[serde(flatten)]
    pub authentication: AuthenticationSettings,
    pub participants: u32,
    pub unmuted: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MultiRoomStressSettings {
    pub rooms: u32,
    pub participants_per_room: u32,
    pub unmuted_per_room: u32,
}
