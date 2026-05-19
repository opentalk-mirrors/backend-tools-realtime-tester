// SPDX-FileCopyrightText: OpenTalk GmbH <mail@opentalk.eu>
//
// SPDX-License-Identifier: EUPL-1.2

use std::{collections::BTreeSet, str::FromStr, sync::Arc, time::Duration};

use anyhow::{Context as _, Result};
use futures::future::join_all;
use livekit::LiveKitClient;
use livekit_protocol::ParticipantTracks;
use openidconnect::ResourceOwnerPassword;
use opentalk_client::{
    AuthConfig, ControllerConfig, OpenTalkClient,
    client::JoinResult,
    config::{ClientConfig, DirectAccessCredentialsAuthConfig},
    types::{
        api::v1::rooms::RoomResource, common::users::DisplayName, signaling::recording::StreamKind,
    },
};
use realtime_test_room::RealtimeTestRoom;
use recorder::Recorder;
use settings::Settings;
use status::{JoinedState, WebRtcStatus};
use tokio::{
    sync::{Mutex, broadcast},
    time::{sleep, timeout},
};
use webrtc::{
    ice_transport::ice_connection_state::RTCIceConnectionState,
    peer_connection::peer_connection_state::RTCPeerConnectionState,
};

mod livekit;
mod media;
mod realtime_test_room;
mod recorder;
mod room;
mod settings;
mod status;
mod summary;

#[tokio::main]
async fn main() -> Result<()> {
    pretty_env_logger::init();

    // Load settings
    let settings = Settings::load("config.toml").context("Failed to load settings")?;
    let settings = Arc::new(settings);

    let status = status::init(settings.stress.without_media, settings.metrics.address);

    if !settings.stress.without_media {
        log::trace!("Parsing audio and video track...");
        media::MediaData::get();
        log::trace!("Finished parsing!");
    }

    log::debug!("Settings: {settings:?}");

    let client = Arc::new(
        opentalk_client::OpenTalkClient::create(ClientConfig {
            auth: AuthConfig::DirectAccess(DirectAccessCredentialsAuthConfig {
                issuer: settings.auth.issuer.clone(),
                client_id: settings.auth.client_id.clone(),
                client_secret: settings.auth.client_secret.clone(),
                username: settings.auth.username.clone(),
                password: ResourceOwnerPassword::new(settings.auth.password.clone()),
            }),
            controller: ControllerConfig {
                domain: settings.controller.domain.clone(),
                insecure: settings.controller.insecure,
            },
        })
        .await?,
    );

    log::trace!("Created HTTP client, fetching rooms...");

    // Get existing rooms we could use
    let mut rooms: Vec<Arc<Mutex<RoomResource>>> = Vec::new();
    if settings.stress.reuse_existing_rooms {
        let mut room_names = client.get_rooms(settings.stress.rooms).await?;
        room_names.truncate(settings.stress.rooms);
        rooms = room_names
            .into_iter()
            .map(|room| Arc::new(Mutex::new(room)))
            .collect();

        log::info!("Reusing rooms:");
        for room in &rooms {
            log::info!("{}", room.lock().await.id);
        }
    }

    // Create more rooms if needed
    while rooms.len() < settings.stress.rooms {
        let new_room = client.create_room(None, false, false, false).await?;
        log::info!("Created a new room {}", new_room.id);
        rooms.push(Arc::new(Mutex::new(new_room)));
    }

    status.inner.lock().rooms = rooms.len() as u64;

    // Spawn tasks
    let (shutdown, _) = broadcast::channel(1);

    let mut running_tasks = vec![];
    for (i, room) in rooms.into_iter().enumerate() {
        for j in 0..settings.stress.participants_per_room {
            // Bind join_delay_ms > 1 to ms
            if let ms @ 1.. = settings.stress.join_delay_ms {
                sleep(Duration::from_millis(ms)).await;
            }

            let index = ((i * settings.stress.participants_per_room) + j) as u64;

            status.inner.lock().participants.insert(
                index,
                status::ParticipantStatus {
                    connection: WebRtcStatus::default(),
                    joined_state: JoinedState::Pending,
                },
            );

            let task = tokio::spawn(participant_task(
                settings.clone(),
                shutdown.subscribe(),
                status.clone(),
                client.clone(),
                index,
                room.clone(),
            ));

            running_tasks.push(task);
        }
    }

    tokio::signal::ctrl_c().await?;
    log::info!("Received Control-C disconnecting media pipeline...");
    shutdown.send(()).ok();

    // Wait up to 5 seconds for all tasks to exit properly
    let _ = timeout(Duration::from_secs(5), join_all(running_tasks)).await;
    log::info!(
        "All media connections are stopped. Waiting {}s with shutdown of metrics endpoint to collect metrics...",
        settings.stress.endpoint_timeout_secs
    );

    tokio::select! {
        () = tokio::time::sleep(Duration::from_secs(settings.stress.endpoint_timeout_secs)) => {}
        result = tokio::signal::ctrl_c() => result?
    }

    Ok(())
}

async fn participant_task(
    settings: Arc<Settings>,
    shutdown: broadcast::Receiver<()>,
    status: Arc<status::GlobalStatus>,
    client: Arc<OpenTalkClient>,
    index: u64,
    room: Arc<Mutex<RoomResource>>,
) {
    for i in 0.. {
        if !shutdown.is_empty() {
            return;
        }

        if i > 0 {
            // This is the case of a reconnect, wait a bit and then try again
            sleep(Duration::from_secs(1) * i).await;
        }

        if let Err(e) = join_room_and_run_signaling(
            &settings,
            client.clone(),
            &shutdown,
            &status,
            index,
            room.clone(),
        )
        .await
        {
            log::debug!("participant task {index} failed with: {e:#?}");

            let mut inner_state = status.inner.lock();
            inner_state.participants.insert(
                index,
                status::ParticipantStatus {
                    connection: status::WebRtcStatus {
                        ice_connection: Some(RTCIceConnectionState::Failed),
                        peer_connection: Some(RTCPeerConnectionState::Failed),
                    },
                    joined_state: JoinedState::Failed,
                },
            );

            inner_state
                .errors
                .entry(format!("{e:?}"))
                .and_modify(|count| *count += 1)
                .or_insert(1);
        }
    }
}

async fn join_room_and_run_signaling(
    settings: &Arc<Settings>,
    client: Arc<OpenTalkClient>,
    shutdown: &broadcast::Receiver<()>,
    status: &Arc<status::GlobalStatus>,
    index: u64,
    room: Arc<Mutex<RoomResource>>,
) -> Result<()> {
    let display_name =
        DisplayName::from_str(&format!("{}-{}", settings.stress.name_prefix, index))?;

    let room = client
        .connect_as_user(display_name, room.lock().await.id, None, false)
        .await?;

    let mut room = match room {
        JoinResult::InRoom(room) => {
            log::trace!("In Room.");
            room
        }
        JoinResult::InWaitingRoom(room) => {
            log::trace!("In waiting room..");
            room
        }
    };

    let mut recording = BTreeSet::new();
    {
        let recording_api = room.recording_api().unwrap();
        recording.insert(
            recording_api
                .streams()
                .iter()
                .find_map(|(id, target)| {
                    if target.kind == StreamKind::Recording {
                        Some(*id)
                    } else {
                        None
                    }
                })
                .unwrap(),
        );
    }

    let mut realtime_test_room = RealtimeTestRoom::new(&mut room, settings.clone(), status)?;

    if settings.stress.with_recorder {
        realtime_test_room.recorder = Some(Recorder::new(recording));
    }

    let mut livekit: LiveKitClient;
    let mut livekit_api = None;

    if !settings.stress.without_media {
        let (livekit_client, response) =
            LiveKitClient::connect(realtime_test_room.room.livekit_api().unwrap().credentials())
                .await
                .context("livekit failed to connect")?;
        livekit = livekit_client;

        let api = livekit.livekit_api();

        let offer = realtime_test_room
            .media_handle
            .create_publish(index)
            .await?;

        api.send_session_description_offer("offer".to_string(), offer)
            .await;

        api.send_add_track_request("video".to_string(), 1, 1, 1920, 1080)
            .await;

        api.send_add_track_request("audio".to_string(), 2, 0, 0, 0)
            .await;

        let participant = response.participant.as_ref().unwrap();
        let mut room_data = realtime_test_room.room_data.lock().await;
        room_data.participant_tracks.push(ParticipantTracks {
            participant_sid: participant.sid.clone(),
            track_sids: participant.tracks.iter().map(|t| t.sid.clone()).collect(),
        });

        livekit_api = Some(api);
    }

    status.inner.lock().participants.insert(
        index,
        status::ParticipantStatus {
            connection: WebRtcStatus::default(),
            joined_state: JoinedState::Connected,
        },
    );

    realtime_test_room
        .run(shutdown.resubscribe(), livekit_api, index)
        .await?;

    room.close().await?;

    Ok(())
}
