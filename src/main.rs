use std::{sync::Arc, time::Duration};

use anyhow::{Context as _, Result};
use futures::future::join_all;
use http::HttpClient;
use room::Room;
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

mod http;
mod media;
mod recorder;
mod room;
mod settings;
mod signaling;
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

    let http_client = Arc::new(
        HttpClient::discover(&settings)
            .await
            .context("Failed to create authenticated HTTP client")?,
    );

    log::trace!("Created HTTP client, fetching rooms...");

    // Get existing rooms we could use
    let mut rooms: Vec<Arc<Mutex<Room>>> = Vec::new();
    if settings.stress.reuse_existing_rooms {
        let mut room_names = http_client.get_rooms(settings.stress.rooms).await?;
        room_names.truncate(settings.stress.rooms);
        rooms = room_names
            .into_iter()
            .map(|s| {
                Arc::new(Mutex::new(Room {
                    name: s,
                    ..Default::default()
                }))
            })
            .collect();
        log::info!("Reusing rooms:");
        for room in &rooms {
            log::info!("{}", room.lock().await.name);
        }
    }

    // Create more rooms if needed
    while rooms.len() < settings.stress.rooms {
        let new_room = http_client.create_room().await?;
        log::info!("Created a new room {}", new_room.lock().await.name);
        rooms.push(new_room);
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
                http_client.clone(),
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
    http_client: Arc<http::HttpClient>,
    index: u64,
    room: Arc<Mutex<Room>>,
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
            &shutdown,
            &status,
            &http_client,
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
    shutdown: &broadcast::Receiver<()>,
    status: &Arc<status::GlobalStatus>,
    http_client: &Arc<HttpClient>,
    index: u64,
    room: Arc<Mutex<Room>>,
) -> Result<()> {
    let ticket = http_client
        .start(room.clone())
        .await
        .context("Failed to retrieve ticket to room")?;

    let mut signaling = signaling::Signaling::connect(
        settings.clone(),
        status.clone(),
        shutdown.resubscribe(),
        index,
        ticket,
        format!("{}-{}", settings.stress.name_prefix, index),
        room,
    )
    .await
    .context("failed to connect to signaling")?;

    status.inner.lock().participants.insert(
        index,
        status::ParticipantStatus {
            connection: WebRtcStatus::default(),
            joined_state: JoinedState::Connected,
        },
    );

    signaling.run(index).await?;
    signaling.close().await?;

    Ok(())
}
