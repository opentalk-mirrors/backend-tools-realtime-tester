use std::{sync::Arc, time::Duration};

use anyhow::{Context as _, Result};
use futures::future::join_all;
use http::HttpClient;
use settings::Settings;
use status::ParticipantStatus;
use tokio::{
    sync::broadcast,
    time::{sleep, timeout},
};

mod http;
mod media;
mod settings;
mod signaling;
mod status;

#[tokio::main]
async fn main() -> Result<()> {
    pretty_env_logger::init();

    // Load settings
    let settings = Settings::load("config.toml").context("Failed to load settings")?;
    let settings = Arc::new(settings);

    let status = status::init(settings.stress.without_media)?;

    if !settings.stress.without_media {
        println!("Parsing audio and video track...");
        media::MediaData::get();
        println!("Finished parsing!");
    }

    let http_client = Arc::new(
        HttpClient::discover(&settings)
            .await
            .context("Failed to create authenticated HTTP client")?,
    );

    println!("Created HTTP client, fetching rooms...");

    // Get existing rooms we could use
    let mut rooms = if settings.stress.reuse_existing_rooms {
        let mut rooms = http_client.get_rooms(settings.stress.rooms).await?;
        rooms.truncate(settings.stress.rooms);
        println!("Reusing rooms {:#?}", rooms);
        rooms
    } else {
        vec![]
    };

    // Create more rooms if needed
    while rooms.len() < settings.stress.rooms {
        let new_room = http_client.create_room().await?;
        println!("Created a new room {new_room}");
        rooms.push(new_room);
    }

    // Spawn tasks
    let (shutdown, _) = broadcast::channel(1);

    let mut running_tasks = vec![];
    for (i, room) in rooms.iter().enumerate() {
        for j in 0..settings.stress.participants_per_room {
            status
                .participants
                .lock()
                .push(status::ParticipantStatus::default());

            if let ms @ 1.. = settings.stress.join_delay_ms {
                sleep(Duration::from_millis(ms)).await;
            }

            let index = (i * settings.stress.participants_per_room) + j;
            let future = participant_task(
                settings.clone(),
                shutdown.subscribe(),
                status.clone(),
                http_client.clone(),
                index,
                room.clone(),
            );

            let status = status.clone();
            let task = tokio::spawn(async move {
                if let Err(e) = future.await {
                    status.participant(index).error = Some(format!("{e:?}"));
                }
            });

            running_tasks.push(task);
        }
    }

    tokio::signal::ctrl_c().await?;

    shutdown.send(()).ok();

    // Wait up to 5 seconds for all tasks to exit properly
    let _ = timeout(Duration::from_secs(5), join_all(running_tasks)).await;

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn participant_task(
    settings: Arc<Settings>,
    shutdown: broadcast::Receiver<()>,
    status: Arc<status::GlobalStatus>,
    http_client: Arc<http::HttpClient>,
    index: usize,
    room: String,
) -> Result<()> {
    for i in 0.. {
        if !shutdown.is_empty() {
            return Ok(());
        }

        if i > 0 {
            // This is the case of a reconnect, wait a bit and then try again
            sleep(Duration::from_secs(1) * i).await;
        }

        if let Err(e) =
            join_room_and_run_signaling(&settings, &shutdown, &status, &http_client, index, &room)
                .await
        {
            log::debug!("participant task {index} failed with: {e:#?}");
            *status.participant(index) = ParticipantStatus::default();
        }
    }

    Ok(())
}

async fn join_room_and_run_signaling(
    settings: &Arc<Settings>,
    shutdown: &broadcast::Receiver<()>,
    status: &Arc<status::GlobalStatus>,
    http_client: &Arc<HttpClient>,
    index: usize,
    room: &str,
) -> Result<(), anyhow::Error> {
    let ticket = http_client
        .start(room)
        .await
        .context("Failed to retrieve ticket to room")?;

    let mut signaling = signaling::Signaling::connect(
        settings.clone(),
        status.clone(),
        shutdown.resubscribe(),
        index,
        ticket,
        format!("{}-{}", settings.stress.name_prefix, index),
    )
    .await
    .context("failed to connect to signaling")?;

    signaling.run().await?;
    signaling.close().await?;

    Ok(())
}
