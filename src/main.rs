use anyhow::{Context as _, Result};
use futures::future::join_all;
use http::HttpClient;
use opentelemetry::Context;
use settings::Settings;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::{sleep, Instant};

mod http;
mod media;
mod metrics;
mod settings;
mod signaling;
mod status;

#[tokio::main]
async fn main() -> Result<()> {
    pretty_env_logger::init();

    println!("Parsing audio/video track...");
    media::MediaData::get();
    println!("Finished parsing!");

    let status = status::init()?;

    let metrics = metrics::start_http_server();

    // Load settings
    let settings = Settings::load("config.toml").context("Failed to load settings")?;
    let settings = Arc::new(settings);

    println!("{settings:?}");

    let http_client = Arc::new(
        HttpClient::discover(&settings)
            .await
            .context("Failed to create authenticated HTTP client")?,
    );

    println!("Created HTTP client");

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
                .unwrap()
                .push(status::ParticipantStatus::default());

            if let ms @ 1.. = settings.stress.join_delay_ms {
                sleep(Duration::from_millis(ms)).await;
            }

            let number = (i * settings.stress.participants_per_room) + j;
            let future = participant_task(
                settings.clone(),
                shutdown.subscribe(),
                status.clone(),
                metrics.clone(),
                http_client.clone(),
                number,
                room.clone(),
            );

            let status = status.clone();
            let task = tokio::spawn(async move {
                if let Err(e) = future.await {
                    status.participants.lock().unwrap()[number].error = true;
                    eprintln!("participant task failed {e:?}");
                }
            });

            running_tasks.push(task);
        }
    }

    tokio::signal::ctrl_c().await?;

    shutdown.send(()).ok();

    join_all(running_tasks).await;

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn participant_task(
    settings: Arc<Settings>,
    shutdown: broadcast::Receiver<()>,
    status: Arc<status::GlobalStatus>,
    metrics: Arc<metrics::Metrics>,
    http_client: Arc<http::HttpClient>,
    task_id: usize,
    room: String,
) -> Result<()> {
    let start = Instant::now();

    let ticket = http_client
        .start(&room)
        .await
        .context("Failed to retrieve ticket to room")?;

    metrics.ticket_fetch_duration_secs.record(
        &Context::current(),
        start.elapsed().as_secs_f64(),
        &[],
    );

    let start = Instant::now();

    let mut signaling = signaling::Signaling::connect(
        settings.clone(),
        status.clone(),
        metrics.clone(),
        shutdown,
        task_id,
        ticket,
        format!("{}-{}", settings.stress.name_prefix, task_id),
    )
    .await
    .context("failed to connect to signaling")?;

    metrics.websocket_establish_secs.record(
        &Context::current(),
        start.elapsed().as_secs_f64(),
        &[],
    );

    metrics.websockets_count.add(&Context::current(), 1, &[]);

    signaling.run().await?;

    sleep(Duration::from_millis(
        task_id as u64 * settings.stress.join_delay_ms,
    ))
    .await;

    signaling.close().await?;

    metrics.websockets_count.add(&Context::current(), -1, &[]);

    status.update_publish(task_id, |status| {
        *status = Default::default();
    });

    Ok(())
}
