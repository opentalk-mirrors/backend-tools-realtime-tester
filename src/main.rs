use anyhow::{Context, Result};
use futures::future::join_all;
use glib::MainLoop;
use gst::glib;
use http::HttpClient;
use media::MediaPipelineHandle;
use settings::Settings;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::sleep;

mod http;
mod media;
mod settings;
mod signaling;
mod status;

fn main() -> Result<()> {
    pretty_env_logger::init();
    let status = status::init()?;

    // Initialize GStreamer
    gst::init()?;

    // Create glib mainloop
    let main_loop = glib::MainLoop::new(None, false);

    // Spin up thread and create tokio runtime for signaling
    std::thread::spawn({
        let main_loop = main_loop.clone();
        move || {
            let result = tokio::runtime::Runtime::new()
                .unwrap()
                .block_on(async_main(main_loop.clone(), status.clone()));

            if let Err(e) = result {
                eprintln!("{e:?}");
            }

            main_loop.quit();
        }
    });

    // Wait until main_loop.quit() is called
    main_loop.run();

    Ok(())
}

/// "actual" main function without the glib/gstreamer boilerplace.
/// Run on the tokio runtime
async fn async_main(main_loop: MainLoop, status: Arc<status::GlobalStatus>) -> Result<()> {
    // Load settings
    let settings = Settings::load("config.toml").context("Failed to load settings")?;
    let settings = Arc::new(settings);

    println!("{settings:?}");

    let http_client = Arc::new(
        HttpClient::discover(&settings)
            .await
            .context("Failed to create authenticated HTTP client")?,
    );

    // Create a gstreamer pipeline used for the publishing on the glib runtime
    let media_handle =
        MediaPipelineHandle::create_pipeline(main_loop.context(), settings.clone()).await;

    // Get existing rooms we could use
    let mut rooms = if settings.stress.reuse_existing_rooms {
        let mut rooms = http_client.get_rooms().await?;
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

            let future = participant_task(
                settings.clone(),
                shutdown.subscribe(),
                status.clone(),
                http_client.clone(),
                media_handle.clone(),
                (i * settings.stress.participants_per_room) + j,
                room.clone(),
            );

            let task = tokio::spawn(async move {
                if let Err(e) = future.await {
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

async fn participant_task(
    settings: Arc<Settings>,
    shutdown: broadcast::Receiver<()>,
    status: Arc<status::GlobalStatus>,
    http_client: Arc<http::HttpClient>,
    publish_handle: MediaPipelineHandle,
    task_id: usize,
    room: String,
) -> Result<()> {
    let ticket = http_client
        .start(&room)
        .await
        .context("Failed to retrieve ticket to room")?;

    let mut signaling = signaling::Signaling::connect(
        settings.clone(),
        status.clone(),
        shutdown,
        task_id,
        publish_handle,
        ticket,
        format!("{}-{}", settings.stress.name_prefix, task_id),
    )
    .await
    .context("failed to connect to signaling")?;

    signaling.run().await?;

    sleep(Duration::from_millis(
        task_id as u64 * settings.stress.join_delay_ms,
    ))
    .await;

    signaling.close().await?;

    status.update_publish(task_id, |status| {
        *status = Default::default();
    });

    Ok(())
}
