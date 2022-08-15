use anyhow::{Context, Result};
use futures::future::join_all;
use glib::MainLoop;
use gst::glib;
use media::MediaPipelineHandle;
use reqwest::Client;
use settings::{
    AuthenticationSettings, ControllerSettings, Settings, SingleRoomStressSettings, Strategy,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::{sync::broadcast, time::sleep};

mod http;
mod media;
mod settings;
mod signaling;
mod status;

fn main() -> Result<()> {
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

    // Create a gstreamer pipeline used for the publishing on the glib runtime
    let pipeline =
        MediaPipelineHandle::create_pipeline(main_loop.context(), settings.clone()).await;

    match &settings.stress.strategy {
        Strategy::SingleRoom(stress_settings) => {
            run_single_room(settings.clone(), status, stress_settings.clone(), pipeline).await?;
        }
        Strategy::MultiRoom(_) => todo!(),
    }

    Ok(())
}

/// Get a ticket with the given settings and authentication method
async fn request_ticket(
    http_client: &Client,
    controller_settings: &ControllerSettings,
    authentication: &AuthenticationSettings,
) -> Result<String> {
    match authentication {
        AuthenticationSettings::AccessToken(settings::Basic { room_id, room_pw }) => {
            http::start_room_authorized(
                http_client,
                controller_settings,
                room_id,
                room_pw.as_deref(),
            )
            .await
        }
        AuthenticationSettings::CallIn(settings::CallIn {
            call_in_id,
            call_in_pw,
        }) => {
            http::start_room_call_in(http_client, controller_settings, call_in_id, call_in_pw).await
        }
    }
}

/// Run the single-room stress test
async fn run_single_room(
    settings: Arc<Settings>,
    status: Arc<status::GlobalStatus>,
    stress_settings: SingleRoomStressSettings,
    publish_handle: MediaPipelineHandle,
) -> Result<()> {
    let http_client = reqwest::Client::new();

    let (shutdown, _) = broadcast::channel(1);

    let mut join_handles = vec![];

    for task_id in 0..stress_settings.participants {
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
            stress_settings.clone(),
            publish_handle.clone(),
            task_id as usize,
        );

        let handle = tokio::spawn(async move {
            let x = future.await;

            if let Err(e) = x {
                eprintln!("{e:?}");
            }
        });

        join_handles.push(handle);
    }

    tokio::signal::ctrl_c().await?;

    shutdown.send(()).ok();

    join_all(join_handles).await;

    Ok(())
}

async fn participant_task(
    settings: Arc<Settings>,
    shutdown: broadcast::Receiver<()>,
    status: Arc<status::GlobalStatus>,
    http_client: reqwest::Client,
    stress_settings: SingleRoomStressSettings,
    publish_handle: MediaPipelineHandle,
    task_id: usize,
) -> Result<()> {
    let ticket = request_ticket(
        &http_client,
        &settings.controller,
        &stress_settings.authentication,
    )
    .await
    .context("Failed to get ticket")?;

    let mut signaling = signaling::Signaling::connect(
        settings.clone(),
        status.clone(),
        shutdown,
        task_id,
        publish_handle,
        ticket,
        format!("StressTest{}", task_id),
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
