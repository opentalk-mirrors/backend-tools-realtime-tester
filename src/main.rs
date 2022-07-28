use crate::http::{create_room, delete_room};
use anyhow::{bail, Result};
use futures::future::{join_all, pending};
use gst::glib;
use rand::Rng;
use reqwest::Client;
use settings::StressSettings;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use terminal::{Action, Clear, Retrieved, Value};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::TryRecvError;
use tokio::time::sleep;
use uuid::Uuid;

mod http;
mod media;
mod settings;
mod signaling;
// mod sip;
mod websocket;

#[derive(clap::Parser)]
pub struct Args {}

fn check_plugins() -> Result<()> {
    let registry = gst::Registry::get();

    let required = [
        "webrtc",
        "udp",
        "rtp",
        "alaw",
        "mulaw",
        "app",
        "audiomixer",
        "dtmf",
        "audioconvert",
        "audioresample",
        "opus",
        "libav",
    ];

    let missing = required
        .iter()
        .filter(|n| registry.find_plugin(n).is_none())
        .collect::<Vec<_>>();

    if !missing.is_empty() {
        bail!("Missing gstreamer plugins: {:?}", missing);
    } else {
        Ok(())
    }
}

fn main() -> Result<()> {
    gst::init()?;

    check_plugins()?;

    env_logger::init();

    // Let glib run on the main thread
    let main_loop = glib::MainLoop::new(None, false);

    let settings = settings::Settings::load("config.toml")?;
    let stress_tests = settings.stress.clone();
    let settings = Arc::new(settings);

    let (shutdown_tx, _) = broadcast::channel(1);

    for stress_test in &stress_tests {
        let stress_test = Arc::new(stress_test.to_owned());
        let settings = settings.clone();
        let workers = if let Some(rooms) = stress_test.rooms {
            rooms * stress_test.participants_per_room
        } else {
            stress_test.participants_per_room
        };
        let status = Arc::new(Status {
            workers,
            rooms_created: AtomicU32::new(0),
            workers_in_signaling: AtomicU32::new(0),
        });

        let status_ = status.clone();
        thread::spawn(move || collector(status_));

        // Spawn a new thread for the tokio runtime
        let main_loop_clone = main_loop.clone();
        let shutdown_tx_clone = shutdown_tx.clone();
        thread::spawn(move || {
            let x = main_loop_clone;
            let res =
                tokio::runtime::Runtime::new()
                    .map_err(Into::into)
                    .and_then(|rt| -> Result<()> {
                        let status_ = status.clone();

                        rt.block_on(async {
                            let client = Client::new();
                            if let Some(rooms) = stress_test.rooms {
                                for n in 0..rooms {
                                    tokio::time::sleep(Duration::from_millis(750)).await;
                                    tokio::spawn(room_task(
                                        status_.clone(),
                                        client.clone(),
                                        x.context(),
                                        shutdown_tx_clone.clone(),
                                        settings.clone(),
                                        stress_test.clone(),
                                        n,
                                    ));
                                }
                            } else if let Some(room) = stress_test.room {
                                tokio::time::sleep(Duration::from_millis(750)).await;
                                tokio::spawn(single_room_task(
                                    status_.clone(),
                                    client.clone(),
                                    x.context(),
                                    shutdown_tx_clone.clone(),
                                    settings.clone(),
                                    stress_test.clone(),
                                    room,
                                ));
                            }

                            pending().await
                        })
                    });

            if let Err(e) = res {
                eprintln!("{:?}", e);
                std::process::exit(-1);
            }
        });
        let shutdown_tx_clone = shutdown_tx.clone();
        let main_loop_clone = main_loop.clone();
        thread::spawn(move || {
            let x = main_loop_clone;
            let res =
                tokio::runtime::Runtime::new()
                    .map_err(Into::into)
                    .and_then(|rt| -> Result<()> {
                        rt.block_on(async {
                            tokio::signal::ctrl_c().await?;

                            let _ = shutdown_tx_clone.send(());

                            for _ in 0..60 {
                                let count = shutdown_tx_clone.receiver_count();

                                if count > 0 {
                                    println!("Waiting for {} tasks to quit", count);
                                    tokio::time::sleep(Duration::from_secs(1)).await;
                                } else {
                                    break;
                                }
                            }

                            x.quit();

                            Ok(())
                        })
                    });

            if let Err(e) = res {
                eprintln!("{:?}", e);
                std::process::exit(-1);
            }
        });

        // Run until main_loop.quit() is called in the sip task
        main_loop.run();
    }

    Ok(())
}

async fn single_room_task(
    status: Arc<Status>,
    client: Client,
    ctx: glib::MainContext,
    shutdown: broadcast::Sender<()>,
    settings: Arc<settings::Settings>,
    stress_test: Arc<StressSettings>,
    room: Uuid,
) {
    let mut shutdown_rx = shutdown.subscribe();

    let (room, id, password) = match create_room(&client, &settings.controller).await {
        Ok((room, id, password)) => (room, id, password),
        Err(e) => {
            log::error!("RoomTask={room} Failed to create room {}", e);
            return;
        }
    };

    status.rooms_created.fetch_add(1, Ordering::Relaxed);

    while let Err(TryRecvError::Empty) = shutdown_rx.try_recv() {
        log::info!("RoomTask={room} Started!");

        log::info!("RoomTask={room} Room created!");

        let mut tasks = vec![];

        for n in 0..stress_test.participants_per_room {
            tasks.push(tokio::spawn(participant_task(
                status.clone(),
                client.clone(),
                ctx.clone(),
                shutdown.subscribe(),
                settings.clone(),
                n,
                id.clone(),
                password.clone(),
            )));
        }

        log::info!("RoomTask={room} Room waiting for participants!");

        join_all(tasks).await;

        log::info!("Stopped task for room n={room}");

        log::info!("RoomTask={room} Stopped!");
    }
}

async fn room_task(
    status: Arc<Status>,
    client: Client,
    ctx: glib::MainContext,
    shutdown: broadcast::Sender<()>,
    settings: Arc<settings::Settings>,
    stress_test: Arc<StressSettings>,
    number: u32,
) {
    let mut shutdown_rx = shutdown.subscribe();

    let (room, id, password) = match create_room(&client, &settings.controller).await {
        Ok((room, id, password)) => (room, id, password),
        Err(e) => {
            log::error!("RoomTask={number} Failed to create room {}", e);
            return;
        }
    };

    status.rooms_created.fetch_add(1, Ordering::Relaxed);

    while let Err(TryRecvError::Empty) = shutdown_rx.try_recv() {
        log::info!("RoomTask={number} Started!");

        log::info!("RoomTask={number} Room created!");

        let mut tasks = vec![];

        for n in 0..stress_test.participants_per_room {
            tasks.push(tokio::spawn(participant_task(
                status.clone(),
                client.clone(),
                ctx.clone(),
                shutdown.subscribe(),
                settings.clone(),
                n,
                id.clone(),
                password.clone(),
            )));
        }

        log::info!("RoomTask={number} Room waiting for participants!");

        join_all(tasks).await;

        log::info!("Stopped task for room n={number}");

        log::info!("RoomTask={number} Stopped!");
    }

    if let Err(e) = delete_room(&client, &settings.controller, room).await {
        log::error!("RoomTask={number} Failed to delete room {}", e);
    }
}

#[allow(clippy::too_many_arguments)]
async fn participant_task(
    status: Arc<Status>,
    client: Client,
    ctx: glib::MainContext,
    shutdown: broadcast::Receiver<()>,
    settings: Arc<settings::Settings>,
    number: u32,
    id: String,
    password: String,
) {
    log::info!("Starting worker {}", number);

    let task = media::spawn_task(&ctx);
    let mut signaling = signaling::Signaling::new(
        settings,
        client,
        Some(format!("Stress Task {}", number)),
        task,
        shutdown,
        sleep(Duration::from_secs(rand::thread_rng().gen_range(60..120))),
    );

    if let Err(e) = signaling.join_(id, password).await {
        log::error!("={number} Failed to join room {:?}", e);
    }

    status.workers_in_signaling.fetch_add(1, Ordering::Relaxed);

    if let Err(e) = signaling.run().await {
        log::error!("RoomTask={number} Failed to run signaling {:?}", e);
    }

    status.workers_in_signaling.fetch_sub(1, Ordering::Relaxed);

    log::info!("Stopping worker {}", number);
}

struct Status {
    workers: u32,
    rooms_created: AtomicU32,
    workers_in_signaling: AtomicU32,
}

fn collector(status: Arc<Status>) {
    println!("\n\n\n\n\n\n\n\n\n");

    let mut terminal = terminal::stdout();

    loop {
        let (_width, height) = if let Retrieved::TerminalSize(width, height) =
            terminal.get(Value::TerminalSize).unwrap()
        {
            (width, height)
        } else {
            unreachable!()
        };

        terminal.act(Action::MoveCursorTo(0, height - 10)).unwrap();
        terminal
            .act(Action::ClearTerminal(Clear::FromCursorDown))
            .unwrap();
        use std::io::Write;
        writeln!(
            terminal,
            "\
            Total workers:\t{}\n\
            Rooms created:\t{}\n\
            Connected to WS:\t{}\
            ",
            status.workers,
            status.rooms_created.load(Ordering::Relaxed),
            status.workers_in_signaling.load(Ordering::Relaxed)
        )
        .unwrap();

        thread::sleep(Duration::from_millis(300));
    }
}
