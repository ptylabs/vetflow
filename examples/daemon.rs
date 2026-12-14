//! A daemon that runs a small flow every ten seconds until it is stopped.
//!
//! cargo run -p vetflow-core --example daemon [store.db]
//!
//! Without a store it uses the default one, which `vetflow runs` reads.
//!
//! Stop it with Ctrl-C. A run it leaves unfinished is continued the next time
//! it starts, and so is one left behind by a daemon that was killed.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::json;
use vetflow_core::{CancellationToken, Daemon, Engine, Flow, Schedule, Task, default_store};

#[tokio::main]
async fn main() -> Result<(), vetflow_core::Error> {
    tracing_subscriber::fmt().with_target(false).init();
    let store = match std::env::args_os().nth(1) {
        Some(path) => PathBuf::from(path),
        None => default_store()?,
    };

    let flow = Flow::new("heartbeat")
        .task(Task::new("measure", |_| async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(json!({ "ok": true }))
        }))
        .task(
            Task::new("report", |ctx| async move {
                let measured: serde_json::Value = ctx.input("measure")?;
                Ok(json!({ "measured": measured, "run": ctx.run_id }))
            })
            .after(["measure"]),
        );
    let every_ten_seconds = Schedule::cron("*/10 * * * * *", "UTC")?;

    let shutdown = CancellationToken::new();
    tokio::spawn(stop_on_signal(shutdown.clone()));
    Daemon::new(Engine::new(store))
        .flow(flow, [every_ten_seconds])
        .grace(Duration::from_secs(1))
        .run(shutdown)
        .await
}

/// Cancels the token on Ctrl-C, or on SIGTERM where it exists.
async fn stop_on_signal(shutdown: CancellationToken) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
    shutdown.cancel();
}
