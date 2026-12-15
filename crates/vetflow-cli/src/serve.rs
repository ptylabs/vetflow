//! `vetflow serve <folder>`: runs the flows of a folder of manifests on
//! their schedules until Ctrl-C or SIGTERM, with the daemon of
//! `vetflow-core`. A run left unfinished is continued the same way a Python
//! or Rust daemon continues it.

use std::io::IsTerminal;
use std::path::Path;

use vetflow_core::{CancellationToken, Daemon, Engine};

use crate::{Result, manifest, projects};

pub fn serve(store: &Path, folder: &Path, max_runs: Option<usize>) -> Result {
    let folder = std::path::absolute(folder)?;
    let project = projects::project_name(&folder)?;
    let served = manifest::load_folder(&folder, &project, &crate::this_vetflow()?)?;
    let _ = tracing_subscriber::fmt()
        .with_target(false)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .try_init();
    let mut daemon = Daemon::new(Engine::new(store));
    for manifest::Served { flow, schedules } in served {
        daemon = daemon.flow(flow, schedules);
    }
    if let Some(max_runs) = max_runs {
        daemon = daemon.max_runs(max_runs);
    }
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let shutdown = CancellationToken::new();
        tokio::spawn(stop_on_signal(shutdown.clone()));
        daemon.run(shutdown).await
    })?;
    Ok(())
}

/// Cancels `shutdown` on Ctrl-C, or on SIGTERM, which is how the supervisor
/// and service managers ask a process to stop.
async fn stop_on_signal(shutdown: CancellationToken) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let Ok(mut terminate) = signal(SignalKind::terminate()) else {
            let _ = tokio::signal::ctrl_c().await;
            shutdown.cancel();
            return;
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
    shutdown.cancel();
}
