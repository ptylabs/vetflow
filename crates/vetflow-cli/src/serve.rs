//! `vetflow serve <folder>`: runs a folder of manifests with the daemon until
//! Ctrl-C or SIGTERM.

use std::io::IsTerminal;
use std::net::SocketAddr;
use std::path::Path;

use vetflow_core::{CancellationToken, Daemon, Engine};

use crate::{Result, manifest, projects};

pub fn serve(
    store: &Path,
    folder: &Path,
    max_runs: Option<usize>,
    metrics: Option<SocketAddr>,
) -> Result {
    let folder = std::path::absolute(folder)?;
    let project = projects::project_name(&folder)?;
    // From Python, the shim is this interpreter with `-m vetflow`, and these
    // are the folders with its modules.
    let folders = std::env::var_os("VETFLOW_PYTHON_FOLDERS").unwrap_or_default();
    let shim = manifest::Shim {
        command: crate::this_vetflow()?,
        folders: std::env::split_paths(&folders)
            .filter(|folder| folder.is_dir())
            .collect(),
    };
    let served = manifest::load_folder(&folder, &project, &shim)?;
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
    if let Some(address) = metrics {
        daemon = daemon.metrics(address);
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
pub async fn stop_on_signal(shutdown: CancellationToken) {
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
