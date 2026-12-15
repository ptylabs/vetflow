//! `vetflow supervise`: starts the command of every registered project in its
//! folder and keeps it running.
//!
//! Once a second the supervisor renews its lease on the store, compares the
//! registered projects with the processes it has, starts what is missing,
//! stops what was unregistered or changed, and restarts what exited after a
//! growing pause. What it sees is written to the store for `vetflow ps`.
//!
//! Only one supervisor works on a store. A second one waits until the lease
//! of the first lapses, so a restarted service takes over within seconds.
//!
//! A project it stops, because it was unregistered or registered again, gets
//! SIGTERM first and is killed only if it is still running 15 seconds later,
//! so a `vf.serve` or a Rust daemon can let its tasks finish and free its
//! runs at once.
//!
//! The supervisor does not forward signals. Under systemd or launchd, and
//! with Ctrl-C in a terminal, stopping it reaches the whole process group, so
//! the projects stop with it and leave their runs to be resumed.
//! Limit: a supervisor killed on its own leaves its projects running, and the
//! next one starts them again. Leases keep each run in one process, but the
//! old processes have to be stopped by hand.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread::sleep;
use std::time::{Duration, Instant};

use vetflow_core::{RegisteredProject, Store};

use crate::Result;

/// How often the supervisor looks at its projects.
const TICK: Duration = Duration::from_secs(1);
/// How long the lease lasts without being renewed.
const LEASE: Duration = Duration::from_secs(10);
/// A process that ran at least this long starts again without waiting.
const HEALTHY: Duration = Duration::from_secs(60);
/// The longest pause before starting a failing process again.
const MAX_PAUSE: Duration = Duration::from_secs(60);
/// How long a process asked to stop may take before it is killed. It is
/// longer than the 10 seconds a vetflow daemon gives its tasks to finish.
const STOP_GRACE: Duration = Duration::from_secs(15);

/// A registered project and what the supervisor does with it.
struct Supervised {
    /// The registration this state belongs to, to notice a change.
    project: RegisteredProject,
    state: State,
    /// Failures in a row, which set the pause before the next start.
    failures: u32,
}

enum State {
    Running { child: Child, started: Instant },
    Waiting { until: Instant },
}

/// A process that was asked to stop and is killed if it still runs at
/// `deadline`.
struct Stopping {
    name: String,
    child: Child,
    deadline: Instant,
}

/// Runs until the process is stopped or another supervisor takes the store.
pub fn supervise(store_path: &Path) -> Result {
    let store = Store::open(store_path)?;
    let owner = format!("{}-{}", std::process::id(), ulid::Ulid::generate());
    while !store.claim_supervisor(&owner, LEASE)? {
        eprintln!("another supervisor works on this store, waiting for it to stop");
        sleep(LEASE / 2);
    }
    eprintln!("supervising projects in {}", store_path.display());

    let mut supervised: BTreeMap<String, Supervised> = BTreeMap::new();
    let mut stopping: Vec<Stopping> = Vec::new();
    loop {
        if !store.claim_supervisor(&owner, LEASE)? {
            stop_all(&store, supervised, stopping)?;
            return Err("another supervisor took over this store".into());
        }
        let registered: BTreeMap<String, RegisteredProject> = store
            .registered_projects()?
            .into_iter()
            .map(|p| (p.name.clone(), p))
            .collect();

        // Projects that were unregistered, or registered again differently.
        let stale: Vec<String> = supervised
            .iter()
            .filter(|(name, s)| registered.get(*name) != Some(&s.project))
            .map(|(name, _)| name.clone())
            .collect();
        for name in stale {
            if let Some(gone) = supervised.remove(&name) {
                if let State::Running { child, .. } = gone.state {
                    stopping.push(ask_to_stop(&name, child));
                }
                store.clear_project_process(&name)?;
                eprintln!("{name}: stopping, its registration changed");
            }
        }
        stopping.retain_mut(|s| !has_stopped(s));

        for (name, project) in registered {
            let entry = supervised
                .entry(name.clone())
                .or_insert_with(|| Supervised {
                    project,
                    state: State::Waiting {
                        until: Instant::now(),
                    },
                    failures: 0,
                });
            step(&store, &name, entry, store_path)?;
        }
        sleep(TICK);
    }
}

/// Starts a waiting project when its pause is over, or notices that a running
/// one exited.
fn step(store: &Store, name: &str, s: &mut Supervised, store_path: &Path) -> Result {
    match &mut s.state {
        State::Running { child, started } => {
            let Some(status) = child.try_wait()? else {
                return Ok(());
            };
            if started.elapsed() >= HEALTHY {
                s.failures = 0;
            }
            s.failures += 1;
            let pause = pause_after(s.failures);
            let why = format!("exited with {status}");
            eprintln!("{name}: {why}, starting again in {}s", pause.as_secs());
            store.set_project_process(name, "restarting", None, Some(&why))?;
            s.state = State::Waiting {
                until: Instant::now() + pause,
            };
        }
        State::Waiting { until } if Instant::now() >= *until => {
            match start(&s.project, store_path) {
                Ok(child) => {
                    let pid = child.id();
                    eprintln!("{name}: started, pid {pid}");
                    store.set_project_process(name, "running", Some(pid), None)?;
                    s.state = State::Running {
                        child,
                        started: Instant::now(),
                    };
                }
                Err(err) => {
                    s.failures += 1;
                    let pause = pause_after(s.failures);
                    let why = format!("cannot start: {err}");
                    eprintln!("{name}: {why}, trying again in {}s", pause.as_secs());
                    store.set_project_process(name, "restarting", None, Some(&why))?;
                    s.state = State::Waiting {
                        until: Instant::now() + pause,
                    };
                }
            }
        }
        State::Waiting { .. } => {}
    }
    Ok(())
}

/// Starts the command of a project in its folder. It gets the store of the
/// supervisor, so its runs land where `vetflow ps` looks.
fn start(project: &RegisteredProject, store_path: &Path) -> std::io::Result<Child> {
    let (program, args) = project
        .command
        .split_first()
        .ok_or_else(|| std::io::Error::other("the registered command is empty"))?;
    Command::new(program)
        .args(args)
        .current_dir(&project.folder)
        .env("VETFLOW_STORE", absolute(store_path))
        .spawn()
}

fn absolute(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

/// 1s after the first failure, then 2s, 4s and so on up to a minute.
fn pause_after(failures: u32) -> Duration {
    let seconds = 1u64 << failures.saturating_sub(1).min(6);
    Duration::from_secs(seconds).min(MAX_PAUSE)
}

/// Sends SIGTERM to the process and gives it `STOP_GRACE` to exit.
fn ask_to_stop(name: &str, mut child: Child) -> Stopping {
    terminate(&mut child);
    Stopping {
        name: name.to_string(),
        child,
        deadline: Instant::now() + STOP_GRACE,
    }
}

/// Whether the process is gone, killing it first when its grace is over.
fn has_stopped(s: &mut Stopping) -> bool {
    match s.child.try_wait() {
        Ok(None) if Instant::now() < s.deadline => false,
        Ok(None) => {
            eprintln!(
                "{}: still running {}s after SIGTERM, killing it",
                s.name,
                STOP_GRACE.as_secs()
            );
            // Killing a process that exited meanwhile fails, and that is fine.
            let _ = s.child.kill();
            let _ = s.child.wait();
            true
        }
        Ok(Some(_)) | Err(_) => true,
    }
}

#[cfg(unix)]
fn terminate(child: &mut Child) {
    use rustix::process::{Pid, Signal, kill_process};
    // The process is not reaped until `wait`, so its pid cannot belong to
    // another process yet. If it already exited the signal fails harmlessly.
    if let Some(pid) = i32::try_from(child.id()).ok().and_then(Pid::from_raw) {
        let _ = kill_process(pid, Signal::TERM);
    }
}

/// Windows has no SIGTERM, so the process is killed straight away.
#[cfg(not(unix))]
fn terminate(child: &mut Child) {
    let _ = child.kill();
}

/// Stops every process before the supervisor gives up the store.
fn stop_all(
    store: &Store,
    supervised: BTreeMap<String, Supervised>,
    mut stopping: Vec<Stopping>,
) -> Result {
    for (name, s) in supervised {
        if let State::Running { child, .. } = s.state {
            stopping.push(ask_to_stop(&name, child));
        }
        store.clear_project_process(&name)?;
    }
    while !stopping.is_empty() {
        stopping.retain_mut(|s| !has_stopped(s));
        sleep(Duration::from_millis(100));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_pause_doubles_up_to_a_minute() {
        let pauses: Vec<u64> = (1..=9).map(|n| pause_after(n).as_secs()).collect();
        assert_eq!(pauses, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
    }
}
