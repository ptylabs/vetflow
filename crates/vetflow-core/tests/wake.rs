//! A request reaches the run that it is for at once, not at the next poll.
#![cfg(unix)]

use std::process::Command;
use std::time::{Duration, Instant};

use serde_json::json;
mod common;

use common::TempStore;
use vetflow_core::{Control, Engine, Flow, RunFilter, RunState, Store, Task};

/// A run whose only task waits until it is cancelled, and how long the
/// cancel took to end it.
async fn time_to_cancel(store: &TempStore, poll: Duration) -> (RunState, Duration) {
    let flow = Flow::new("f").task(Task::new("waits", |ctx| async move {
        ctx.cancel.cancelled().await;
        Ok(json!(null))
    }));
    let engine = Engine::new(&store.0).poll_interval(poll);
    let run = tokio::spawn(async move { engine.run(&flow, json!({})).await });
    let path = store.0.clone();
    let asked = tokio::task::spawn_blocking(move || {
        let give_up = Instant::now() + Duration::from_secs(20);
        loop {
            assert!(Instant::now() < give_up, "the run never started its task");
            std::thread::sleep(Duration::from_millis(20));
            let Ok(mut store) = Store::open(&path) else {
                continue;
            };
            let Some(run) = store.runs(1, RunFilter::default()).unwrap().pop() else {
                continue;
            };
            let started = store
                .history(&run.id)
                .unwrap()
                .iter()
                .any(|e| e.state == "running" && e.task.is_some());
            if started {
                store
                    .request(&run.id, Control::Cancel, None, "tester", None)
                    .unwrap();
                return Instant::now();
            }
        }
    })
    .await
    .unwrap();
    let report = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("the cancel never applied")
        .unwrap()
        .unwrap();
    (report.state, asked.elapsed())
}

#[tokio::test]
async fn a_cancel_applies_long_before_the_next_poll() {
    let store = TempStore::new();
    let (state, took) = time_to_cancel(&store, Duration::from_secs(20)).await;
    assert_eq!(state, RunState::Cancelled);
    assert!(took < Duration::from_secs(2), "took {took:?}");
}

const LOST: &str = "VETFLOW_TEST_WAKE_UP_LOST";

#[test]
fn a_cancel_still_applies_when_the_wake_up_is_lost() {
    if std::env::var_os(LOST).is_some() {
        return;
    }
    // A file where the folder for sockets should be, so none can be made.
    let blocked = tempfile::NamedTempFile::new().unwrap();
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "lost", "--nocapture"])
        .env(LOST, "1")
        .env("XDG_RUNTIME_DIR", blocked.path())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The part of the test above that runs without wake-ups, and does nothing
/// outside it.
#[tokio::test]
async fn lost() {
    if std::env::var_os(LOST).is_none() {
        return;
    }
    let store = TempStore::new();
    let poll = Duration::from_millis(1500);
    let (state, took) = time_to_cancel(&store, poll).await;
    assert_eq!(state, RunState::Cancelled);
    assert!(
        took > Duration::from_millis(300),
        "a wake-up arrived after all, in {took:?}"
    );
    assert!(took < poll + Duration::from_secs(2), "took {took:?}");
}

/// A program may run vetflow on a runtime with timers and nothing else.
#[test]
fn a_runtime_without_io_is_woken_too() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let store = TempStore::new();
    let (state, took) = runtime.block_on(time_to_cancel(&store, Duration::from_secs(20)));
    assert_eq!(state, RunState::Cancelled);
    assert!(took < Duration::from_secs(2), "took {took:?}");
}
