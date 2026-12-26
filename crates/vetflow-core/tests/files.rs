//! Flows that start when files change.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
mod common;

use common::TempStore;
use vetflow_core::{CancellationToken, Daemon, Engine, Flow, RunFilter, Schedule, Store, Task};

/// The names of the files that each run got.
type Got = Arc<Mutex<Vec<Vec<String>>>>;

const SETTLE: Duration = Duration::from_millis(400);

/// A flow that notes the files of its run and ends when it is let go.
fn load(got: &Got, go: &Arc<AtomicBool>) -> Flow {
    let (got, go) = (got.clone(), go.clone());
    Flow::new("load").task(Task::new("load", move |ctx| {
        let (got, go) = (got.clone(), go.clone());
        async move {
            let paths: Vec<String> = serde_json::from_value(ctx.params["files"].clone())?;
            assert!(paths.iter().all(|path| Path::new(path).is_absolute()));
            let name = |path: &String| Path::new(path).file_name().unwrap().to_owned();
            let names = paths.iter().map(|path| name(path).into_string().unwrap());
            got.lock().unwrap().push(names.collect());
            until("the run to be let go", || go.load(Ordering::Relaxed)).await;
            Ok(Value::Null)
        }
    }))
}

/// Runs a daemon that watches the CSV files of a folder while `during` lasts.
async fn watching(store: &TempStore, folder: &Path, flow: Flow, during: impl Future<Output = ()>) {
    let pattern = folder.join("**/*.csv");
    let changes = Schedule::on_change(pattern.to_str().unwrap()).unwrap();
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    let shutdown = CancellationToken::new();
    let daemon = tokio::spawn(
        Daemon::new(engine)
            .tick(Duration::from_millis(20))
            .flow(flow, [changes.settle(SETTLE)])
            .run(shutdown.clone()),
    );
    let s = Store::open(&store.0).unwrap();
    until("the daemon to start", || {
        !s.served_flows().unwrap().is_empty()
    })
    .await;
    during.await;
    shutdown.cancel();
    daemon.await.unwrap().unwrap();
}

async fn until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..1_000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn files_that_change_start_a_run_once_also_after_a_restart() {
    let store = TempStore::new();
    let folder = tempfile::tempdir().unwrap();
    let write = |name: &str, text: &str| std::fs::write(folder.path().join(name), text).unwrap();
    let (got, go) = (Got::default(), Arc::<AtomicBool>::default());
    let runs = |count: usize| {
        let got = got.clone();
        async move { until("a run", || got.lock().unwrap().len() >= count).await }
    };
    std::fs::create_dir(folder.path().join("north")).unwrap();
    write("old.csv", "1");

    watching(&store, folder.path(), load(&got, &go), async {
        write("ana.csv", "1");
        write("north/luis.csv", "1");
        write("notes.txt", "1");
        runs(1).await;
        // These two change while the flow is busy, so they wait together.
        write("old.csv", "12");
        tokio::time::sleep(SETTLE + Duration::from_millis(100)).await;
        write("ana.csv", "2");
        tokio::time::sleep(SETTLE + Duration::from_millis(100)).await;
        go.store(true, Ordering::Relaxed);
        runs(2).await;
    })
    .await;
    std::fs::remove_file(folder.path().join("old.csv")).unwrap();
    write("eva.csv", "1");
    watching(&store, folder.path(), load(&got, &go), async {
        runs(3).await;
        // Time to start one more than it should.
        tokio::time::sleep(SETTLE * 2).await;
    })
    .await;

    let expected = [
        vec!["ana.csv", "luis.csv"],
        vec!["ana.csv", "old.csv"],
        vec!["eva.csv"],
    ];
    assert_eq!(*got.lock().unwrap(), expected);
    let s = Store::open(&store.0).unwrap();
    assert_eq!(s.runs(10, RunFilter::default()).unwrap().len(), 3);
    // Its name is nowhere in the store, when that is a file.
    let raw = std::fs::read(&store.0).unwrap_or_default();
    assert!(!raw.windows(8).any(|part| part == b"luis.csv"));
}

#[test]
fn a_pattern_that_makes_no_sense_is_refused() {
    let refused = Schedule::on_change("data/[").unwrap_err().to_string();
    assert!(
        refused.starts_with("invalid schedule when data/[ changes, "),
        "{refused}"
    );
}
