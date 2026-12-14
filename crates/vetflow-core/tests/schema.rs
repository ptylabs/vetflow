//! Store versions: older stores are migrated, newer ones are refused.

mod common;

use common::TempStore;
use rusqlite::Connection;
use serde_json::json;
use vetflow_core::{Engine, Error, Flow, RunState, STORE_VERSION, Store, Task};

/// Writes the store saved in `tests/fixtures/store-0.0.0.sql` to `path`.
fn store_from_0_0_0(path: &std::path::Path) {
    let dump = include_str!("fixtures/store-0.0.0.sql");
    Connection::open(path).unwrap().execute_batch(dump).unwrap();
}

fn version_of(path: &std::path::Path) -> u32 {
    Connection::open(path)
        .unwrap()
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap()
}

#[test]
fn a_new_store_starts_at_the_current_version() {
    let store = TempStore::new();
    Store::open(&store.0).unwrap();
    assert_eq!(version_of(&store.0), STORE_VERSION);
}

#[tokio::test]
async fn a_store_from_0_0_0_keeps_its_runs_and_takes_new_ones() {
    let store = TempStore::new();
    store_from_0_0_0(&store.0);
    assert_eq!(version_of(&store.0), 0, "0.0.0 stores carry no version");

    let opened = Store::open(&store.0).unwrap();
    assert_eq!(version_of(&store.0), STORE_VERSION);
    let runs = opened.runs(10, None, None).unwrap();
    assert_eq!(runs.len(), 2);
    for run in &runs {
        assert_eq!(run.flow, "etl");
        assert_eq!(run.project, "", "runs from 0.0.0 belong to no project");
        assert_eq!(run.state, Some(RunState::Succeeded));
        assert!(!opened.history(&run.id).unwrap().is_empty());
    }
    drop(opened);

    let flow = Flow::new("after-upgrade").task(Task::new("one", |_| async { Ok(json!(1)) }));
    let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(
        Store::open(&store.0)
            .unwrap()
            .runs(10, None, None)
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn opening_twice_migrates_once() {
    let store = TempStore::new();
    store_from_0_0_0(&store.0);
    Store::open(&store.0).unwrap();
    Store::open(&store.0).unwrap();
    assert_eq!(version_of(&store.0), STORE_VERSION);
}

#[test]
fn a_store_from_a_later_vetflow_is_refused_and_left_alone() {
    let store = TempStore::new();
    Store::open(&store.0).unwrap();
    let later = STORE_VERSION + 1;
    Connection::open(&store.0)
        .unwrap()
        .pragma_update(None, "user_version", later)
        .unwrap();

    match Store::open(&store.0) {
        Err(Error::StoreTooNew { found, supported }) => {
            assert_eq!((found, supported), (later, STORE_VERSION));
        }
        Err(other) => panic!("expected StoreTooNew, got {other}"),
        Ok(_) => panic!("a newer store must not open"),
    }
    assert_eq!(version_of(&store.0), later);
}

#[test]
fn processes_opening_a_new_store_together_all_succeed() {
    // The race only shows now and then, so it is tried on several stores.
    for _ in 0..20 {
        let store = TempStore::new();
        std::thread::scope(|scope| {
            let opens: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| Store::open(&store.0).map(|_| ())))
                .collect();
            for open in opens {
                open.join().unwrap().unwrap();
            }
        });
        assert_eq!(version_of(&store.0), STORE_VERSION);
    }
}
