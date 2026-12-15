//! Store formats: a new store gets this build's format, and a store of any
//! other format is refused and left exactly as it was.

mod common;

use common::TempStore;
use rusqlite::Connection;
use serde_json::json;
use vetflow_core::{Engine, Error, Flow, RunFilter, RunState, STORE_FORMAT, Store, Task};

fn format_of(path: &std::path::Path) -> u32 {
    Connection::open(path)
        .unwrap()
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap()
}

fn expect_format_error(path: &std::path::Path, found_format: u32) {
    match Store::open(path) {
        Err(Error::StoreFormat { found, expected }) => {
            assert_eq!((found, expected), (found_format, STORE_FORMAT));
        }
        Err(other) => panic!("expected StoreFormat, got {other}"),
        Ok(_) => panic!("a store of another format must not open"),
    }
}

#[tokio::test]
async fn a_new_store_gets_the_current_format_and_works() {
    let store = TempStore::new();
    let flow = Flow::new("etl").task(Task::new("one", |_| async { Ok(json!(1)) }));
    let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(format_of(&store.0), STORE_FORMAT);
    assert_eq!(
        Store::open(&store.0)
            .unwrap()
            .runs(10, RunFilter::default())
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn a_store_from_0_0_0_is_refused_and_left_alone() {
    let store = TempStore::new();
    let dump = include_str!("fixtures/store-0.0.0.sql");
    Connection::open(&store.0)
        .unwrap()
        .execute_batch(dump)
        .unwrap();
    let before = std::fs::read(&store.0).unwrap();

    expect_format_error(&store.0, 0);
    assert_eq!(
        std::fs::read(&store.0).unwrap(),
        before,
        "not a byte changed"
    );
}

#[test]
fn a_store_of_another_format_is_refused_and_left_alone() {
    let store = TempStore::new();
    Store::open(&store.0).unwrap();
    let other = STORE_FORMAT + 1;
    Connection::open(&store.0)
        .unwrap()
        .pragma_update(None, "user_version", other)
        .unwrap();

    expect_format_error(&store.0, other);
    assert_eq!(format_of(&store.0), other);
}

#[test]
fn processes_creating_a_store_together_all_succeed() {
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
        assert_eq!(format_of(&store.0), STORE_FORMAT);
    }
}
