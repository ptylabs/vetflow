//! The connections that a process keeps are shared by all its stores, so this test has a
//! process of its own.
#![cfg(feature = "postgres")]

mod common;

use postgres::{Client, NoTls};
use serde_json::json;
use vetflow_core::{Engine, Flow, Store, Task};

use common::TempStore;

/// The connections that have this name, seen from a thread since the client cannot be
/// used from a task.
fn connections(name: &'static str) -> Vec<i32> {
    let server = std::env::var("VETFLOW_TEST_POSTGRES").unwrap();
    std::thread::spawn(move || {
        let sql = "SELECT pid FROM pg_stat_activity WHERE application_name = $1 ORDER BY pid";
        let mut client = Client::connect(&server, NoTls).unwrap();
        let rows = client.query(sql, &[&name]).unwrap();
        rows.iter().map(|row| row.get(0)).collect()
    })
    .join()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_one_after_another_share_their_connection() {
    if std::env::var("VETFLOW_TEST_POSTGRES").is_err() {
        return;
    }
    // More stores than connections are kept, which must not leave out the next one.
    for _ in 0..6 {
        drop(Store::open(&TempStore::new().0).unwrap());
    }
    let store = TempStore::new();
    let location = format!("{}&application_name=shared", store.0.display());
    let engine = Engine::new(location);
    let flow = Flow::new("f").task(Task::new("a", |_| async { Ok(json!("made")) }));
    engine.run(&flow, json!({})).await.unwrap();
    let first = connections("shared");
    assert_eq!(first.len(), 1);
    engine.run(&flow, json!({})).await.unwrap();
    assert_eq!(connections("shared"), first);
}
