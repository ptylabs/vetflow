//! What only a store in a server has. The rest of the tests run on one too when
//! `VETFLOW_TEST_POSTGRES` says where it is, and these do nothing without it.
#![cfg(feature = "postgres")]

mod common;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use postgres::{Client, NoTls};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use vetflow_core::{
    Content, Daemon, Engine, Error, Flow, KeyLocation, RunFilter, RunState, STORE_FORMAT, Schedule,
    Store, Task,
};

use common::TempStore;

/// The store, and the server with its schema, to look behind the back of vetflow.
fn server() -> Option<(TempStore, String)> {
    let server = std::env::var("VETFLOW_TEST_POSTGRES").ok()?;
    let store = TempStore::new();
    let location = store.0.to_str().unwrap().to_owned();
    let schema = location.split_once("?schema=").unwrap().1.to_owned();
    assert!(location.starts_with(&server));
    Some((store, schema))
}

/// Uses a connection of its own, in a thread since the client cannot be used from a task.
fn with_client<T: Send + 'static>(ask: impl FnOnce(&mut Client) -> T + Send + 'static) -> T {
    let server = std::env::var("VETFLOW_TEST_POSTGRES").unwrap();
    std::thread::spawn(move || ask(&mut Client::connect(&server, NoTls).unwrap()))
        .join()
        .unwrap()
}

fn run_sql(sql: String) {
    with_client(move |client| client.batch_execute(&sql).unwrap());
}

/// Ends the connections that have used the tables of a store.
fn cut_connections(schema: &str) {
    run_sql(format!(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE application_name = '{schema}' AND pid <> pg_backend_pid()"
    ));
}

/// The same store, with connections that can be told from those of other tests.
fn named(store: &Path, schema: &str) -> String {
    format!("{}&application_name={schema}", store.display())
}

fn flow() -> Flow {
    Flow::new("f").task(Task::new("a", |_| async { Ok(json!("made")) }))
}

#[test]
fn a_new_store_that_many_open_at_once_is_made_once() {
    let Some((store, _)) = server() else { return };
    let open = || Store::open(&store.0).map(drop).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..12 {
            scope.spawn(open);
        }
    });
    let runs = Store::open(&store.0).unwrap();
    assert!(runs.runs(1, RunFilter::default()).unwrap().is_empty());
}

#[test]
fn a_store_of_another_format_or_with_other_tables_is_refused() {
    let Some((store, schema)) = server() else {
        return;
    };
    drop(Store::open(&store.0).unwrap());
    run_sql(format!("UPDATE {schema}.store_format SET format = 7"));
    let refused = |found_format| match Store::open(&store.0) {
        Err(Error::StoreFormat { found, expected }) => {
            assert_eq!((found, expected), (found_format, STORE_FORMAT));
        }
        other => panic!("{:?}", other.err()),
    };
    refused(7);
    run_sql(format!("DROP TABLE {schema}.store_format"));
    refused(0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_goes_on_after_its_connection_is_cut() {
    let Some((store, schema)) = server() else {
        return;
    };
    let location = named(&store.0, &schema);
    let mut open = Store::open(&location).unwrap();
    let engine = Engine::new(&location);
    let first = engine.run(&flow(), json!({})).await.unwrap();
    for _ in 0..3 {
        cut_connections(&schema);
        assert_eq!(open.runs(9, RunFilter::default()).unwrap().len(), 1);
        cut_connections(&schema);
        assert_eq!(open.prune(0, false).unwrap().runs, 0);
    }
    assert_eq!(open.verify(&first.run_id).unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_one_after_another_share_their_connection() {
    let Some((store, schema)) = server() else {
        return;
    };
    let engine = Engine::new(named(&store.0, &schema));
    engine.run(&flow(), json!({})).await.unwrap();
    let connections = || {
        let sql = format!(
            "SELECT pid FROM pg_stat_activity WHERE application_name = '{schema}' ORDER BY pid"
        );
        with_client(move |client| {
            let rows = client.query(&sql, &[]).unwrap();
            rows.iter().map(|row| row.get(0)).collect::<Vec<i32>>()
        })
    };
    let first = connections();
    assert_eq!(first.len(), 1);
    engine.run(&flow(), json!({})).await.unwrap();
    assert_eq!(connections(), first);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_goes_on_after_its_connections_are_cut() {
    let Some((store, schema)) = server() else {
        return;
    };
    let location = named(&store.0, &schema);
    let ran = Arc::new(AtomicU32::new(0));
    let count = Arc::clone(&ran);
    let flow = Flow::new("f").task(Task::new("a", move |_| {
        count.fetch_add(1, Ordering::Relaxed);
        async { Ok(Value::Null) }
    }));
    let every_second = Schedule::cron("* * * * * *", "UTC").unwrap();
    let shutdown = CancellationToken::new();
    let engine = Engine::new(&location).lease(Duration::from_secs(1));
    let daemon = Daemon::new(engine).flow(flow, [every_second]);
    let mut serving = tokio::spawn(daemon.run(shutdown.clone()));
    let started = Instant::now();
    for cuts in 1..=5 {
        while ran.load(Ordering::Relaxed) < cuts {
            if serving.is_finished() {
                panic!("the daemon stopped: {:?}", (&mut serving).await);
            }
            assert!(started.elapsed() < Duration::from_secs(60));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        cut_connections(&schema);
    }
    shutdown.cancel();
    serving.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn who_waits_too_long_to_write_is_told_that_the_store_is_busy() {
    let Some((store, schema)) = server() else {
        return;
    };
    let mut open = Store::open(&store.0).unwrap();
    // The lock that a writer takes, held by somebody who never ends.
    let turn = blake3::hash(format!("vetflow store {schema}").as_bytes());
    let turn = i64::from_le_bytes(turn.as_bytes()[..8].try_into().unwrap());
    let writer = std::thread::spawn(move || {
        run_sql(format!(
            "BEGIN; SELECT pg_advisory_xact_lock({turn}); SELECT pg_sleep(7); COMMIT"
        ));
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    match open.prune(0, false) {
        Err(Error::Store(err)) => assert!(err.is_busy(), "{err}"),
        other => panic!("{other:?}"),
    }
    assert!(
        open.runs(1, RunFilter::default()).is_ok(),
        "reading goes on"
    );
    writer.join().unwrap();
    open.prune(0, false).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_key_is_in_the_folder_of_the_user_and_shredding_deletes_the_one_of_a_run() {
    let Some((store, schema)) = server() else {
        return;
    };
    let report = Engine::new(&store.0).run(&flow(), json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let mut open = Store::open(&store.0).unwrap();
    let Some(KeyLocation::File(key)) = open.key_location().unwrap() else {
        panic!("the tests keep keys in files");
    };
    let name = key.file_name().unwrap().to_str().unwrap();
    assert!(name.starts_with("store-") && !name.contains(&schema));

    assert!(open.shred(&report.run_id).unwrap());
    assert!(matches!(
        open.content(&report.run_id).unwrap(),
        Content::Shredded
    ));
    assert_eq!(open.verify(&report.run_id).unwrap(), None);
}

#[test]
fn a_server_that_is_not_there_is_an_error_without_the_password() {
    let nobody = "postgres://me:hunter2@127.0.0.1:9/db";
    let err = Store::open(nobody).err().unwrap().to_string();
    assert!(err.contains("Postgres"), "{err}");
    assert!(!err.contains("hunter2"), "{err}");
}
