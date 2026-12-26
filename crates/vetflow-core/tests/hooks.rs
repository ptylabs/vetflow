//! What a flow calls when its runs end.

use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use serde_json::json;
mod common;

use common::TempStore;
use vetflow_core::{
    CancellationToken, Control, Daemon, Engine, Flow, Replay, RunReport, RunState, Store, Task,
    TaskError,
};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// A flow that fails unless its param `ok` is true, and sends each hook call
/// with its name.
fn told(calls: &Sender<(&'static str, RunReport)>) -> Flow {
    let send = |name| {
        let calls = calls.clone();
        move |report| {
            calls.send((name, report)).unwrap();
            async { Ok(()) }
        }
    };
    Flow::new("etl")
        .task(Task::new("load", |ctx| async move {
            match ctx.params["ok"].as_bool() {
                Some(true) => Ok(json!(3)),
                Some(false) => Err(TaskError::msg("no data")),
                None => std::future::pending().await,
            }
        }))
        .on_success(send("success"))
        .on_failure(send("failure"))
}

fn next(calls: &Receiver<(&'static str, RunReport)>) -> Option<(&'static str, String, RunState)> {
    let (hook, report) = calls.try_recv().ok()?;
    Some((hook, report.run_id, report.state))
}

#[tokio::test]
async fn each_end_of_a_run_calls_its_hook_once() {
    let store = TempStore::new();
    let (sender, calls) = channel();
    let (engine, flow) = (engine(&store), told(&sender));

    let run = engine.run(&flow, json!({ "ok": true })).await.unwrap();
    let (hook, report) = calls.try_recv().unwrap();
    assert_eq!((hook, report.run_id), ("success", run.run_id.clone()));
    assert_eq!(report.outputs["load"], json!(3));
    let failed = engine.run(&flow, json!({ "ok": false })).await.unwrap();
    let expected = ("failure", failed.run_id.clone(), RunState::Failed);
    assert_eq!(next(&calls), Some(expected.clone()));

    // A replay is no news, and a retry that fails again is.
    engine
        .replay(&flow, &run.run_id, Replay::new())
        .await
        .unwrap();
    assert_eq!(next(&calls), None);
    let mut s = Store::open(&store.0).unwrap();
    s.request(&failed.run_id, Control::Retry, Some("load"), "ana", None)
        .unwrap();
    engine.resume(&flow, &failed.run_id).await.unwrap();
    assert_eq!(next(&calls), Some(expected));
    assert_eq!(next(&calls), None);
}

#[tokio::test]
async fn neither_a_shutdown_nor_a_cancelled_run_calls_a_hook_but_a_daemon_does() {
    let store = TempStore::new();
    let (sender, calls) = channel();
    let serve = |shutdown: &CancellationToken| {
        let daemon = Daemon::new(engine(&store))
            .tick(Duration::from_millis(20))
            .grace(Duration::ZERO)
            .flow(told(&sender), []);
        tokio::spawn(daemon.run(shutdown.clone()))
    };
    let mut s = Store::open(&store.0).unwrap();
    let project = Flow::new("etl").project().to_owned();
    let shutdown = CancellationToken::new();
    let daemon = serve(&shutdown);
    let mut start = async |params| {
        while s.served_flows().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        s.start(&project, "etl", &params, "ana", true).unwrap()
    };
    let stuck = start(json!({})).await;
    let failed = start(json!({ "ok": false })).await;
    let mut call = None;
    while call.is_none() {
        tokio::time::sleep(Duration::from_millis(10)).await;
        call = next(&calls);
    }
    assert_eq!(call, Some(("failure", failed, RunState::Failed)));
    shutdown.cancel();
    daemon.await.unwrap().unwrap();
    assert_eq!(next(&calls), None, "the run goes on in another process");

    let mut s = Store::open(&store.0).unwrap();
    s.request(&stuck, Control::Cancel, None, "ana", None)
        .unwrap();
    let report = engine(&store).resume(&told(&sender), &stuck).await.unwrap();
    assert_eq!(report.state, RunState::Cancelled);
    assert_eq!(next(&calls), None);
}

/// The clock of the runtime skips the waits, so the minute passes at once.
#[tokio::test]
async fn a_hook_that_fails_panics_or_hangs_changes_nothing() {
    let store = TempStore::new();
    let flow = || Flow::new("etl").task(Task::new("load", |_| async { Ok(json!(3)) }));
    let failing = flow().on_success(|_| async { Err(TaskError::msg("the mail server is down")) });
    let panicking = flow().on_success(|_| async { panic!("a bug") });
    for flow in [failing, panicking] {
        let report = engine(&store).run(&flow, json!({})).await.unwrap();
        assert_eq!(report.state, RunState::Succeeded);
    }
    let hanging = flow().on_success(|_| {
        tokio::time::pause();
        std::future::pending()
    });
    let report = engine(&store).run(&hanging, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
}
