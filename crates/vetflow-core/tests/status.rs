//! How every flow is doing, and what needs attention.

mod common;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{
    CancellationToken, Control, Daemon, Engine, Flow, FlowStatus, Replay, RunState, Schedule,
    Status, Store, Task, TaskCtx, TaskError, Trouble,
};

fn now_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_millis().try_into().unwrap()
}

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// Its only task fails when the params say so.
fn flow(name: &str) -> Flow {
    let load = |ctx: TaskCtx| async move {
        match ctx.params["bad"] == json!(true) {
            true => Err(TaskError::msg("no data")),
            false => Ok(Value::Null),
        }
    };
    Flow::new(name)
        .in_project("p")
        .task(Task::new("load", load))
}

/// Its only task ends when it is cancelled.
fn endless(name: &str) -> Flow {
    let stays = |ctx: TaskCtx| async move {
        ctx.cancel.cancelled().await;
        Ok(Value::Null)
    };
    Flow::new(name)
        .in_project("p")
        .task(Task::new("stays", stays))
}

fn status(store: &TempStore) -> Status {
    Store::open(&store.0).unwrap().status(0).unwrap()
}

fn troubles(flow: &FlowStatus) -> Vec<Trouble> {
    flow.attention.iter().map(|one| one.what).collect()
}

/// Waits until `ready` accepts the status.
async fn until(store: &TempStore, ready: impl Fn(&Status) -> bool) -> Status {
    for _ in 0..1000 {
        let found = status(store);
        if ready(&found) {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("it never got there: {:#?}", status(store));
}

/// Serves `flow` until the token that it returns is cancelled.
fn serve(
    store: &TempStore,
    flow: Flow,
    schedules: Vec<Schedule>,
) -> (CancellationToken, tokio::task::JoinHandle<()>) {
    let stop = CancellationToken::new();
    let daemon = Daemon::new(engine(store)).tick(Duration::from_millis(20));
    let serving = daemon.flow(flow, schedules).run(stop.clone());
    let serving = tokio::spawn(async move { serving.await.unwrap() });
    (stop, serving)
}

#[tokio::test]
async fn flows_that_need_attention_come_first_and_runs_are_counted() {
    let store = TempStore::new();
    let engine = engine(&store);
    for name in ["a", "b", "c"] {
        engine.run(&flow(name), json!({})).await.unwrap();
    }
    let bad = engine
        .run(&flow("b"), json!({ "bad": true }))
        .await
        .unwrap();
    engine
        .run(&flow("c"), json!({ "bad": true }))
        .await
        .unwrap();
    engine.run(&flow("c"), json!({})).await.unwrap();
    // A replay changes nothing.
    let again = engine.replay(&flow("b"), &bad.run_id, Replay::new()).await;
    assert_eq!(again.unwrap().state, RunState::Failed);

    let found = status(&store);
    let names: Vec<&str> = found.flows.iter().map(|f| f.flow.as_str()).collect();
    assert_eq!(names, ["b", "a", "c"]);
    let b = &found.flows[0];
    assert_eq!((b.succeeded, b.failed, b.unfinished), (1, 1, 0));
    assert_eq!(troubles(b), [Trouble::Failed]);
    assert_eq!(b.attention[0].run.as_ref(), Some(&bad.run_id));
    assert_eq!(b.last_run.as_ref().unwrap().id, bad.run_id);
    let c = &found.flows[2];
    assert_eq!((c.succeeded, c.failed), (2, 1));
    assert!(c.attention.is_empty(), "it has succeeded since");

    // Nobody has them and nothing is expected of them, so later they are not listed.
    let later = Store::open(&store.0).unwrap().status(now_ms() + 1).unwrap();
    assert_eq!((later.flows.len(), later.idle_flows), (0, 3));
}

#[tokio::test]
async fn a_run_that_waits_or_was_left_needs_attention_whatever_came_after() {
    let store = TempStore::new();
    let engine = engine(&store).lease(Duration::from_millis(200));
    let asks = Task::new("draft", |_| async { Ok(Value::Null) }).approve("ana");
    let asks = Flow::new("asks").in_project("p").task(asks);
    let first = engine.run(&asks, json!({})).await.unwrap();
    engine.run(&asks, json!({})).await.unwrap();

    let paused = Task::new("one", |ctx: TaskCtx| async move {
        let mut store = Store::open(std::path::Path::new(ctx.params["at"].as_str().unwrap()))?;
        store.request(&ctx.run_id, Control::Pause, None, "ana", None)?;
        Ok(Value::Null)
    });
    let paused = Flow::new("paused").in_project("p").task(paused);
    let paused = paused.task(Task::new("two", |_| async { Ok(json!(1)) }).after(["one"]));
    let params = json!({ "at": store.0.to_str().unwrap() });
    let held = engine.run(&paused, params).await.unwrap();
    assert_eq!(held.state, RunState::Paused);

    // What failed stays wrong while the next run has not ended.
    let bad = engine.run(&flow("left"), json!({ "bad": true })).await;
    assert_eq!(bad.unwrap().state, RunState::Failed);
    let left = endless("left");
    let left = tokio::time::timeout(Duration::from_millis(300), engine.run(&left, json!({})));
    assert!(left.await.is_err());

    let gone = |found: &Status| {
        let all = found.flows.iter().flat_map(troubles);
        all.into_iter().any(|what| what == Trouble::Abandoned)
    };
    let found = until(&store, gone).await;
    let by_name = |name: &str| found.flows.iter().find(|f| f.flow == name).unwrap();
    let waiting = by_name("asks");
    assert_eq!(troubles(waiting), [Trouble::Waiting, Trouble::Waiting]);
    assert_eq!(waiting.attention[0].run.as_ref(), Some(&first.run_id));
    assert_eq!(waiting.unfinished, 2);
    assert_eq!(troubles(by_name("paused")), [Trouble::Paused]);
    assert_eq!(
        troubles(by_name("left")),
        [Trouble::Failed, Trouble::Abandoned]
    );
    // They stay on the list for as long as they need it.
    let later = Store::open(&store.0).unwrap().status(now_ms() + 1).unwrap();
    assert_eq!((later.flows.len(), later.idle_flows), (3, 0));
}

#[tokio::test]
async fn a_slow_run_and_a_late_flow_need_attention_with_their_limits() {
    let store = TempStore::new();
    let limit = Duration::from_millis(300);
    let slow = endless("slow").takes_at_most(limit).succeeds_every(limit);
    let (stop, serving) = serve(&store, slow, vec![]);
    until(&store, |found| !found.flows.is_empty()).await;
    let mut open = Store::open(&store.0).unwrap();
    let run = open.start("p", "slow", &json!({}), "ana", false).unwrap();
    let found = until(&store, |found| found.flows[0].attention.len() == 2).await;
    let slow = &found.flows[0];
    assert!(slow.is_served);
    assert_eq!(troubles(slow), [Trouble::Slow, Trouble::Late]);
    assert_eq!(slow.attention[0].run.as_ref(), Some(&run));
    assert!(slow.attention.iter().all(|one| one.limit == Some(limit)));
    // The daemon stops at once when it has nothing left.
    open.request(&run, Control::Cancel, None, "ana", None)
        .unwrap();
    until(&store, |found| found.flows[0].cancelled == 1).await;
    stop.cancel();
    serving.await.unwrap();
}

#[tokio::test]
async fn a_flow_is_late_also_when_no_daemon_is_there_to_tell() {
    let store = TempStore::new();
    let limit = Duration::from_secs(2);
    let etl = || flow("etl").succeeds_every(limit);
    let (stop, serving) = serve(&store, etl(), vec![]);
    until(&store, |found| !found.flows.is_empty()).await;
    // Long enough for the daemon to note the limit.
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.cancel();
    serving.await.unwrap();
    assert!(status(&store).flows[0].attention.is_empty());
    let found = until(&store, |found| !found.flows[0].attention.is_empty()).await;
    assert_eq!(troubles(&found.flows[0]), [Trouble::Late]);
    // A success counts although no daemon noted it.
    engine(&store).run(&etl(), json!({})).await.unwrap();
    assert!(status(&store).flows[0].attention.is_empty());
}

#[tokio::test]
async fn a_schedule_without_a_process_is_overdue_until_its_project_goes_on_without_it() {
    let store = TempStore::in_file();
    let hourly = vec![Schedule::every(Duration::from_secs(3600))];
    let (stop, serving) = serve(&store, flow("old"), hourly);
    let found = until(&store, |found| {
        found.flows.iter().any(|f| f.next_run.is_some())
    })
    .await;
    assert!(found.flows[0].next_run.unwrap() > now_ms());
    stop.cancel();
    serving.await.unwrap();
    let soon = status(&store);
    assert!(
        soon.flows[0].attention.is_empty(),
        "it may come back in time"
    );

    let due = now_ms() - 120_000;
    let sql = rusqlite::Connection::open(&store.0).unwrap();
    sql.execute("UPDATE triggers SET due_at = ?1", [due])
        .unwrap();
    let found = status(&store);
    assert_eq!(troubles(&found.flows[0]), [Trouble::Overdue]);
    assert_eq!(found.flows[0].attention[0].since, due);
    assert!(!found.flows[0].is_served);

    let (stop, serving) = serve(&store, flow("new"), vec![]);
    let found = until(&store, |found| {
        found.flows.iter().any(|f| f.flow == "new" && f.is_served)
    })
    .await;
    let old = found.flows.iter().find(|f| f.flow == "old").unwrap();
    assert!(old.attention.is_empty() && old.next_run.is_none());
    let later = Store::open(&store.0).unwrap().status(now_ms() + 1).unwrap();
    assert_eq!((later.flows.len(), later.idle_flows), (1, 1));
    stop.cancel();
    serving.await.unwrap();
}
