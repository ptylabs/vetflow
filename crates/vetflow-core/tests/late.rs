//! Flows that have not succeeded for too long and runs that take too long.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::TempStore;
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use vetflow_core::{
    CancellationToken, Control, Daemon, Engine, Flow, Late, Overlap, Replay, RunFilter, RunState,
    Schedule, Store, Task, TaskError,
};

const LIMIT: Duration = Duration::from_millis(400);

fn now_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_millis().try_into().unwrap()
}

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// Serves `flow` until the token that it returns is cancelled.
fn serve(store: &TempStore, flow: Flow) -> (CancellationToken, tokio::task::JoinHandle<()>) {
    let stop = CancellationToken::new();
    let daemon = Daemon::new(engine(store)).tick(Duration::from_millis(20));
    let serving = daemon.flow(flow, []).run(stop.clone());
    let serving = tokio::spawn(async move { serving.await.unwrap() });
    (stop, serving)
}

fn telling(flow: Flow, news: &UnboundedSender<Late>) -> Flow {
    let news = news.clone();
    flow.on_late(move |late| {
        news.send(late).unwrap();
        async { Ok(()) }
    })
}

async fn next(news: &mut UnboundedReceiver<Late>) -> Late {
    let waited = tokio::time::timeout(Duration::from_secs(20), news.recv());
    waited.await.expect("nobody told").unwrap()
}

/// Waits for several times the limit, in which nothing may be told.
async fn nothing_more(news: &mut UnboundedReceiver<Late>) {
    tokio::time::sleep(LIMIT * 3).await;
    assert!(news.try_recv().is_err());
}

#[tokio::test]
async fn a_flow_that_does_not_succeed_is_told_once_and_so_is_its_return() {
    let store = TempStore::new();
    let (sender, mut news) = unbounded_channel();
    let works = Arc::new(AtomicBool::new(false));
    let flow = || {
        let works = Arc::clone(&works);
        let load = Task::new("load", move |_| {
            let works = works.load(Ordering::SeqCst);
            async move {
                match works {
                    true => Ok(Value::Null),
                    false => Err(TaskError::msg("no data")),
                }
            }
        });
        telling(Flow::new("etl").task(load).succeeds_every(LIMIT), &sender)
    };

    let began = now_ms();
    let (stop, serving) = serve(&store, flow());
    let late = next(&mut news).await;
    assert_eq!((late.flow.as_str(), late.run_id.as_deref()), ("etl", None));
    assert!(!late.is_over);
    assert!(late.since >= began, "a new flow is not late at once");
    assert_eq!(
        late.to_string(),
        "etl has not succeeded for more than 400ms"
    );
    // A run that fails changes nothing.
    let failed = engine(&store).run(&flow(), json!({})).await.unwrap();
    assert_eq!(failed.state, RunState::Failed);
    nothing_more(&mut news).await;

    // Neither does another daemon, or the same one after a restart.
    stop.cancel();
    serving.await.unwrap();
    let (stop, serving) = serve(&store, flow());
    let (stop_other, other) = serve(&store, flow());
    nothing_more(&mut news).await;

    works.store(true, Ordering::SeqCst);
    let good = engine(&store).run(&flow(), json!({})).await.unwrap();
    let over = next(&mut news).await;
    assert!(over.is_over);
    assert_eq!(over.to_string(), "etl has succeeded again");
    // And then it is late once more, which a replay does not change.
    assert!(!next(&mut news).await.is_over);
    let replay = engine(&store)
        .replay(&flow(), &good.run_id, Replay::new())
        .await;
    assert_eq!(replay.unwrap().state, RunState::Succeeded);
    nothing_more(&mut news).await;
    stop.cancel();
    stop_other.cancel();
    serving.await.unwrap();
    other.await.unwrap();
}

#[tokio::test]
async fn a_run_that_takes_too_long_is_told_and_so_is_its_end() {
    let store = TempStore::new();
    let (sender, mut news) = unbounded_channel();
    let slow = Task::new("slow", |ctx| async move {
        ctx.cancel.cancelled().await;
        Ok(Value::Null)
    });
    let flow = Flow::new("etl").task(slow).takes_at_most(LIMIT);
    let (stop, serving) = serve(&store, telling(flow.in_project("p"), &sender));
    let run = loop {
        let mut store = Store::open(&store.0).unwrap();
        match store.start("p", "etl", &json!({}), "ana", false) {
            Ok(run) => break run,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };

    let late = next(&mut news).await;
    assert_eq!(late.run_id.as_deref(), Some(run.as_str()));
    let text = format!("run {run} of etl has been going for more than 400ms");
    assert_eq!(late.to_string(), text);
    nothing_more(&mut news).await;

    let mut open = Store::open(&store.0).unwrap();
    open.request(&run, Control::Cancel, None, "ana", None)
        .unwrap();
    let over = next(&mut news).await;
    assert_eq!(over.ended, Some(RunState::Cancelled));
    let text = format!("run {run} of etl, which took more than 400ms, ended as cancelled");
    assert_eq!(over.to_string(), text);
    nothing_more(&mut news).await;
    stop.cancel();
    serving.await.unwrap();
}

#[tokio::test]
async fn a_run_that_waits_for_a_person_is_not_slow() {
    let store = TempStore::new();
    let (sender, mut news) = unbounded_channel();
    let draft = Task::new("draft", |_| async { Ok(Value::Null) }).approve("ana");
    let flow = Flow::new("etl").task(draft).takes_at_most(LIMIT);
    let flow = telling(flow, &sender);
    let waiting = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(waiting.state, RunState::Waiting);
    let (stop, serving) = serve(&store, flow);
    nothing_more(&mut news).await;
    stop.cancel();
    serving.await.unwrap();
}

#[tokio::test]
async fn an_occurrence_that_was_skipped_is_kept() {
    let store = TempStore::new();
    let stays = Task::new("stays", |ctx| async move {
        ctx.cancel.cancelled().await;
        Ok(Value::Null)
    });
    let flow = Flow::new("etl").task(stays);
    let often = Schedule::every(Duration::from_millis(50)).on_overlap(Overlap::Skip);
    let stop = CancellationToken::new();
    let daemon = Daemon::new(engine(&store))
        .tick(Duration::from_millis(20))
        .grace(Duration::ZERO)
        .flow(flow, [often]);
    let serving = tokio::spawn(daemon.run(stop.clone()));
    let open = Store::open(&store.0).unwrap();
    let skipped = loop {
        match open.schedules().unwrap().pop() {
            Some(schedule) if schedule.skipped > 1 => break schedule,
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    stop.cancel();
    serving.await.unwrap().unwrap();
    assert_eq!(skipped.started, 1);
    let run = &open.runs(1, RunFilter::default()).unwrap()[0].id;
    assert_eq!(skipped.skipped_for.as_ref(), Some(run));
    assert!(skipped.skipped_at.is_some());
}

#[test]
fn a_limit_that_makes_no_sense_is_refused() {
    let flow = || Flow::new("etl").task(Task::new("load", |_| async { Ok(Value::Null) }));
    let why = |flow: Flow| flow.check().unwrap_err().to_string();
    let never = flow().on_late(|_| async { Ok(()) });
    assert!(why(never).contains("on_late is never called without"));
    let zero = flow().takes_at_most(Duration::ZERO);
    assert!(why(zero).contains("has to be over 0"));
}
