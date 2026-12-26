//! Tasks that wait for an event.

use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{
    CancellationToken, Control, Daemon, Engine, Event, Flow, OnReject, Replay, RunFilter,
    RunReport, RunState, Schedule, Store, Task, TaskState, Verdict, WaitFor,
};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// Charges an order, waits for its payment and ships it.
fn order(payment: WaitFor) -> Flow {
    let charge = Task::new("charge", |ctx| async move { Ok(ctx.params["id"].clone()) });
    let paid = Task::wait_for("paid", payment).after(["charge"]);
    let ship = Task::new("ship", |ctx| async move {
        Ok(json!({ "shipped": ctx.input::<Value>("paid")? }))
    });
    Flow::new("order")
        .in_project("shop")
        .task(charge)
        .task(paid)
        .task(ship.after(["paid"]))
}

fn by_id() -> WaitFor {
    WaitFor::event("payment").key("id")
}

fn pay(store: &TempStore, key: &str, data: Value) {
    let payment = Event::new("payment").key(key).data(data);
    let mut s = Store::open(&store.0).unwrap();
    s.send_event("shop", &payment, "bank").unwrap();
}

fn state(report: &RunReport, task: &str) -> TaskState {
    report.tasks[task]
}

/// The reasons that the history gives for a state of a task.
fn reasons(store: &TempStore, run: &str, task: &str, state: &str) -> Vec<String> {
    let history = Store::open(&store.0).unwrap().history(run).unwrap();
    let of_task = history
        .into_iter()
        .filter(|entry| entry.task.as_deref() == Some(task) && entry.state == state);
    of_task.filter_map(|entry| entry.reason).collect()
}

#[tokio::test]
async fn a_run_waits_for_the_event_with_its_key_and_goes_on() {
    let store = TempStore::new();
    let (engine, flow) = (engine(&store), order(by_id()));
    // Before there is a run it is about nothing yet.
    pay(&store, "7", json!("too soon"));
    let report = engine.run(&flow, json!({ "id": 7 })).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);
    assert_eq!(state(&report, "paid"), TaskState::Waiting);
    let run = report.run_id;

    pay(&store, "8", json!("of another order"));
    let report = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);
    // The first one that is about it counts, and a repeated one does nothing.
    pay(&store, "7", json!(80));
    pay(&store, "7", json!(81));
    let report = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let s = Store::open(&store.0).unwrap();
    assert_eq!(
        s.output(&run, "ship").unwrap(),
        Some(json!({ "shipped": 80 }))
    );
    let waited = reasons(&store, &run, "paid", "waiting");
    assert_eq!(waited, ["waiting for the event `payment`"]);
    assert_eq!(s.verify(&run).unwrap(), None);

    // A replay receives what its run did.
    let again = engine.replay(&flow, &run, Replay::new()).await.unwrap();
    assert_eq!(again.state, RunState::Succeeded);
    let shipped = s.output(&again.run_id, "ship").unwrap();
    assert_eq!(shipped, Some(json!({ "shipped": 80 })));
}

#[tokio::test]
async fn an_event_that_came_before_the_task_waits_is_received() {
    let store = TempStore::new();
    let file = store.0.clone();
    let slow = Task::new("slow", move |_| {
        let paid = Event::new("payment").data(json!("early"));
        let sent = Store::open(&file).and_then(|mut s| s.send_event("shop", &paid, "bank"));
        async move { Ok(json!(sent?)) }
    });
    let flow = Flow::new("order")
        .in_project("shop")
        .task(slow)
        .task(Task::wait_for("paid", WaitFor::event("payment")).after(["slow"]))
        // The same event is not for two tasks of a run.
        .task(Task::wait_for("tip", WaitFor::event("payment")).after(["paid"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);
    assert_eq!(state(&report, "paid"), TaskState::Done);
    assert_eq!(state(&report, "tip"), TaskState::Waiting);
}

#[tokio::test]
async fn the_time_to_wait_passes_without_a_process_and_a_retry_begins_again() {
    let store = TempStore::new();
    let limit = Duration::from_millis(300);
    let (engine, flow) = (engine(&store), order(by_id().within(limit)));
    let report = engine.run(&flow, json!({ "id": "a-1" })).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);
    let run = report.run_id;
    let until = &reasons(&store, &run, "paid", "waiting")[0];
    assert!(
        until.starts_with("waiting for the event `payment` until 20"),
        "{until}"
    );

    tokio::time::sleep(limit * 2).await;
    pay(&store, "a-1", json!("too late"));
    let report = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let why = reasons(&store, &run, "paid", "failed");
    assert_eq!(why, ["the event `payment` did not come in time"]);

    let mut s = Store::open(&store.0).unwrap();
    s.request(&run, Control::Retry, Some("paid"), "ana", None)
        .unwrap();
    let report = engine.resume(&flow, &run).await.unwrap();
    // The late one is there, and nothing else has to come.
    assert_eq!(report.state, RunState::Succeeded);
}

#[tokio::test]
async fn a_verifier_that_rejects_an_event_waits_for_the_next_one() {
    let store = TempStore::new();
    let paid = Task::wait_for("paid", WaitFor::event("payment"))
        .verify("in full", |ctx| async move {
            Ok(match *ctx.output == json!(80) {
                true => Verdict::Pass,
                false => Verdict::Reject("not all of it".into()),
            })
        })
        .on_reject(OnReject::Retry(5));
    let flow = Flow::new("order").in_project("shop").task(paid);
    let engine = engine(&store);
    let run = engine.run(&flow, json!({})).await.unwrap().run_id;
    pay(&store, "any", json!(10));
    let report = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);
    pay(&store, "any", json!(20));
    pay(&store, "any", json!(80));
    let report = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(state(&report, "paid"), TaskState::Verified);
}

#[tokio::test]
async fn a_daemon_takes_a_run_again_only_when_its_wait_is_over() {
    let store = TempStore::new();
    let flow = order(WaitFor::event("payment").key("charge"));
    let shutdown = CancellationToken::new();
    let daemon = tokio::spawn(
        Daemon::new(engine(&store))
            .tick(Duration::from_millis(20))
            .flow(
                flow,
                [
                    Schedule::every(Duration::from_secs(3600)).params(json!({ "id": 1 })),
                    Schedule::every(Duration::from_secs(3601)).params(json!({ "id": 2 })),
                ]
                .map(|every| every.on_overlap(vetflow_core::Overlap::Allow)),
            )
            .run(shutdown.clone()),
    );
    let s = Store::open(&store.0).unwrap();
    let states = || -> Vec<Option<RunState>> {
        let runs = s.runs(10, RunFilter::default()).unwrap();
        runs.into_iter().map(|run| run.state).collect()
    };
    until("both to wait", || states() == [Some(RunState::Waiting); 2]).await;
    let run = |id: i64| {
        let runs = s.runs(10, RunFilter::default()).unwrap();
        let about = |run: &str| s.params(run).unwrap()["id"] == json!(id);
        runs.into_iter().find(|run| about(&run.id)).unwrap().id
    };
    pay(&store, "1", json!("one"));
    until("the first to end", || {
        s.run_state(&run(1)).unwrap() == Some(RunState::Succeeded)
    })
    .await;
    // The other one was left alone.
    let moves = |run: &str| s.history(run).unwrap().len();
    let before = moves(&run(2));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(moves(&run(2)), before);
    assert_eq!(s.run_state(&run(2)).unwrap(), Some(RunState::Waiting));

    let mut writer = Store::open(&store.0).unwrap();
    writer
        .request(&run(2), Control::Cancel, None, "ana", None)
        .unwrap();
    until("the second to end", || {
        s.run_state(&run(2)).unwrap() == Some(RunState::Cancelled)
    })
    .await;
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
async fn waits_that_make_no_sense_are_refused() {
    let paid = || Task::wait_for("paid", WaitFor::event("payment"));
    for (task, why) in [
        (paid().retries(1), "cannot have retries"),
        (
            paid().timeout(Duration::from_secs(1)),
            "use `WaitFor::within`",
        ),
        (Task::wait_for("paid", WaitFor::event("")), "without a name"),
    ] {
        let err = Flow::new("order")
            .task(task)
            .check()
            .unwrap_err()
            .to_string();
        assert!(err.contains(why), "{err}");
    }
    let store = TempStore::new();
    let report = engine(&store)
        .run(&order(by_id()), json!({}))
        .await
        .unwrap();
    assert_eq!(report.state, RunState::Failed);
    let why = &reasons(&store, &report.run_id, "paid", "failed")[0];
    assert!(why.contains("`id` gives the key"), "{why}");
}
