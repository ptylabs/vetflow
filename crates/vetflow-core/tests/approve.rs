//! People in the loop: tasks that wait for a person to approve or reject
//! their output, and runs that stop while they wait.

mod common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::TempStore;
use serde_json::json;
use vetflow_core::{
    CancellationToken, Control, Daemon, Engine, Flow, OnReject, RunFilter, RunState, Schedule,
    Store, Task, TaskState, Verdict,
};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// A task that returns its attempt number and remembers the feedback each
/// attempt was given.
fn draft(seen: &Arc<Mutex<Vec<Vec<String>>>>) -> Task {
    let seen = Arc::clone(seen);
    Task::new("draft", move |ctx| {
        seen.lock().unwrap().push(ctx.feedback.clone());
        async move { Ok(json!(ctx.attempt)) }
    })
}

fn publish() -> Task {
    Task::new(
        "publish",
        |ctx| async move { Ok(ctx.inputs["draft"].clone()) },
    )
    .after(["draft"])
}

fn decide(store: &TempStore, run: &str, action: Control, who: &str, reason: Option<&str>) {
    Store::open(&store.0)
        .unwrap()
        .request(run, action, Some("draft"), who, reason)
        .unwrap();
}

/// The run's own transitions, without those of its tasks.
fn run_states(store: &TempStore, run: &str) -> Vec<String> {
    Store::open(&store.0)
        .unwrap()
        .history(run)
        .unwrap()
        .into_iter()
        .filter(|entry| entry.task.is_none())
        .map(|entry| entry.state)
        .collect()
}

#[tokio::test]
async fn a_run_waits_at_a_gate_and_goes_on_once_a_person_approves() {
    let store = TempStore::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let flow = Flow::new("f")
        .task(draft(&seen).approve("ops"))
        .task(publish());

    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(first.state, RunState::Waiting);
    assert_eq!(first.tasks["draft"], TaskState::Waiting);
    assert_eq!(first.tasks["publish"], TaskState::Pending);
    let run = first.run_id;

    // A restart with no decision yet leaves the run as it was.
    let again = engine(&store).resume(&flow, &run).await.unwrap();
    assert_eq!(again.state, RunState::Waiting);
    assert_eq!(run_states(&store, &run), ["running", "waiting"]);

    decide(&store, &run, Control::Approve, "alice", None);
    let last = engine(&store).resume(&flow, &run).await.unwrap();
    assert_eq!(last.state, RunState::Succeeded);
    assert_eq!(last.tasks["draft"], TaskState::Verified);
    assert_eq!(last.outputs["publish"], json!(1));
    assert_eq!(seen.lock().unwrap().len(), 1, "the body ran once");

    let s = Store::open(&store.0).unwrap();
    let approved = s
        .history(&run)
        .unwrap()
        .into_iter()
        .find(|entry| entry.state == "verified")
        .unwrap();
    assert_eq!(approved.actor, "user:alice");
    let verdicts = s.verdicts(&run).unwrap();
    assert_eq!(verdicts.len(), 1);
    assert_eq!(
        (verdicts[0].verifier.as_str(), verdicts[0].passed),
        ("user:alice", true)
    );
}

#[tokio::test]
async fn a_person_who_rejects_sends_the_reason_back_under_repair() {
    let store = TempStore::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let flow = Flow::new("f").task(
        draft(&seen)
            .approve("editors")
            .on_reject(OnReject::Repair(1)),
    );
    let run = engine(&store).run(&flow, json!({})).await.unwrap().run_id;

    decide(&store, &run, Control::Reject, "bob", Some("too long"));
    let second = engine(&store).resume(&flow, &run).await.unwrap();
    assert_eq!(second.state, RunState::Waiting);
    assert_eq!(
        seen.lock().unwrap()[1],
        ["user:bob: too long"],
        "the second attempt sees the reason"
    );

    // The one repair is used, also after a restart, so the next rejection
    // fails the task.
    decide(&store, &run, Control::Reject, "bob", Some("still too long"));
    let last = engine(&store).resume(&flow, &run).await.unwrap();
    assert_eq!(last.state, RunState::Failed);
    assert_eq!(last.tasks["draft"], TaskState::Failed);
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn escalate_leaves_a_rejected_output_to_a_person() {
    let store = TempStore::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let flow = Flow::new("f").task(
        draft(&seen)
            .verify("never", |_| async {
                Ok(Verdict::Reject("not sure".into()))
            })
            .on_reject(OnReject::Escalate),
    );

    let approved = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(approved.state, RunState::Waiting);
    let history = Store::open(&store.0)
        .unwrap()
        .history(&approved.run_id)
        .unwrap();
    let waiting = history.iter().find(|e| e.state == "waiting").unwrap();
    assert_eq!(
        waiting.reason.as_deref(),
        Some("rejected by `never`: not sure")
    );
    decide(&store, &approved.run_id, Control::Approve, "alice", None);
    let report = engine(&store)
        .resume(&flow, &approved.run_id)
        .await
        .unwrap();
    assert_eq!(report.tasks["draft"], TaskState::Verified);

    // Escalating the person's own rejection would ask them again, so it fails.
    let rejected = engine(&store).run(&flow, json!({})).await.unwrap().run_id;
    decide(&store, &rejected, Control::Reject, "alice", Some("wrong"));
    let report = engine(&store).resume(&flow, &rejected).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(
        seen.lock().unwrap().len(),
        2,
        "no attempt after the rejection"
    );
}

#[tokio::test]
async fn an_approved_output_is_reused_by_the_cache_without_asking_again() {
    let store = TempStore::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let flow = Flow::new("f").task(draft(&seen).cache(true).approve("ops"));
    let run = engine(&store).run(&flow, json!({})).await.unwrap().run_id;
    decide(&store, &run, Control::Approve, "alice", None);
    engine(&store).resume(&flow, &run).await.unwrap();

    let second = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(second.state, RunState::Succeeded);
    assert_eq!(second.tasks["draft"], TaskState::Verified);

    // Someone else's approval does not count.
    let other = Flow::new("f").task(draft(&seen).cache(true).approve("legal"));
    let third = engine(&store).run(&other, json!({})).await.unwrap();
    assert_eq!(third.state, RunState::Waiting);
}

#[tokio::test]
async fn cancelling_a_waiting_run_cancels_the_waiting_task() {
    let store = TempStore::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let flow = Flow::new("f").task(draft(&seen).approve("ops"));
    let run = engine(&store).run(&flow, json!({})).await.unwrap().run_id;
    Store::open(&store.0)
        .unwrap()
        .request(&run, Control::Cancel, None, "alice", None)
        .unwrap();
    let report = engine(&store).resume(&flow, &run).await.unwrap();
    assert_eq!(report.state, RunState::Cancelled);
    assert_eq!(report.tasks["draft"], TaskState::Cancelled);
}

#[tokio::test]
async fn other_tasks_go_on_while_one_waits() {
    let store = TempStore::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let slow_runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&slow_runs);
    let flow = Flow::new("f")
        .task(draft(&seen).approve("ops"))
        .task(Task::new("slow", move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok(json!("slow"))
            }
        }));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);
    assert_eq!(report.tasks["slow"], TaskState::Done);
    assert_eq!(slow_runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_daemon_leaves_a_waiting_run_alone_until_a_decision_arrives() {
    let store = TempStore::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let flow = Flow::new("f").task(draft(&seen).approve("ops"));
    let run = engine(&store).run(&flow, json!({})).await.unwrap().run_id;

    let shutdown = CancellationToken::new();
    let daemon = tokio::spawn(
        Daemon::new(engine(&store))
            .tick(Duration::from_millis(10))
            .flow(flow, [])
            .run(shutdown.clone()),
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        run_states(&store, &run),
        ["running", "waiting"],
        "the daemon did not pick the run up again and again"
    );

    decide(&store, &run, Control::Approve, "alice", None);
    let s = Store::open(&store.0).unwrap();
    for _ in 0..500 {
        if s.run_state(&run).unwrap() == Some(RunState::Succeeded) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(s.run_state(&run).unwrap(), Some(RunState::Succeeded));
    shutdown.cancel();
    daemon.await.unwrap().unwrap();
}

/// A task that sleeps for `ms` milliseconds, so the run has something going
/// on while another task waits.
fn slow(ms: u64) -> Task {
    Task::new("slow", move |_| async move {
        tokio::time::sleep(Duration::from_millis(ms)).await;
        Ok(json!(ms))
    })
}

#[tokio::test]
async fn a_paused_run_whose_task_waits_stays_open_and_paused() {
    let store = TempStore::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let flow = Flow::new("f")
        .task(draft(&seen).approve("ops"))
        .task(publish())
        .task(slow(300));
    let path = store.0.clone();
    let operator = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut s = Store::open(&path).unwrap();
        let run = s.runs(1, RunFilter::default()).unwrap().remove(0).id;
        s.request(&run, Control::Pause, None, "ops", None).unwrap();
    });
    let running = engine(&store);
    let paused = tokio::time::timeout(Duration::from_secs(60), running.run(&flow, json!({})))
        .await
        .expect("a paused run frees the process")
        .unwrap();
    operator.await.unwrap();
    assert_eq!(paused.state, RunState::Paused);
    assert_eq!(paused.tasks["draft"], TaskState::Waiting);
    assert_eq!(paused.tasks["slow"], TaskState::Done);

    // A decision still applies while paused, but `publish` only starts
    // once someone resumes the run.
    decide(&store, &paused.run_id, Control::Approve, "alice", None);
    let still = engine(&store).resume(&flow, &paused.run_id).await.unwrap();
    assert_eq!(still.state, RunState::Paused);
    assert_eq!(still.tasks["draft"], TaskState::Verified);
    assert_eq!(still.tasks["publish"], TaskState::Pending);
    Store::open(&store.0)
        .unwrap()
        .request(&paused.run_id, Control::Resume, None, "ops", None)
        .unwrap();
    let done = engine(&store).resume(&flow, &paused.run_id).await.unwrap();
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(done.outputs["publish"], json!(1));
}

#[tokio::test]
async fn a_shutdown_while_a_task_waits_leaves_the_run_waiting() {
    let store = TempStore::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let flow = Flow::new("f")
        .task(draft(&seen).approve("ops"))
        .task(slow(300));
    let every_second = Schedule::cron("* * * * * *", "UTC").unwrap();
    let shutdown = CancellationToken::new();
    let daemon = tokio::spawn(
        Daemon::new(engine(&store))
            .tick(Duration::from_millis(10))
            .grace(Duration::from_secs(5))
            .flow(flow, [every_second])
            .run(shutdown.clone()),
    );
    let s = Store::open(&store.0).unwrap();
    let mut run = None;
    for _ in 0..300 {
        run = s.runs(1, RunFilter::default()).unwrap().pop().map(|r| r.id);
        if let Some(id) = &run {
            let states = s.task_states(id).unwrap();
            let waits = states
                .iter()
                .any(|t| t.task == "draft" && t.state == TaskState::Waiting);
            if waits {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let run = run.expect("the daemon started a run");
    // `slow` is still running, and finishes within the grace period.
    shutdown.cancel();
    daemon.await.unwrap().unwrap();

    assert_eq!(s.run_state(&run).unwrap(), Some(RunState::Waiting));
    let states = s.task_states(&run).unwrap();
    let draft = states.iter().find(|t| t.task == "draft").unwrap();
    assert_eq!(draft.state, TaskState::Waiting);
}

#[tokio::test]
async fn a_decision_counts_only_for_the_output_it_is_about() {
    let store = TempStore::in_file();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let flow = Flow::new("f").task(draft(&seen).approve("ops"));
    let run = engine(&store).run(&flow, json!({})).await.unwrap().run_id;

    decide(&store, &run, Control::Approve, "ana", None);
    let conn = rusqlite::Connection::open(&store.0).unwrap();
    let about = |output: &str| {
        let change = format!("UPDATE controls SET applied_at = NULL, output = {output}");
        conn.execute(&change, []).unwrap();
    };
    let right: String = conn
        .query_row("SELECT output FROM controls", [], |r| r.get(0))
        .unwrap();
    for other in ["'another'", "NULL"] {
        about(other);
        let report = engine(&store).resume(&flow, &run).await.unwrap();
        assert_eq!(report.state, RunState::Waiting, "{other}");
    }
    about(&format!("'{right}'"));
    let report = engine(&store).resume(&flow, &run).await.unwrap();
    assert_eq!(report.tasks["draft"], TaskState::Verified);
}
