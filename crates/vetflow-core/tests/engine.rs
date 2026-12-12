//! End-to-end behaviour of the engine against a real SQLite file.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{Control, Engine, Flow, RunState, Store, Task, TaskError, TaskState};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

#[tokio::test]
async fn runs_dependencies_in_order_and_passes_outputs() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(Task::new("a", |_| async { Ok(json!(2)) }))
        .task(Task::new("b", |_| async { Ok(json!(3)) }))
        .task(
            Task::new("mul", |ctx| async move {
                let (a, b): (i64, i64) = (ctx.input("a")?, ctx.input("b")?);
                Ok(json!(a * b))
            })
            .after(["a", "b"]),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["mul"], json!(6));
}

#[tokio::test]
async fn respects_max_parallel() {
    let store = TempStore::new();
    let live = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut flow = Flow::new("f").max_parallel(2);
    for i in 0..6 {
        let (live, peak) = (live.clone(), peak.clone());
        flow = flow.task(Task::new(format!("t{i}"), move |_| {
            let (live, peak) = (live.clone(), peak.clone());
            async move {
                let now = live.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(30)).await;
                live.fetch_sub(1, Ordering::SeqCst);
                Ok(Value::Null)
            }
        }));
    }
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(peak.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn retries_then_fails_and_skips_dependants() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let flow = Flow::new("f")
        .task(
            Task::new("flaky", move |_| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Err::<Value, _>(TaskError::msg("boom"))
                }
            })
            .retries(2),
        )
        .task(Task::new("next", |_| async { Ok(Value::Null) }).after(["flaky"]))
        .task(Task::new("last", |_| async { Ok(Value::Null) }).after(["next"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(report.tasks["flaky"], TaskState::Failed);
    assert_eq!(report.tasks["next"], TaskState::Skipped);
    assert_eq!(report.tasks["last"], TaskState::Skipped);
}

#[tokio::test]
async fn timeout_and_panic_fail_the_task() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(
            Task::new("slow", |_| async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(Value::Null)
            })
            .timeout(Duration::from_millis(20)),
        )
        .task(Task::new("panics", |_| async { panic!("bug") }));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["slow"], TaskState::Failed);
    assert_eq!(report.tasks["panics"], TaskState::Failed);
}

#[tokio::test]
async fn cache_skips_execution_on_second_run() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let flow = Flow::new("f").task(
        Task::new("expensive", move |ctx| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(json!(ctx.params["n"].as_i64().unwrap_or(0) * 10))
            }
        })
        .cache(true),
    );
    let e = engine(&store);
    let first = e.run(&flow, json!({ "n": 4 })).await.unwrap();
    let second = e.run(&flow, json!({ "n": 4 })).await.unwrap();
    let other = e.run(&flow, json!({ "n": 5 })).await.unwrap();
    assert_eq!(first.outputs["expensive"], json!(40));
    assert_eq!(second.outputs["expensive"], json!(40));
    assert_eq!(other.outputs["expensive"], json!(50));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "same params must hit the cache"
    );
}

#[tokio::test]
async fn cancel_downstream_stops_a_running_task_and_its_branch() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(Task::new("long", |_| async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(Value::Null)
        }))
        .task(Task::new("after", |_| async { Ok(Value::Null) }).after(["long"]))
        .task(Task::new("independent", |_| async { Ok(Value::Null) }));
    let e = engine(&store);
    let path = store.0.clone();
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut s = Store::open(&path).unwrap();
        let run = latest_run(&s);
        s.request(&run, Control::CancelDownstream, Some("long"), "tester")
            .unwrap();
    });
    let report = e.run(&flow, json!({})).await.unwrap();
    canceller.await.unwrap();
    assert_eq!(report.tasks["long"], TaskState::Cancelled);
    assert_eq!(report.tasks["after"], TaskState::Cancelled);
    assert_eq!(report.tasks["independent"], TaskState::Done);
    assert_eq!(report.state, RunState::Cancelled);
}

#[tokio::test]
async fn pause_holds_new_tasks_until_resume() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(Task::new("first", |_| async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            Ok(Value::Null)
        }))
        .task(Task::new("second", |_| async { Ok(Value::Null) }).after(["first"]));
    let path = store.0.clone();
    let operator = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut s = Store::open(&path).unwrap();
        let run = latest_run(&s);
        s.request(&run, Control::Pause, None, "tester").unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        // `first` finished during the pause; `second` must not have started.
        // Resume before asserting, so a failed check cannot leave the run
        // paused forever.
        let states = s.task_states(&run).unwrap();
        let run_state = s.run_state(&run).unwrap();
        s.request(&run, Control::Resume, None, "tester").unwrap();
        let second = states.iter().find(|t| t.task == "second").unwrap();
        assert_eq!(second.state, TaskState::Pending, "{states:?}");
        assert_eq!(run_state, Some(RunState::Paused));
    });
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    operator.await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
}

#[tokio::test]
async fn resume_continues_an_interrupted_run_without_repeating_done_tasks() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let build = |hang: bool| {
        let counter = calls.clone();
        Flow::new("f")
            .task(Task::new("done-before-crash", move |_| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(json!("kept"))
                }
            }))
            .task(
                Task::new("interrupted", move |ctx| async move {
                    if hang {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                    let kept: String = ctx.input("done-before-crash")?;
                    Ok(json!(format!("{kept}+resumed")))
                })
                .after(["done-before-crash"]),
            )
    };

    // Simulate a crash: drop the run future while `interrupted` is running.
    let e = engine(&store);
    let crashing = build(true);
    let crashed =
        tokio::time::timeout(Duration::from_millis(200), e.run(&crashing, json!({}))).await;
    assert!(crashed.is_err(), "the run should still be in progress");

    let s = Store::open(&store.0).unwrap();
    let run = latest_run(&s);
    let report = e.resume(&build(false), &run).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["interrupted"], json!("kept+resumed"));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "done tasks must not run again"
    );

    let snap = s.task_states(&run).unwrap();
    let interrupted = snap.iter().find(|t| t.task == "interrupted").unwrap();
    assert_eq!(interrupted.attempt, 2, "resume starts a new attempt");
    assert!(matches!(
        e.resume(&build(false), &run).await,
        Err(vetflow_core::Error::RunFinished(..))
    ));
}

/// Most recent run id in a store (ULIDs sort by creation time).
fn latest_run(store: &Store) -> String {
    store.runs(1, None).unwrap().remove(0).id
}

#[tokio::test]
async fn a_run_in_progress_cannot_be_executed_twice() {
    let store = TempStore::new();
    let e = engine(&store);
    let flow = Flow::new("f").task(Task::new("slow", |_| async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        Ok(Value::Null)
    }));
    let intruder = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let run = latest_run(&Store::open(&store.0).unwrap());
        e.resume(&flow, &run).await
    };
    let (report, second) = tokio::join!(e.run(&flow, json!({})), intruder);
    assert!(matches!(second, Err(vetflow_core::Error::RunBusy(_))));
    assert_eq!(report.unwrap().state, RunState::Succeeded);
}

#[tokio::test]
async fn the_lease_is_renewed_while_a_long_task_runs() {
    let store = TempStore::new();
    let e = engine(&store).lease(Duration::from_millis(150));
    let flow = Flow::new("f").task(Task::new("long", |_| async {
        tokio::time::sleep(Duration::from_millis(600)).await;
        Ok(Value::Null)
    }));
    let intruder = async {
        tokio::time::sleep(Duration::from_millis(450)).await;
        let run = latest_run(&Store::open(&store.0).unwrap());
        e.resume(&flow, &run).await
    };
    let (report, second) = tokio::join!(e.run(&flow, json!({})), intruder);
    assert!(matches!(second, Err(vetflow_core::Error::RunBusy(_))));
    assert_eq!(report.unwrap().state, RunState::Succeeded);
}

/// Fails on its first attempt and succeeds afterwards.
fn fails_once(name: &str) -> Task {
    Task::new(name, |ctx| async move {
        if ctx.attempt == 1 {
            return Err(TaskError::msg("first try fails"));
        }
        Ok(json!(ctx.attempt))
    })
}

#[tokio::test]
async fn retry_reopens_a_failed_run_and_runs_what_was_skipped() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(fails_once("flaky"))
        .task(Task::new("after", |_| async { Ok(json!("ran")) }).after(["flaky"]));
    let e = engine(&store);
    let first = e.run(&flow, json!({})).await.unwrap();
    assert_eq!(first.state, RunState::Failed);
    assert_eq!(first.tasks["after"], TaskState::Skipped);

    let mut s = Store::open(&store.0).unwrap();
    s.request(&first.run_id, Control::Retry, Some("flaky"), "tester")
        .unwrap();
    assert_eq!(s.run_state(&first.run_id).unwrap(), Some(RunState::Running));

    let report = e.resume(&flow, &first.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(
        report.outputs["flaky"],
        json!(2),
        "attempts continue from 1"
    );
    assert_eq!(report.outputs["after"], json!("ran"));
    let retried = s
        .history(&first.run_id)
        .unwrap()
        .into_iter()
        .find(|h| h.reason.as_deref() == Some("retried"))
        .expect("the retry is in the history");
    assert_eq!(retried.task.as_deref(), Some("flaky"));
    assert_eq!(retried.actor, "user:tester");
}

#[tokio::test]
async fn retry_applies_while_the_run_is_still_going() {
    let store = TempStore::new();
    // `slow` keeps the run open until the retry has been requested.
    let requested = Arc::new(tokio::sync::Notify::new());
    let release = Arc::clone(&requested);
    let flow = Flow::new("f")
        .task(fails_once("flaky"))
        .task(Task::new("slow", move |_| {
            let release = Arc::clone(&release);
            async move {
                release.notified().await;
                Ok(Value::Null)
            }
        }));
    let path = store.0.clone();
    let operator = tokio::spawn(async move {
        let mut s = Store::open(&path).unwrap();
        let run = loop {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let Some(run) = s.runs(1, None).unwrap().pop() else {
                continue;
            };
            let states = s.task_states(&run.id).unwrap();
            if states
                .iter()
                .any(|t| t.task == "flaky" && t.state == TaskState::Failed)
            {
                break run.id;
            }
        };
        s.request(&run, Control::Retry, Some("flaky"), "tester")
            .unwrap();
        requested.notify_one();
    });
    let report = tokio::time::timeout(Duration::from_secs(5), engine(&store).run(&flow, json!({})))
        .await
        .expect("the run finishes");
    operator.await.unwrap();
    let report = report.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["flaky"], json!(2));
}

#[tokio::test]
async fn retry_leaves_a_task_that_did_not_fail_alone() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(Task::new("ok", |_| async { Ok(json!(1)) }));
    let e = engine(&store);
    let first = e.run(&flow, json!({})).await.unwrap();
    let mut s = Store::open(&store.0).unwrap();
    s.request(&first.run_id, Control::Retry, Some("ok"), "tester")
        .unwrap();
    let report = e.resume(&flow, &first.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let attempts: Vec<u32> = s
        .history(&first.run_id)
        .unwrap()
        .iter()
        .filter(|h| h.task.as_deref() == Some("ok"))
        .map(|h| h.attempt)
        .collect();
    assert_eq!(
        attempts,
        vec![0, 1, 1],
        "pending, running, done and nothing more"
    );
}
