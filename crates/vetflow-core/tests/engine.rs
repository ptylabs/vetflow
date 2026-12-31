use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{
    Control, Engine, Flow, RunFilter, RunIf, RunState, Store, Task, TaskError, TaskState,
};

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

/// A process can die at any point of a body, and the history has to say that
/// the attempt had started.
#[tokio::test(flavor = "multi_thread")]
async fn an_attempt_is_in_the_history_before_its_body_starts() {
    let store = TempStore::in_file();
    drop(Store::open(&store.0).unwrap());
    // Those that start together are stored together, which gives the first ones time to
    // start too early.
    let mut flow = Flow::new("f").max_parallel(50);
    for i in 0..50 {
        // Open already, since the body has to look as soon as it starts.
        let reader = Mutex::new(rusqlite::Connection::open(&store.0).unwrap());
        flow = flow.task(Task::new(format!("early{i}"), move |ctx| {
            let started = reader.lock().unwrap().query_row(
                "SELECT count(*) FROM transitions WHERE run_id = ?1 AND task = ?2 AND state = 'running'",
                [&ctx.run_id, &ctx.task],
                |row| row.get::<_, i64>(0),
            );
            async move { Ok(json!(started?)) }
        }));
    }
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert!(report.outputs.values().all(|started| *started == json!(1)));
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
async fn a_retry_waits_the_delay_the_task_asks_for() {
    let store = TempStore::new();
    let starts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = starts.clone();
    let flow = Flow::new("f").task(
        Task::new("flaky", move |_| {
            let seen = seen.clone();
            async move {
                let mut starts = seen.lock().unwrap();
                starts.push(std::time::Instant::now());
                if starts.len() == 1 {
                    Err(TaskError::msg("rate limited"))
                } else {
                    Ok(Value::Null)
                }
            }
        })
        .retries(1)
        .retry_delay(Duration::from_millis(600)),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let starts = starts.lock().unwrap();
    assert!(starts[1] - starts[0] >= Duration::from_millis(600));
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
    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let failure = history
        .iter()
        .find(|h| h.task.as_deref() == Some("panics") && h.state == "failed")
        .unwrap();
    assert_eq!(failure.reason.as_deref(), Some("panicked: bug"));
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
        s.request(
            &run,
            Control::CancelDownstream,
            Some("long"),
            "tester",
            None,
        )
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
async fn a_pause_lets_running_tasks_finish_and_frees_the_process_until_resume() {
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
        s.request(&latest_run(&s), Control::Pause, None, "tester", None)
            .unwrap();
    });
    let e = engine(&store);
    let paused = tokio::time::timeout(Duration::from_secs(60), e.run(&flow, json!({})))
        .await
        .expect("a paused run frees the process")
        .unwrap();
    operator.await.unwrap();
    assert_eq!(paused.state, RunState::Paused);
    assert_eq!(paused.tasks["first"], TaskState::Done);
    assert_eq!(paused.tasks["second"], TaskState::Pending);

    // Without a request to resume it, resuming leaves it paused at once.
    let again = tokio::time::timeout(Duration::from_secs(60), e.resume(&flow, &paused.run_id))
        .await
        .expect("a paused run is given back, not held")
        .unwrap();
    assert_eq!(again.state, RunState::Paused);

    let mut s = Store::open(&store.0).unwrap();
    s.request(&paused.run_id, Control::Resume, None, "tester", None)
        .unwrap();
    let done = e.resume(&flow, &paused.run_id).await.unwrap();
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(done.tasks["second"], TaskState::Done);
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

#[tokio::test]
async fn resume_keeps_the_retries_a_task_has_left() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicUsize::new(0));
    // Fails on every call, except that the third one hangs when `hang` is set,
    // which stands for the process dying during that attempt.
    let build = |hang: bool| {
        let calls = calls.clone();
        Flow::new("f").task(
            Task::new("flaky", move |_| {
                let calls = calls.clone();
                async move {
                    let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    if hang && call == 3 {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                    Err(TaskError::msg("upstream is down"))
                }
            })
            .retries(2),
        )
    };

    let e = engine(&store);
    // Dropped once the third attempt has begun, however long the disk takes.
    let third = async {
        while calls.load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let hangs = build(true);
    tokio::select! {
        _ = e.run(&hangs, json!({})) => panic!("the third attempt should still be running"),
        () = third => {}
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    let run = latest_run(&Store::open(&store.0).unwrap());
    let report = e.resume(&build(false), &run).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "two retries were used before the crash, so only the interrupted attempt runs again"
    );
}

/// Most recent run id in a store (ULIDs sort by creation time).
fn latest_run(store: &Store) -> String {
    store.runs(1, RunFilter::default()).unwrap().remove(0).id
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
    let e = engine(&store).lease(Duration::from_millis(600));
    let flow = Flow::new("f").task(Task::new("long", |_| async {
        tokio::time::sleep(Duration::from_millis(2000)).await;
        Ok(Value::Null)
    }));
    let intruder = async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let run = latest_run(&Store::open(&store.0).unwrap());
        e.resume(&flow, &run).await
    };
    let (report, second) = tokio::join!(e.run(&flow, json!({})), intruder);
    assert!(matches!(second, Err(vetflow_core::Error::RunBusy(_))));
    assert_eq!(report.unwrap().state, RunState::Succeeded);
}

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
    s.request(&first.run_id, Control::Retry, Some("flaky"), "tester", None)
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
            let Some(run) = s.runs(1, RunFilter::default()).unwrap().pop() else {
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
        s.request(&run, Control::Retry, Some("flaky"), "tester", None)
            .unwrap();
        requested.notify_one();
    });
    let report = tokio::time::timeout(
        Duration::from_secs(60),
        engine(&store).run(&flow, json!({})),
    )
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
    s.request(&first.run_id, Control::Retry, Some("ok"), "tester", None)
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

/// The test runtime has one thread, so the body blocks inside `ctx.blocking`
/// for several leases while another task must still run and the lease must
/// never lapse.
#[tokio::test]
async fn blocking_work_lets_other_tasks_and_the_lease_carry_on() {
    let store = TempStore::in_file();
    let path = store.0.clone();
    let (signal, wait) = std::sync::mpsc::channel::<()>();
    let wait = Arc::new(std::sync::Mutex::new(Some(wait)));
    let flow = Flow::new("f")
        .task(Task::new("heavy", move |ctx| {
            let (wait, path) = (wait.clone(), path.clone());
            async move {
                let wait = wait.lock().unwrap().take().expect("one attempt");
                let lapsed = ctx
                    .blocking(move || lease_lapsed_until(&path, &wait))
                    .await?;
                assert!(!lapsed, "the lease lapsed while blocking work ran");
                Ok(json!("heavy done"))
            }
        }))
        .task(Task::new("light", move |_| {
            let signal = signal.clone();
            async move {
                tokio::time::sleep(Duration::from_secs(6)).await;
                signal.send(()).unwrap();
                Ok(Value::Null)
            }
        }));
    let report = Engine::new(&store.0)
        .poll_interval(Duration::from_millis(10))
        .lease(Duration::from_secs(2))
        .run(&flow, json!({}))
        .await
        .unwrap();
    assert_eq!(report.state, RunState::Succeeded, "{:?}", report.outputs);
    assert_eq!(report.outputs["heavy"], json!("heavy done"));
}

/// Watches the run's lease until `wait` gets a signal, at most fifteen seconds,
/// and returns whether it was ever found expired.
fn lease_lapsed_until(path: &std::path::Path, wait: &std::sync::mpsc::Receiver<()>) -> bool {
    let conn = rusqlite::Connection::open(path).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut lapsed = false;
    loop {
        if wait.try_recv().is_ok() {
            return lapsed;
        }
        assert!(std::time::Instant::now() < deadline, "no other task ran");
        let lease_until: i64 = conn
            .query_row("SELECT lease_until FROM active_runs", [], |row| row.get(0))
            .unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        lapsed |= lease_until < now;
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[tokio::test]
async fn an_output_can_be_changed_before_it_is_stored() {
    let store = TempStore::new();
    let doubled = |output: Value| async move {
        let n = output
            .as_i64()
            .ok_or_else(|| TaskError::msg("not a number"))?;
        Ok(json!(n * 2))
    };
    let flow = Flow::new("f")
        .task(Task::new("a", |_| async { Ok(json!(21)) }).map_output(doubled))
        .task(Task::new("b", |_| async { Ok(json!("x")) }).map_output(doubled));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["a"], json!(42));
    assert_eq!(report.tasks["b"], TaskState::Failed);
}

#[tokio::test]
async fn blocking_work_hears_that_its_time_ran_out() {
    let store = TempStore::new();
    let (tell, told) = std::sync::mpsc::channel();
    let flow = Flow::new("f").task(
        Task::new("long", move |ctx| {
            let tell = tell.clone();
            async move {
                let cancel = ctx.cancel.clone();
                let work = move || {
                    let limit = Instant::now() + Duration::from_secs(10);
                    while !cancel.is_cancelled() && Instant::now() < limit {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    tell.send(cancel.is_cancelled()).unwrap();
                };
                ctx.blocking(work).await?;
                Ok(Value::Null)
            }
        })
        .timeout(Duration::from_millis(50)),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(told.recv(), Ok(true), "the work never heard of the timeout");
}

#[tokio::test]
async fn a_panic_in_blocking_work_fails_the_task_with_its_message() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(Task::new("boom", |ctx| async move {
        ctx.blocking(|| -> i64 { panic!("bad row 7") }).await?;
        Ok(Value::Null)
    }));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let s = Store::open(&store.0).unwrap();
    let history = s.history(&report.run_id).unwrap();
    let failure = history
        .iter()
        .find(|h| h.task.as_deref() == Some("boom") && h.state == "failed")
        .unwrap();
    assert_eq!(
        failure.reason.as_deref(),
        Some("blocking work panicked: bad row 7")
    );
}

fn reports_failures(name: &str, after: &str, rule: RunIf) -> Task {
    Task::new(name, |ctx| async move { Ok(json!(ctx.failures)) })
        .after([after])
        .run_if(rule)
}

fn fails(name: &str) -> Task {
    Task::new(name, |_| async {
        Err::<Value, _>(TaskError::msg("disk full"))
    })
}

#[tokio::test]
async fn all_done_runs_after_a_failure_and_the_run_still_fails() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(fails("load"))
        .task(reports_failures("cleanup", "load", RunIf::AllDone))
        .task(reports_failures("normal", "load", RunIf::AllSucceeded));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(report.tasks["cleanup"], TaskState::Done);
    assert_eq!(report.tasks["normal"], TaskState::Skipped);
    assert_eq!(
        report.outputs["cleanup"],
        json!({ "load": "failed: disk full" })
    );
}

#[tokio::test]
async fn all_done_and_any_failed_when_everything_succeeds() {
    let store = TempStore::new();
    let ok = Task::new("load", |_| async { Ok(json!(1)) });
    let flow = Flow::new("f")
        .task(ok)
        .task(reports_failures("cleanup", "load", RunIf::AllDone))
        .task(reports_failures("alert", "load", RunIf::AnyFailed));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["cleanup"], json!({}));
    assert_eq!(report.tasks["alert"], TaskState::Skipped);
    let s = Store::open(&store.0).unwrap();
    let skipped = s
        .history(&report.run_id)
        .unwrap()
        .into_iter()
        .rfind(|h| h.task.as_deref() == Some("alert"))
        .unwrap();
    assert_eq!(
        skipped.reason.as_deref(),
        Some("every dependency succeeded")
    );
}

#[tokio::test]
async fn any_failed_sees_a_skipped_dependency_and_why() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(fails("extract"))
        .task(Task::new("load", |_| async { Ok(json!(1)) }).after(["extract"]))
        .task(reports_failures("alert", "load", RunIf::AnyFailed));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(
        report.outputs["alert"],
        json!({ "load": "skipped: needs `extract`, which is failed" })
    );
}

#[tokio::test]
async fn all_done_runs_after_a_cancelled_dependency() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(Task::new("long", |_| async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(Value::Null)
        }))
        .task(reports_failures("cleanup", "long", RunIf::AllDone));
    let path = store.0.clone();
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut s = Store::open(&path).unwrap();
        let run = latest_run(&s);
        s.request(&run, Control::Cancel, Some("long"), "tester", None)
            .unwrap();
    });
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    canceller.await.unwrap();
    assert_eq!(report.state, RunState::Cancelled);
    assert_eq!(report.tasks["cleanup"], TaskState::Done);
    let failures = &report.outputs["cleanup"]["long"];
    assert!(
        failures.as_str().unwrap().starts_with("cancelled"),
        "{failures}"
    );
}

#[tokio::test]
async fn retry_runs_the_tasks_with_a_rule_again() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(fails_once("load"))
        .task(reports_failures("cleanup", "load", RunIf::AllDone))
        .task(reports_failures("alert", "load", RunIf::AnyFailed));
    let e = engine(&store);
    let first = e.run(&flow, json!({})).await.unwrap();
    assert_eq!(first.tasks["alert"], TaskState::Done);

    let mut s = Store::open(&store.0).unwrap();
    s.request(&first.run_id, Control::Retry, Some("load"), "tester", None)
        .unwrap();
    let report = e.resume(&flow, &first.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(
        report.outputs["cleanup"],
        json!({}),
        "ran again, nothing failed"
    );
    assert_eq!(report.tasks["alert"], TaskState::Skipped);
}

#[tokio::test]
async fn a_retry_waits_what_the_error_asks_for_in_place_of_its_own_delay() {
    let store = TempStore::new();
    let asked = Duration::from_millis(300);
    let flow = Flow::new("polite").task(
        Task::new("ask", move |ctx| async move {
            match ctx.attempt {
                1 => Err(TaskError::retry_after("too many requests", asked)),
                _ => Ok(json!("answer")),
            }
        })
        .retries(1)
        .retry_delay(Duration::from_secs(60)),
    );
    let started = std::time::Instant::now();
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let took = started.elapsed();
    assert!(took >= asked && took < Duration::from_secs(10), "{took:?}");
}

#[tokio::test]
async fn a_fatal_error_skips_the_retries_left() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let flow = Flow::new("f").task(
        Task::new("doomed", move |_| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Err::<Value, _>(TaskError::fatal("bad configuration"))
            }
        })
        .retries(3),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(report.tasks["doomed"], TaskState::Failed);
}

#[tokio::test]
async fn a_large_output_succeeds_with_a_note_in_the_history() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(Task::new("big", |_| async {
            Ok(json!("x".repeat(2 * 1024 * 1024)))
        }))
        .task(Task::new("small", |_| async { Ok(json!("x")) }));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let s = Store::open(&store.0).unwrap();
    let done_reason = |task: &str| {
        s.history(&report.run_id)
            .unwrap()
            .into_iter()
            .rfind(|h| h.task.as_deref() == Some(task))
            .unwrap()
            .reason
    };
    let note = done_reason("big").expect("a note on the large output");
    assert!(note.starts_with("large output of 2.0 MB"), "{note}");
    assert_eq!(done_reason("small"), None);
}

#[tokio::test]
async fn an_attempt_that_fails_while_it_is_cancelled_is_not_tried_again() {
    // Which of the two the engine hears of first is a matter of luck.
    for round in 0..30 {
        let store = TempStore::new();
        let path = store.0.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let flow = Flow::new("f").task(
            Task::new("stubborn", move |ctx| {
                let (path, seen) = (path.clone(), seen.clone());
                async move {
                    if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                        let mut s = Store::open(&path).unwrap();
                        s.request(&ctx.run_id, Control::Cancel, None, "tester", None)
                            .unwrap();
                    }
                    Err(TaskError::msg("it fails"))
                }
            })
            .retries(3)
            .retry_delay(Duration::from_millis(1)),
        );
        let report = engine(&store).run(&flow, json!({})).await.unwrap();
        assert_eq!(report.state, RunState::Cancelled);
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "round {round}");
    }
}
