//! Tasks that run only under some condition: an output that changed, a test
//! on the inputs, or the first of several tasks to succeed.

mod common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::TempStore;
use serde_json::{Value, json};
use tokio::sync::Notify;
use vetflow_core::{
    Control, Engine, Event, Flow, Map, RunFilter, RunIf, RunReport, RunState, Spawned, Store, Task,
    TaskError, TaskState, Verdict,
};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// Returns what `value` holds when it runs, and fails when that is `null`.
fn source(name: &str, value: &Arc<Mutex<Value>>) -> Task {
    let value = Arc::clone(value);
    Task::new(name, move |_| {
        let value = value.lock().unwrap().clone();
        async move {
            if value.is_null() {
                return Err(TaskError::msg("no answer"));
            }
            Ok(value)
        }
    })
}

fn holding(value: Value) -> Arc<Mutex<Value>> {
    Arc::new(Mutex::new(value))
}

/// Returns its inputs.
fn echo(name: &str) -> Task {
    Task::new(name, |ctx| async move { Ok(json!(ctx.inputs)) })
}

fn reason(store: &TempStore, run_id: &str, task: &str) -> String {
    let history = Store::open(&store.0).unwrap().history(run_id).unwrap();
    history
        .into_iter()
        .rev()
        .find(|entry| entry.task.as_deref() == Some(task))
        .and_then(|entry| entry.reason)
        .unwrap_or_default()
}

fn request(store: &TempStore, run_id: &str, action: Control, task: &str) {
    Store::open(&store.0)
        .unwrap()
        .request(run_id, action, Some(task), "ana", None)
        .unwrap();
}

fn last_run(store: &TempStore) -> Option<String> {
    let open = Store::open(&store.0).ok()?;
    let runs = open.runs(1, RunFilter::default()).ok()?;
    Some(runs.first()?.id.clone())
}

fn has_rows(task: Task) -> Task {
    task.after(["extract"]).when("has_rows", |inputs, _| {
        Ok(inputs["extract"]
            .as_array()
            .is_some_and(|rows| !rows.is_empty()))
    })
}

#[tokio::test]
async fn a_false_condition_skips_the_task_and_what_depends_on_it() {
    let store = TempStore::new();
    let rows = holding(json!([]));
    let flow = Flow::new("f")
        .task(source("extract", &rows))
        .task(has_rows(echo("load")))
        .task(echo("report").after(["load"]))
        .task(echo("other").after(["extract"]));
    let empty = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(empty.state, RunState::Succeeded);
    assert_eq!(empty.tasks["load"], TaskState::Skipped);
    assert_eq!(empty.tasks["report"], TaskState::Skipped);
    assert_eq!(empty.tasks["other"], TaskState::Done);
    assert_eq!(reason(&store, &empty.run_id, "load"), "`has_rows` is false");

    *rows.lock().unwrap() = json!([1]);
    let full = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(full.tasks["report"], TaskState::Done);
}

#[tokio::test]
async fn every_condition_has_to_hold() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(source("extract", &holding(json!([1]))))
        .task(has_rows(echo("load")).when("many", |inputs, _| {
            Ok(inputs["extract"]
                .as_array()
                .is_some_and(|rows| rows.len() > 5))
        }));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["load"], TaskState::Skipped);
    assert_eq!(reason(&store, &report.run_id, "load"), "`many` is false");
}

/// Inside another flow they are the params of the inner one.
#[tokio::test]
async fn a_condition_reads_the_params_of_its_run() {
    let store = TempStore::new();
    let shop = |city: &'static str| {
        let load = echo("load").when("in Lugo", |_, params| Ok(params["city"] == "Lugo"));
        let report = Task::flow("report", Flow::new("shop").task(load), "load")
            .params(move |_, _| Ok(json!({ "city": city })));
        Flow::new("f").task(report)
    };
    for (city, state) in [("Lugo", TaskState::Done), ("Vigo", TaskState::Skipped)] {
        let report = engine(&store)
            .run(&shop(city), json!({"city": "Ourense"}))
            .await
            .unwrap();
        assert_eq!(report.tasks["report/load"], state, "{city}");
    }
}

#[tokio::test]
async fn an_error_or_a_panic_in_a_condition_fails_the_task() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(echo("error").when("asks", |_, _| Err(TaskError::msg("no idea"))))
        .task(echo("panic").when("breaks", |inputs, _| Ok(inputs["missing"].is_null())))
        .task(echo("after").after(["error"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let why = reason(&store, &report.run_id, "error");
    assert_eq!(why, "condition `asks`: no idea");
    let why = reason(&store, &report.run_id, "panic");
    assert!(why.starts_with("condition `breaks`: panicked"), "{why}");
    assert_eq!(report.tasks["after"], TaskState::Skipped);
}

/// The condition is part of the way into the task, so an attempt that fails
/// does not ask it again.
#[tokio::test]
async fn a_condition_is_asked_once_and_not_on_each_attempt() {
    let store = TempStore::new();
    let asked = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&asked);
    let flaky = Task::new("load", |ctx| async move {
        if ctx.attempt < 3 {
            return Err(TaskError::msg("not yet"));
        }
        Ok(Value::Null)
    });
    let flow = Flow::new("f").task(
        flaky
            .retries(5)
            .retry_delay(Duration::ZERO)
            .when("first time", move |_, _| {
                Ok(counter.fetch_add(1, Ordering::Relaxed) == 0)
            }),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(asked.load(Ordering::Relaxed), 1);
}

/// The process dies while the task runs. The condition is not true any more
/// when the run is resumed, and the task runs all the same.
#[tokio::test]
async fn a_resumed_run_takes_the_branch_it_had_taken() {
    let store = TempStore::new();
    let asked = Arc::new(AtomicU32::new(0));
    let started = Arc::new(Notify::new());
    let flow = |hang: bool| {
        let (asked, started) = (Arc::clone(&asked), Arc::clone(&started));
        let load = Task::new("load", move |_| {
            let started = Arc::clone(&started);
            async move {
                started.notify_one();
                if hang {
                    std::future::pending::<()>().await;
                }
                Ok(json!("loaded"))
            }
        });
        Flow::new("f").task(load.when("first time", move |_, _| {
            Ok(asked.fetch_add(1, Ordering::Relaxed) == 0)
        }))
    };
    let engine = engine(&store);
    let first = flow(true);
    tokio::select! {
        _ = engine.run(&first, json!({})) => panic!("it never ends"),
        () = started.notified() => {}
    }
    // The transition to `running` goes in right after the body starts.
    let run_id = last_run(&store).unwrap();
    let report = engine.resume(&flow(false), &run_id).await.unwrap();
    assert_eq!(report.outputs["load"], json!("loaded"));
}

#[tokio::test]
async fn a_condition_combines_with_run_if_and_is_asked_again_after_a_retry() {
    let store = TempStore::new();
    let answer = holding(Value::Null);
    let flow = Flow::new("f").task(source("extract", &answer)).task(
        echo("alert")
            .after(["extract"])
            .run_if(RunIf::AllDone)
            .when("nothing came", |inputs, _| Ok(inputs["extract"].is_null())),
    );
    let failed = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(failed.tasks["alert"], TaskState::Done);

    *answer.lock().unwrap() = json!(1);
    request(&store, &failed.run_id, Control::Retry, "extract");
    let fixed = engine(&store).resume(&flow, &failed.run_id).await.unwrap();
    assert_eq!(fixed.tasks["alert"], TaskState::Skipped);
}

fn load_changes(answer: &Arc<Mutex<Value>>, broken: &Arc<Mutex<Value>>) -> Flow {
    Flow::new("f")
        .task(source("extract", answer))
        .task(source("check", broken).after(["extract"]))
        .task(echo("load").after(["check"]).after_changed(["extract"]))
}

#[tokio::test]
async fn an_unchanged_output_skips_the_task() {
    let store = TempStore::new();
    let (answer, check) = (holding(json!("a")), holding(json!(true)));
    let flow = load_changes(&answer, &check);
    let state = async || {
        let report = engine(&store).run(&flow, json!({})).await.unwrap();
        (report.tasks["load"], report.run_id)
    };
    let (first, first_id) = state().await;
    assert_eq!(first, TaskState::Done, "nothing to compare with");
    let (same, same_id) = state().await;
    assert_eq!(same, TaskState::Skipped);
    let why = reason(&store, &same_id, "load");
    assert_eq!(
        why,
        format!("`extract` did not change since run {first_id}")
    );

    // The run that brings the change fails before loading it, so the next one
    // still has it to load.
    *answer.lock().unwrap() = json!("b");
    *check.lock().unwrap() = Value::Null;
    assert_eq!(state().await.0, TaskState::Skipped);
    *check.lock().unwrap() = json!(true);
    assert_eq!(state().await.0, TaskState::Done);
    assert_eq!(state().await.0, TaskState::Skipped);

    // Back to an older value is a change too.
    *answer.lock().unwrap() = json!("a");
    assert_eq!(state().await.0, TaskState::Done);
}

/// Two cities that give the same are not the same thing done twice.
#[tokio::test]
async fn a_change_is_looked_for_among_runs_with_the_same_params() {
    let store = TempStore::new();
    let flow = load_changes(&holding(json!([])), &holding(json!(true)));
    let load = async |city: &str| {
        let params = json!({ "city": city });
        engine(&store).run(&flow, params).await.unwrap().tasks["load"]
    };
    assert_eq!(load("madrid").await, TaskState::Done);
    assert_eq!(load("oslo").await, TaskState::Done);
    assert_eq!(load("madrid").await, TaskState::Skipped);
}

#[tokio::test]
async fn a_shredded_run_is_not_compared_with() {
    let store = TempStore::new();
    let flow = load_changes(&holding(json!("a")), &holding(json!(true)));
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    Store::open(&store.0).unwrap().shred(&first.run_id).unwrap();
    let second = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(second.tasks["load"], TaskState::Done);
}

#[tokio::test]
async fn a_dependency_without_an_output_has_not_changed() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(source("extract", &holding(Value::Null)))
        .task(
            echo("load")
                .after_changed(["extract"])
                .run_if(RunIf::AllDone),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["load"], TaskState::Skipped);
    let why = reason(&store, &report.run_id, "load");
    assert_eq!(why, "`extract` has no output to compare");
}

/// `slow` answers only once `release` says so.
fn mirrors(release: &Arc<Notify>, last: Task) -> Flow {
    let release = Arc::clone(release);
    let slow = Task::new("slow", move |_| {
        let release = Arc::clone(&release);
        async move {
            release.notified().await;
            Ok(json!("slow"))
        }
    });
    Flow::new("f")
        .task(slow)
        .task(source("fast", &holding(json!("fast"))))
        .task(last.after_any(["slow", "fast"]))
}

#[tokio::test]
async fn the_first_to_succeed_is_enough_and_the_others_go_on() {
    let store = TempStore::new();
    let release = Arc::new(Notify::new());
    let ready = Arc::clone(&release);
    let read = Task::new("read", move |ctx| {
        // Only now can the slow one answer, so it never comes first.
        ready.notify_one();
        async move { Ok(json!(ctx.inputs)) }
    });
    let flow = mirrors(&release, read);
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(
        report.outputs["read"],
        json!({"fast": "fast", "slow": null})
    );
    assert_eq!(report.outputs["slow"], json!("slow"));
}

#[tokio::test]
async fn a_failure_among_several_is_not_waited_for_and_all_of_them_skip() {
    let store = TempStore::new();
    let second = holding(json!("b"));
    let flow = Flow::new("f")
        .task(source("a", &holding(Value::Null)))
        .task(source("b", &second))
        .task(echo("read").after_any(["a", "b"]))
        .task(echo("report").after(["read"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["read"], json!({"a": null, "b": "b"}));
    assert_eq!(report.tasks["report"], TaskState::Done);
    assert_eq!(report.state, RunState::Failed, "`a` did fail");

    *second.lock().unwrap() = Value::Null;
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["read"], TaskState::Skipped);
    let why = reason(&store, &report.run_id, "read");
    assert_eq!(why, "needs one of `a`, `b`, and none succeeded");

    *second.lock().unwrap() = json!("late");
    request(&store, &report.run_id, Control::Retry, "b");
    let report = engine(&store).resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(report.outputs["read"], json!({"a": null, "b": "late"}));
}

/// The slow one ends while the task runs. The task did not read it, so neither
/// its verifiers nor its cache entry may count it in.
#[tokio::test]
async fn what_ends_after_the_task_started_is_no_input_of_it() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicU32::new(0));
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let release = Arc::new(Notify::new());
    let path = store.0.clone();
    let read = {
        let (calls, release) = (Arc::clone(&calls), Arc::clone(&release));
        Task::new("read", move |ctx| {
            calls.fetch_add(1, Ordering::Relaxed);
            release.notify_one();
            let path = path.clone();
            async move {
                let slow_ended = || {
                    let states = Store::open(&path).unwrap().task_states(&ctx.run_id);
                    let mut states = states.unwrap().into_iter();
                    states.any(|t| t.task == "slow" && t.state == TaskState::Done)
                };
                while !slow_ended() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Ok(json!(ctx.inputs))
            }
        })
    };
    let verdicts = Arc::clone(&seen);
    let read = read.cache(true).verify("sees", move |check| {
        verdicts.lock().unwrap().push(check.inputs["slow"].clone());
        async { Ok(Verdict::Pass) }
    });
    let flow = mirrors(&release, read);
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(first.outputs["read"]["slow"], Value::Null);

    // The second reads the cache, and only then may the slow one end.
    let let_go = async {
        while !last_run(&store).is_some_and(|run| {
            let states = Store::open(&store.0).unwrap().task_states(&run).unwrap();
            let mut states = states.into_iter();
            run != first.run_id && states.any(|t| t.task == "read" && t.state.succeeded())
        }) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        release.notify_one();
    };
    let engine = engine(&store);
    let (second, ()) = tokio::join!(engine.run(&flow, json!({})), let_go);
    assert_eq!(second.unwrap().outputs["read"]["slow"], Value::Null);
    assert_eq!(*seen.lock().unwrap(), [Value::Null]);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "the second is a cache hit"
    );
}

/// A person holds one of the sources back. The task already has the other, so
/// its retries go on instead of leaving the run to that person.
#[tokio::test]
async fn a_source_that_waits_for_a_person_does_not_stop_the_task() {
    let store = TempStore::new();
    let read = Task::new("read", |ctx| async move {
        if ctx.attempt == 1 {
            return Err(TaskError::msg("again"));
        }
        Ok(json!(ctx.inputs))
    });
    let flow = Flow::new("f")
        .task(source("a", &holding(json!("a"))).approve("ops"))
        .task(source("b", &holding(json!("b"))))
        .task(
            read.after_any(["a", "b"])
                .retries(1)
                .retry_delay(Duration::from_millis(50)),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);
    assert_eq!(report.outputs["read"], json!({"a": null, "b": "b"}));
}

#[tokio::test]
async fn a_mapped_task_takes_conditions_before_it_maps() {
    let store = TempStore::new();
    let rows = holding(json!([]));
    let release = Arc::new(Notify::new());
    let ready = Arc::clone(&release);
    let row = Task::new("load", move |ctx| {
        ready.notify_one();
        async move { Ok(ctx.inputs["row"].clone()) }
    });
    let slow = mirrors(&release, has_rows(row).map(Map::over("extract", "row")));
    let flow = slow.task(source("extract", &rows));
    release.notify_one();
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["load"], TaskState::Skipped);

    *rows.lock().unwrap() = json!([1, 2]);
    let report: RunReport = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["load"], json!([1, 2]));
}

/// One instance starts after the slow source ended, and still reads what the
/// others did.
#[tokio::test]
async fn every_instance_reads_the_same_sources() {
    let store = TempStore::new();
    let release = Arc::new(Notify::new());
    let path = store.0.clone();
    let ready = Arc::clone(&release);
    let load = Task::new("load", move |ctx| {
        ready.notify_one();
        let path = path.clone();
        async move {
            loop {
                let states = Store::open(&path).unwrap().task_states(&ctx.run_id);
                let mut states = states.unwrap().into_iter();
                if states.any(|t| t.task == "slow" && t.state == TaskState::Done) {
                    return Ok(json!([ctx.inputs["fast"], ctx.inputs["slow"]]));
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    });
    let flow = mirrors(&release, load.map(Map::over("extract", "row")))
        .task(source("extract", &holding(json!([1, 2, 3]))))
        .max_parallel(2);
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    let each = json!(["fast", null]);
    assert_eq!(report.outputs["load"], json!([each, each, each]));
}

/// The mapped source ends with a tolerated failure while the task runs, which
/// is no part of what the task was told either.
#[tokio::test]
async fn failures_tolerated_after_the_task_started_are_not_told() {
    let store = TempStore::new();
    let release = Arc::new(Notify::new());
    let path = store.0.clone();
    let ready = Arc::clone(&release);
    let read = Task::new("read", move |ctx| {
        ready.notify_one();
        let path = path.clone();
        async move {
            loop {
                let states = Store::open(&path).unwrap().task_states(&ctx.run_id);
                let mut states = states.unwrap().into_iter();
                if states.any(|t| t.task == "rows" && t.state == TaskState::Done) {
                    return Ok(json!(ctx.failures));
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    });
    let rows = Task::new("rows", move |_| {
        let release = Arc::clone(&release);
        async move {
            release.notified().await;
            Err(TaskError::msg("no row"))
        }
    });
    let flow = Flow::new("f")
        .task(source("list", &holding(json!([1]))))
        .task(source("fast", &holding(json!("fast"))))
        .task(rows.map(Map::over("list", "row").tolerate(1)))
        .task(read.after_any(["rows", "fast"]).cache(true));
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(first.outputs["rows"], json!([]));
    assert_eq!(first.outputs["read"], json!({}));

    let only_fast = Flow::new("f")
        .task(source("rows", &holding(Value::Null)))
        .task(source("fast", &holding(json!("fast"))))
        .task(
            Task::new("read", |_| async { Err(TaskError::msg("not cached")) })
                .after_any(["rows", "fast"])
                .cache(true),
        );
    let second = engine(&store).run(&only_fast, json!({})).await.unwrap();
    assert_eq!(second.tasks["read"], TaskState::Done);
}

#[tokio::test]
async fn a_source_that_fails_does_not_fail_the_mapped_task() {
    let store = TempStore::new();
    let load = echo("load").map(Map::over("b", "row"));
    let flow = Flow::new("f")
        .task(source("a", &holding(Value::Null)))
        .task(source("b", &holding(json!([1]))))
        .task(load.after_any(["a", "b"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["a"], TaskState::Failed);
    assert_eq!(report.tasks["load"], TaskState::Done);
}

#[tokio::test]
async fn a_task_can_need_one_source_and_any_of_several() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(source("a", &holding(Value::Null)))
        .task(source("b", &holding(json!("b"))))
        .task(echo("read").after(["a"]).after_any(["a", "b"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["read"], TaskState::Skipped);
}

/// Nothing wakes the scheduler up after a skip, so it has to go on by itself.
#[tokio::test]
async fn what_comes_after_a_skip_does_not_wait_for_the_next_poll() {
    let store = TempStore::new();
    let stop = Arc::new(Notify::new());
    let stopped = Arc::clone(&stop);
    let long = Task::new("long", move |_| {
        let stopped = Arc::clone(&stopped);
        async move {
            stopped.notified().await;
            Ok(Value::Null)
        }
    });
    let clean = Task::new("clean", move |_| {
        stop.notify_one();
        async { Ok(Value::Null) }
    });
    let flow = Flow::new("f")
        .task(clean.after(["report"]).run_if(RunIf::AllDone))
        .task(echo("report").after(["load"]))
        .task(long)
        .task(echo("load").when("never", |_, _| Ok(false)));
    let engine = Engine::new(&store.0).poll_interval(Duration::from_secs(60));
    let run = engine.run(&flow, json!({}));
    let report = tokio::time::timeout(Duration::from_secs(10), run).await;
    assert_eq!(report.unwrap().unwrap().tasks["clean"], TaskState::Done);
}

/// The run stops for the approval, the slow source ends meanwhile, and
/// another process goes on. The output still goes in the cache under what the
/// task had read.
#[tokio::test]
async fn a_resume_remembers_what_the_task_had_read() {
    let store = TempStore::new();
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicU32::new(0));
    let read = {
        let (calls, release) = (Arc::clone(&calls), Arc::clone(&release));
        Task::new("read", move |ctx| {
            calls.fetch_add(1, Ordering::Relaxed);
            release.notify_one();
            async move { Ok(json!(ctx.inputs)) }
        })
    };
    let flow = mirrors(&release, read.cache(true).approve("ops"));
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(first.state, RunState::Waiting);
    assert_eq!(first.tasks["slow"], TaskState::Done);
    request(&store, &first.run_id, Control::Approve, "read");
    let first = engine(&store).resume(&flow, &first.run_id).await.unwrap();
    assert_eq!(first.state, RunState::Succeeded);

    // Only `fast` gives anything, so the inputs are the same as then.
    let only_fast = Flow::new("f")
        .task(source("slow", &holding(Value::Null)))
        .task(source("fast", &holding(json!("fast"))))
        .task(
            Task::new("read", |_| async { Err(TaskError::msg("not cached")) })
                .after_any(["slow", "fast"])
                .cache(true)
                .approve("ops"),
        );
    let second = engine(&store).run(&only_fast, json!({})).await.unwrap();
    assert_eq!(
        second.outputs["read"],
        json!({"fast": "fast", "slow": null})
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn conditions_that_make_no_sense_are_refused_before_the_run() {
    let cases = [
        (echo("t").after_any(["x"]), "unknown `x`"),
        (echo("t").after_any([""; 0]), "any of no tasks"),
        (
            echo("t").after_any(["a", "b"]).run_if(RunIf::AllDone),
            "cannot run after any of several tasks and have a run_if",
        ),
        (echo("t").after_verified(["a"]), "which has no verifier"),
        (
            echo("t")
                .spawned(Spawned::by(["a"], "x"))
                .when("w", |_, _| Ok(true)),
            "cannot have conditions",
        ),
    ];
    for (task, expected) in cases {
        let flow = Flow::new("f").task(echo("a")).task(echo("b")).task(task);
        let err = flow.check().unwrap_err().to_string();
        assert!(err.contains(expected), "{err}");
    }
    let verified = Flow::new("f")
        .task(echo("a").approve("ops"))
        .task(echo("t").after_verified(["a"]).after_any(["a"]));
    verified.check().unwrap();
    assert!(verified.to_mermaid().contains("a --> t"));
}

/// A condition may take long, so the store is not kept from others meanwhile, not even
/// from the condition itself.
#[tokio::test]
async fn a_condition_can_write_in_the_store() {
    let store = TempStore::new();
    let path = store.0.clone();
    let flow = Flow::new("f")
        .task(source("price", &holding(json!(3))))
        .task(
            echo("order")
                .after(["price"])
                .when("tell others", move |_, _| {
                    let mut store = Store::open(&path)?;
                    store.send_event("default", &Event::new("asked"), "ana")?;
                    Ok(true)
                }),
        );
    let started = Instant::now();
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["order"], TaskState::Done);
    assert!(started.elapsed() < Duration::from_secs(3));
}
