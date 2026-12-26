//! Mapped tasks, one instance per element of a list made during the run.

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{
    Control, Engine, Error, Flow, Map, OnReject, RunFilter, RunIf, RunReport, RunState, Store,
    Task, TaskError, TaskState, Verdict,
};

/// What each body call read, in order.
type Calls = Arc<Mutex<Vec<String>>>;

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

fn list(elements: Value) -> Task {
    Task::new("stations", move |_| {
        let elements = elements.clone();
        async move { Ok(elements) }
    })
}

/// Returns its station in capitals, and fails for those in `broken`.
fn fetch(calls: &Calls, broken: &Arc<Mutex<Vec<&'static str>>>) -> Task {
    let (calls, broken) = (Arc::clone(calls), Arc::clone(broken));
    Task::new("fetch", move |ctx| {
        let (calls, broken) = (Arc::clone(&calls), Arc::clone(&broken));
        async move {
            let station: String = ctx.input("station")?;
            calls.lock().unwrap().push(station.clone());
            if broken.lock().unwrap().contains(&station.as_str()) {
                return Err(TaskError::msg(format!("no answer from {station}")));
            }
            Ok(json!(station.to_uppercase()))
        }
    })
}

fn report_task() -> Task {
    Task::new(
        "report",
        |ctx| async move { Ok(ctx.inputs["fetch"].clone()) },
    )
    .after(["fetch"])
}

fn by_name() -> Map {
    Map::over("stations", "station").key(|station| {
        station
            .as_str()
            .map(String::from)
            .ok_or_else(|| TaskError::msg("not a name"))
    })
}

fn state(report: &RunReport, task: &str) -> TaskState {
    report.tasks[task]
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

fn retry(store: &TempStore, run_id: &str, task: &str) {
    Store::open(&store.0)
        .unwrap()
        .request(run_id, Control::Retry, Some(task), "ana", None)
        .unwrap();
}

#[tokio::test]
async fn runs_once_per_element_and_gives_the_outputs_in_order() {
    let store = TempStore::new();
    let calls = Calls::default();
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo", "lima"])))
        .task(fetch(&calls, &Arc::default()).map(Map::over("stations", "station")))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["report"], json!(["MADRID", "OSLO", "LIMA"]));
    assert_eq!(report.outputs["fetch[1]"], json!("OSLO"));
    assert_eq!(calls.lock().unwrap().len(), 3);
    let open = Store::open(&store.0).unwrap();
    assert!(open.verify(&report.run_id).unwrap().is_none());
}

#[tokio::test]
async fn an_empty_list_gives_an_empty_list() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(list(json!([])))
        .task(fetch(&Calls::default(), &Arc::default()).map(by_name()))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["report"], json!([]));
}

#[tokio::test]
async fn a_mapped_task_can_run_over_another_one() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo"])))
        .task(fetch(&Calls::default(), &Arc::default()).map(by_name()))
        .task(
            Task::new("count", |ctx| async move {
                Ok(json!(ctx.input::<String>("name")?.len()))
            })
            .map(Map::over("fetch", "name")),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["count"], json!([6, 4]));
}

#[tokio::test]
async fn max_parallel_limits_the_instances() {
    let store = TempStore::new();
    let live = Arc::new(Mutex::new((0_u32, 0_u32)));
    let seen = Arc::clone(&live);
    let work = Task::new("work", move |_| {
        let live = Arc::clone(&live);
        async move {
            {
                let mut live = live.lock().unwrap();
                live.0 += 1;
                live.1 = live.1.max(live.0);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            live.lock().unwrap().0 -= 1;
            Ok(Value::Null)
        }
    });
    let flow = Flow::new("f")
        .max_parallel(3)
        .task(list(json!([1, 2, 3, 4, 5, 6, 7, 8])))
        .task(work.map(Map::over("stations", "n")));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(seen.lock().unwrap().1, 3);
}

#[tokio::test]
async fn a_failed_instance_fails_the_task_and_is_retried_alone() {
    let store = TempStore::new();
    let calls = Calls::default();
    let broken = Arc::new(Mutex::new(vec!["oslo"]));
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo", "lima"])))
        .task(fetch(&calls, &broken).map(by_name()))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(state(&report, "fetch[oslo]"), TaskState::Failed);
    assert_eq!(state(&report, "fetch[lima]"), TaskState::Done);
    assert_eq!(state(&report, "fetch"), TaskState::Failed);
    assert_eq!(state(&report, "report"), TaskState::Skipped);
    assert_eq!(
        reason(&store, &report.run_id, "fetch"),
        "1 of 3 instances did not succeed, the first is `fetch[oslo]`, which is failed"
    );

    broken.lock().unwrap().clear();
    calls.lock().unwrap().clear();
    retry(&store, &report.run_id, "fetch[oslo]");
    let report = engine(&store).resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(*calls.lock().unwrap(), ["oslo"]);
    assert_eq!(report.outputs["report"], json!(["MADRID", "OSLO", "LIMA"]));
}

#[tokio::test]
async fn retrying_the_mapped_task_retries_every_failed_instance() {
    let store = TempStore::new();
    let calls = Calls::default();
    let broken = Arc::new(Mutex::new(vec!["oslo", "lima"]));
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo", "lima"])))
        .task(fetch(&calls, &broken).map(by_name()))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();

    // One of the two is still failed, so the task fails again.
    broken.lock().unwrap().clear();
    retry(&store, &report.run_id, "fetch[oslo]");
    let report = engine(&store).resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(state(&report, "fetch"), TaskState::Failed);

    calls.lock().unwrap().clear();
    retry(&store, &report.run_id, "fetch");
    let report = engine(&store).resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(*calls.lock().unwrap(), ["lima"]);
    assert_eq!(report.outputs["report"], json!(["MADRID", "OSLO", "LIMA"]));
    let runs = Store::open(&store.0).unwrap();
    let runs = runs.runs(1, RunFilter::default()).unwrap();
    assert_eq!(runs[0].state, Some(RunState::Succeeded));
    assert_eq!(runs[0].tolerated_failures, 0, "it was fixed, not tolerated");
}

#[tokio::test]
async fn tolerated_failures_leave_their_outputs_out() {
    let store = TempStore::new();
    let calls = Calls::default();
    let broken = Arc::new(Mutex::new(vec!["oslo"]));
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo", "lima"])))
        .task(fetch(&calls, &broken).map(by_name().tolerate(1)))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(state(&report, "fetch[oslo]"), TaskState::Failed);
    assert_eq!(report.outputs["report"], json!(["MADRID", "LIMA"]));
    assert!(reason(&store, &report.run_id, "fetch").starts_with("1 of 3 instances"));

    // The report already read the list, so the failure is final.
    broken.lock().unwrap().clear();
    calls.lock().unwrap().clear();
    retry(&store, &report.run_id, "fetch[oslo]");
    let report = engine(&store).resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(state(&report, "fetch[oslo]"), TaskState::Failed);
    assert!(calls.lock().unwrap().is_empty());
}

/// Returns what it was told about its dependencies.
fn told(name: &str) -> Task {
    Task::new(name, |ctx| async move { Ok(json!(ctx.failures)) })
}

#[tokio::test]
async fn the_next_tasks_know_which_instances_were_tolerated() {
    let store = TempStore::new();
    let broken = Arc::new(Mutex::new(vec!["oslo", "lima"]));
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo", "lima"])))
        .task(fetch(&Calls::default(), &broken).map(by_name().tolerate(2)))
        .task(told("report").after(["fetch"]))
        .task(told("each").map(Map::over("fetch", "name")))
        .task(told("cleanup").after(["fetch"]).run_if(RunIf::AllDone))
        .task(told("alert").after(["fetch"]).run_if(RunIf::AnyFailed))
        .task(told("other").after(["stations"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let failures = json!({
        "fetch[lima]": "failed: no answer from lima",
        "fetch[oslo]": "failed: no answer from oslo",
    });
    assert_eq!(report.outputs["report"], failures);
    assert_eq!(report.outputs["each"], json!([failures]));
    assert_eq!(report.outputs["cleanup"], failures);
    assert_eq!(state(&report, "alert"), TaskState::Skipped);
    assert_eq!(report.outputs["other"], json!({}));

    let runs = Store::open(&store.0).unwrap();
    let runs = runs.runs(1, RunFilter::default()).unwrap();
    assert_eq!(runs[0].tolerated_failures, 2);
}

/// The instances may be the last thing that runs, and then their task ends at the same
/// moment as the last of them.
#[tokio::test]
async fn a_task_for_failures_is_skipped_when_every_instance_succeeds() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo"])))
        .task(fetch(&Calls::default(), &Arc::default()).map(by_name()))
        .task(told("alert").after(["fetch"]).run_if(RunIf::AnyFailed));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(state(&report, "alert"), TaskState::Skipped);
}

/// The first process stops for an approval after the instances ended, and
/// another one goes on with what comes after them.
#[tokio::test]
async fn a_resumed_run_still_knows_them() {
    let store = TempStore::new();
    let broken = Arc::new(Mutex::new(vec!["oslo"]));
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo"])))
        .task(fetch(&Calls::default(), &broken).map(by_name().tolerate(1)))
        .task(told("gate").approve("ops"))
        .task(told("report").after(["fetch", "gate"]));
    let waiting = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(waiting.state, RunState::Waiting);
    Store::open(&store.0)
        .unwrap()
        .request(&waiting.run_id, Control::Approve, Some("gate"), "ana", None)
        .unwrap();
    let report = engine(&store).resume(&flow, &waiting.run_id).await.unwrap();
    assert_eq!(
        report.outputs["report"],
        json!({"fetch[oslo]": "failed: no answer from oslo"})
    );
}

/// The list is the same whichever of the two is missing, and the report is not.
#[tokio::test]
async fn a_cached_task_runs_again_when_other_instances_failed() {
    let store = TempStore::new();
    let broken = Arc::new(Mutex::new(vec!["oslo"]));
    let same = Task::new("fetch", {
        let broken = Arc::clone(&broken);
        move |ctx| {
            let down = ctx.input::<String>("station").unwrap();
            let down = broken.lock().unwrap().contains(&down.as_str());
            async move {
                if down {
                    return Err(TaskError::msg("no answer"));
                }
                Ok(json!("sunny"))
            }
        }
    });
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo"])))
        .task(same.map(by_name().tolerate(1)))
        .task(told("report").after(["fetch"]).cache(true));
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    *broken.lock().unwrap() = vec!["madrid"];
    let second = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(first.outputs["fetch"], second.outputs["fetch"]);
    assert_eq!(
        second.outputs["report"],
        json!({"fetch[madrid]": "failed: no answer"})
    );
}

#[tokio::test]
async fn only_a_changed_element_runs_again_with_the_cache() {
    let store = TempStore::new();
    let calls = Calls::default();
    let run = async |elements: Value| {
        calls.lock().unwrap().clear();
        let flow = Flow::new("f").task(list(elements)).task(
            fetch(&calls, &Arc::default())
                .cache(true)
                .map(Map::over("stations", "station")),
        );
        let report = engine(&store).run(&flow, json!({})).await.unwrap();
        report.outputs["fetch"].clone()
    };
    run(json!(["madrid", "oslo"])).await;
    // The position is not part of the key either, only the element.
    let output = run(json!(["lima", "oslo", "madrid"])).await;
    assert_eq!(output, json!(["LIMA", "OSLO", "MADRID"]));
    assert_eq!(*calls.lock().unwrap(), ["lima"]);
}

#[tokio::test]
async fn a_resumed_run_repeats_only_what_had_not_finished() {
    let store = TempStore::new();
    let calls = Calls::default();
    // Lima never answers in the first process, which dies meanwhile.
    let flow = |hang: bool| {
        let calls = Arc::clone(&calls);
        let fetch = Task::new("fetch", move |ctx| {
            let calls = Arc::clone(&calls);
            async move {
                let station: String = ctx.input("station")?;
                calls.lock().unwrap().push(station.clone());
                if hang && station == "lima" {
                    std::future::pending::<()>().await;
                }
                Ok(json!(station))
            }
        });
        Flow::new("f")
            .max_parallel(1)
            .task(list(json!(["madrid", "lima", "oslo"])))
            .task(fetch.map(by_name()))
            .task(report_task())
    };
    let first = flow(true);
    let engine = engine(&store);
    tokio::select! {
        _ = engine.run(&first, json!({})) => panic!("lima never ends"),
        () = async {
            while calls.lock().unwrap().len() < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        } => {}
    }
    let run_id = Store::open(&store.0)
        .unwrap()
        .runs(1, vetflow_core::RunFilter::default())
        .unwrap()[0]
        .id
        .clone();
    calls.lock().unwrap().clear();
    let report = engine.resume(&flow(false), &run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(*calls.lock().unwrap(), ["lima", "oslo"]);
    assert_eq!(report.outputs["report"], json!(["madrid", "lima", "oslo"]));
}

/// Stops the run again and again after a growing time, so that the stops fall
/// before, during and after the list is mapped.
#[tokio::test]
async fn a_run_stopped_at_any_moment_ends_with_every_output() {
    for round in 0..15 {
        let store = TempStore::new();
        let calls = Calls::default();
        let flow = Flow::new("f")
            .max_parallel(2)
            .task(list(json!(["a", "b", "c", "d", "e", "f"])))
            .task(fetch(&calls, &Arc::default()).map(by_name()))
            .task(report_task());
        let run_id = {
            let engine = engine(&store);
            let run = engine.run(&flow, json!({}));
            let _ = tokio::time::timeout(Duration::from_millis(round), run).await;
            let runs = Store::open(&store.0)
                .unwrap()
                .runs(1, vetflow_core::RunFilter::default())
                .unwrap();
            // Stopped before the run existed, so there is nothing to resume.
            let Some(run) = runs.first() else { continue };
            run.id.clone()
        };
        let mut stop = 1;
        let outputs = loop {
            let engine = engine(&store);
            let resumed = engine.resume(&flow, &run_id);
            match tokio::time::timeout(Duration::from_millis(stop), resumed).await {
                Ok(Ok(report)) => {
                    assert_eq!(report.state, RunState::Succeeded);
                    break report.outputs["report"].clone();
                }
                // It had already ended when it was stopped.
                Ok(Err(Error::RunFinished(_, state))) => {
                    assert_eq!(state, RunState::Succeeded);
                    break json!(["A", "B", "C", "D", "E", "F"]);
                }
                Ok(Err(err)) => panic!("round {round}: {err}"),
                Err(_) => stop += 1,
            }
        };
        assert_eq!(outputs, json!(["A", "B", "C", "D", "E", "F"]));
        let open = Store::open(&store.0).unwrap();
        assert!(open.verify(&run_id).unwrap().is_none());
    }
}

#[tokio::test]
async fn cancelling_the_mapped_task_cancels_its_instances() {
    let store = TempStore::new();
    let slow = Task::new("fetch", |_| async {
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(Value::Null)
    });
    let flow = Flow::new("f")
        .max_parallel(1)
        .task(list(json!(["madrid", "oslo"])))
        .task(slow.map(by_name()))
        .task(report_task());
    let engine = engine(&store);
    let cancel = async {
        let mut open = loop {
            if let Ok(open) = Store::open(&store.0) {
                break open;
            }
        };
        let run_id = loop {
            let runs = open.runs(1, vetflow_core::RunFilter::default()).unwrap();
            if let Some(run) = runs.first() {
                break run.id.clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        loop {
            let states = open.task_states(&run_id).unwrap();
            if states
                .iter()
                .any(|t| t.task == "fetch[madrid]" && t.state == TaskState::Running)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        open.request(&run_id, Control::Cancel, Some("fetch"), "ana", None)
            .unwrap();
    };
    let params = json!({});
    let (report, ()) = tokio::join!(engine.run(&flow, params), cancel);
    let report = report.unwrap();
    assert_eq!(report.state, RunState::Cancelled);
    for task in ["fetch", "fetch[madrid]", "fetch[oslo]"] {
        assert_eq!(state(&report, task), TaskState::Cancelled, "{task}");
    }
    assert_eq!(state(&report, "report"), TaskState::Skipped);
}

#[tokio::test]
async fn each_instance_is_verified_and_waits_for_its_own_approval() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(list(json!(["madrid", "oslo"])))
        .task(
            fetch(&Calls::default(), &Arc::default())
                .verify("same station", |check| async move {
                    let station = check.inputs["station"].as_str().unwrap_or_default();
                    Ok(if check.output == json!(station.to_uppercase()).into() {
                        Verdict::Pass
                    } else {
                        Verdict::Reject("another station".into())
                    })
                })
                .approve("ops")
                .map(by_name()),
        )
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);

    let approve = |task: &str| {
        Store::open(&store.0)
            .unwrap()
            .request(&report.run_id, Control::Approve, Some(task), "ana", None)
            .unwrap();
    };
    approve("fetch[madrid]");
    let half = engine(&store).resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(half.state, RunState::Waiting);
    assert_eq!(state(&half, "fetch[madrid]"), TaskState::Verified);

    approve("fetch[oslo]");
    let whole = engine(&store).resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(whole.state, RunState::Succeeded);
    assert_eq!(state(&whole, "fetch"), TaskState::Verified);
    assert_eq!(whole.outputs["report"], json!(["MADRID", "OSLO"]));
}

#[tokio::test]
async fn a_rejection_that_aborts_the_run_stops_the_other_instances() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .max_parallel(1)
        .task(list(json!(["madrid", "oslo"])))
        .task(
            fetch(&Calls::default(), &Arc::default())
                .verify("never", |_| async { Ok(Verdict::Reject("no".into())) })
                .on_reject(OnReject::Abort)
                .map(by_name().tolerate(5)),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(state(&report, "fetch[madrid]"), TaskState::Failed);
    assert_eq!(state(&report, "fetch[oslo]"), TaskState::Cancelled);
    assert_eq!(state(&report, "fetch"), TaskState::Failed);
    assert_eq!(report.state, RunState::Failed);
}

#[tokio::test]
async fn a_list_it_cannot_run_over_fails_the_task_with_the_reason() {
    let cases = [
        (json!({"a": 1}), "which returned an object"),
        (json!(null), "which returned nothing"),
        (json!(["madrid", "madrid"]), "two elements have the key"),
        (json!(["madrid", 7]), "the key of element 1 failed"),
        (json!(["a", "b", "c", "d"]), "more than 3 instances"),
    ];
    for (output, expected) in cases {
        let store = TempStore::new();
        let calls = Calls::default();
        let flow = Flow::new("f")
            .max_instances(3)
            .task(list(output))
            .task(fetch(&calls, &Arc::default()).map(by_name()))
            .task(report_task());
        let slow_poll = Engine::new(&store.0).poll_interval(Duration::from_secs(20));
        let started = Instant::now();
        let report = slow_poll.run(&flow, json!({})).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(10), "it waited");
        assert_eq!(report.state, RunState::Failed);
        assert_eq!(state(&report, "report"), TaskState::Skipped);
        let reason = reason(&store, &report.run_id, "fetch");
        assert!(reason.contains(expected), "{reason}");
        assert!(calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_key_that_panics_fails_the_task_and_not_the_process() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(list(json!([1]))).task(
        fetch(&Calls::default(), &Arc::default())
            .map(Map::over("stations", "station").key(|_| panic!("oh no"))),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(state(&report, "fetch"), TaskState::Failed);
    assert!(reason(&store, &report.run_id, "fetch").contains("panicked: oh no"));
}

#[test]
fn a_flow_that_maps_wrongly_is_refused_before_it_runs() {
    let mapped = |map: Map| fetch(&Calls::default(), &Arc::default()).map(map);
    let named = |name: &str| Task::new(name, |_| async { Ok(Value::Null) });
    let cases = [
        (mapped(Map::over("cities", "city")), "unknown `cities`"),
        (
            mapped(Map::over("stations", "day")).after(["day"]),
            "also a task it depends on",
        ),
        (
            mapped(by_name()).run_if(RunIf::AllDone),
            "cannot have a run_if rule",
        ),
    ];
    for (task, expected) in cases {
        let flow = Flow::new("f")
            .task(list(json!([])))
            .task(named("day"))
            .task(task);
        let Err(Error::InvalidFlow(message)) = flow.check() else {
            panic!("accepted a flow that {expected}")
        };
        assert!(message.contains(expected), "{message}");
    }
    let taken = Flow::new("f")
        .task(list(json!([])))
        .task(mapped(by_name()))
        .task(named("fetch[0]"));
    assert!(matches!(taken.check(), Err(Error::InvalidFlow(m)) if m.contains("named like")));
}

/// A run with many instances has to stay fast, since the engine looks at all
/// of them on every step.
#[tokio::test]
async fn two_thousand_instances_run_in_seconds() {
    let store = TempStore::new();
    let elements: Vec<u32> = (0..2_000).collect();
    let flow = Flow::new("f")
        .max_parallel(16)
        .task(list(json!(elements)))
        .task(
            Task::new("double", |ctx| async move {
                Ok(json!(ctx.input::<u32>("n")? * 2))
            })
            .map(Map::over("stations", "n")),
        );
    let started = Instant::now();
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    println!("took {:?}", started.elapsed());
    assert_eq!(report.outputs["double"][1_999], json!(3_998));
    // Every change of state is written to disk, which is slower on Windows.
    let limit = if cfg!(windows) { 240 } else { 60 };
    assert!(started.elapsed() < Duration::from_secs(limit));
}
