//! Tasks that a running task adds to its run with `ctx.spawn`.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{
    Control, Engine, Error, Flow, Map, OnReject, RunFilter, RunIf, RunReport, RunState, SecretRef,
    Spawned, Spawner, Store, Task, TaskError, TaskState, Verdict,
};

/// The step each body call read, in order.
type Calls = Arc<Mutex<Vec<String>>>;

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// Spawns a `step` for each name that `steps` gives for its attempt.
fn plan(steps: fn(u32) -> &'static [&'static str]) -> Task {
    Task::new("plan", move |ctx| async move {
        for step in steps(ctx.attempt) {
            ctx.spawn("step", step)?;
        }
        Ok(json!(ctx.attempt))
    })
}

/// Returns its name in capitals, and fails for those in `broken`.
fn step(calls: &Calls, broken: &Arc<Mutex<Vec<&'static str>>>) -> Task {
    let (calls, broken) = (Arc::clone(calls), Arc::clone(broken));
    Task::new("step", move |ctx| {
        let (calls, broken) = (Arc::clone(&calls), Arc::clone(&broken));
        async move {
            let name: String = ctx.input("name")?;
            calls.lock().unwrap().push(name.clone());
            if broken.lock().unwrap().contains(&name.as_str()) {
                return Err(TaskError::msg(format!("{name} does not work")));
            }
            Ok(json!(name.to_uppercase()))
        }
    })
    .spawned(by_plan())
}

fn by_plan() -> Spawned {
    Spawned::by(["plan"], "name")
}

fn report_task() -> Task {
    Task::new(
        "report",
        |ctx| async move { Ok(ctx.inputs["step"].clone()) },
    )
    .after(["step"])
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

fn request(store: &TempStore, run_id: &str, action: Control, task: &str) {
    Store::open(&store.0)
        .unwrap()
        .request(run_id, action, Some(task), "ana", Some("not this"))
        .unwrap();
}

fn assert_intact(store: &TempStore, run_id: &str) {
    let open = Store::open(&store.0).unwrap();
    assert!(open.verify(run_id).unwrap().is_none());
}

#[tokio::test]
async fn what_a_task_spawns_runs_and_gives_a_list() {
    let store = TempStore::new();
    let calls = Calls::default();
    let flow = Flow::new("f")
        .task(plan(|_| &["read", "think", "write"]))
        .task(step(&calls, &Arc::default()))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["report"], json!(["READ", "THINK", "WRITE"]));
    assert_eq!(report.outputs["step[1]"], json!("THINK"));
    assert_eq!(calls.lock().unwrap().len(), 3);
    assert_intact(&store, &report.run_id);
}

#[tokio::test]
async fn a_task_that_spawns_nothing_leaves_an_empty_list() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(plan(|_| &[]))
        .task(step(&Calls::default(), &Arc::default()))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["report"], json!([]));
}

/// Counts down, each step spawning the next one from what it found. With
/// `reject_first` the first plan is rejected and made again.
fn countdown(reject_first: bool) -> Flow {
    let reject = Arc::new(AtomicBool::new(reject_first));
    let plan = Task::new("plan", |ctx| async move {
        ctx.spawn("step", 4)?;
        Ok(Value::Null)
    });
    Flow::new("f")
        .max_parallel(2)
        .task(
            plan.verify("second try", move |_| {
                let reject = reject.swap(false, Ordering::Relaxed);
                async move {
                    Ok(if reject {
                        Verdict::Reject("again".into())
                    } else {
                        Verdict::Pass
                    })
                }
            })
            .on_reject(OnReject::Retry(1)),
        )
        .task(
            Task::new("step", |ctx| async move {
                let left: u32 = ctx.input("name")?;
                if left > 0 {
                    ctx.spawn("step", left - 1)?;
                }
                Ok(json!(left * 10))
            })
            .spawned(by_plan()),
        )
        .task(report_task())
}

#[tokio::test]
async fn a_spawned_task_can_spawn_more_of_itself() {
    let store = TempStore::new();
    let report = engine(&store)
        .run(&countdown(false), json!({}))
        .await
        .unwrap();
    assert_eq!(report.outputs["report"], json!([40, 30, 20, 10, 0]));
}

#[tokio::test]
async fn instances_read_the_other_dependencies_of_their_task_and_not_who_spawned_them() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(plan(|_| &["read"]))
        .task(Task::new("tools", |_| async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            Ok(json!("hammer"))
        }))
        .task(
            Task::new("step", |ctx| async move { Ok(json!(ctx.inputs)) })
                .after(["tools"])
                .spawned(by_plan()),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(
        report.outputs["step"],
        json!([{"name": "read", "tools": "hammer"}])
    );
}

#[tokio::test]
async fn an_attempt_that_fails_spawns_nothing() {
    let store = TempStore::new();
    let calls = Calls::default();
    let plan = Task::new("plan", |ctx| async move {
        if ctx.attempt == 1 {
            ctx.spawn("step", "old")?;
            return Err(TaskError::msg("changed my mind"));
        }
        ctx.spawn("step", "new")?;
        Ok(Value::Null)
    });
    let flow = Flow::new("f")
        .task(plan.retries(1).retry_delay(Duration::ZERO))
        .task(step(&calls, &Arc::default()))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["report"], json!(["NEW"]));
    assert_eq!(*calls.lock().unwrap(), ["new"]);
    assert!(!report.tasks.contains_key("step[1]"));
}

#[tokio::test]
async fn a_rejected_plan_never_runs() {
    let store = TempStore::new();
    let calls = Calls::default();
    let steps = |attempt| match attempt {
        1 => &["delete", "everything"][..],
        _ => &["tidy"][..],
    };
    let flow = Flow::new("f")
        .task(
            plan(steps)
                .verify("second try", |check| async move {
                    Ok(if check.output == json!(1).into() {
                        Verdict::Reject("too much".into())
                    } else {
                        Verdict::Pass
                    })
                })
                .on_reject(OnReject::Retry(1)),
        )
        .task(step(&calls, &Arc::default()))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(*calls.lock().unwrap(), ["tidy"]);
    assert_eq!(report.outputs["report"], json!(["TIDY"]));
    assert_eq!(state(&report, "step[0]"), TaskState::Skipped);
    let why = reason(&store, &report.run_id, "step[0]");
    assert!(why.contains("`plan` that did not succeed"), "{why}");
    assert_intact(&store, &report.run_id);
}

fn flow_with_approval(calls: &Calls) -> Flow {
    Flow::new("f")
        .task(plan(|_| &["read", "write"]).approve("ops"))
        .task(step(calls, &Arc::default()))
        .task(report_task())
}

/// Each engine here is another process, so what was spawned has to come back
/// from the store.
#[tokio::test]
async fn a_plan_waits_for_its_approval_with_its_steps_in_sight() {
    let store = TempStore::new();
    let calls = Calls::default();
    let flow = flow_with_approval(&calls);
    let waiting = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(waiting.state, RunState::Waiting);
    assert_eq!(state(&waiting, "step[1]"), TaskState::Pending);

    let again = engine(&store).resume(&flow, &waiting.run_id).await.unwrap();
    assert_eq!(again.state, RunState::Waiting);
    assert!(calls.lock().unwrap().is_empty());

    request(&store, &waiting.run_id, Control::Approve, "plan");
    let report = engine(&store).resume(&flow, &waiting.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["report"], json!(["READ", "WRITE"]));
    assert_eq!(calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_plan_that_a_person_turns_down_takes_its_steps_with_it() {
    let store = TempStore::new();
    let calls = Calls::default();
    let flow = flow_with_approval(&calls);
    let waiting = engine(&store).run(&flow, json!({})).await.unwrap();
    request(&store, &waiting.run_id, Control::Reject, "plan");
    let report = engine(&store).resume(&flow, &waiting.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert!(calls.lock().unwrap().is_empty());
    for task in ["step[0]", "step[1]", "step", "report"] {
        assert_eq!(state(&report, task), TaskState::Skipped, "{task}");
    }

    // A retry plans again, and the steps turned down stay out of it.
    request(&store, &waiting.run_id, Control::Retry, "plan");
    let waiting = engine(&store).resume(&flow, &waiting.run_id).await.unwrap();
    assert_eq!(waiting.state, RunState::Waiting);
    request(&store, &waiting.run_id, Control::Approve, "plan");
    let report = engine(&store).resume(&flow, &waiting.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(calls.lock().unwrap().len(), 2);
    assert_eq!(report.outputs["report"], json!(["READ", "WRITE"]));
    assert_eq!(state(&report, "step[0]"), TaskState::Skipped);
    assert_eq!(state(&report, "step[2]"), TaskState::Done);
}

#[tokio::test]
async fn a_failed_instance_fails_the_task_and_is_retried_alone() {
    let store = TempStore::new();
    let calls = Calls::default();
    let broken = Arc::new(Mutex::new(vec!["think"]));
    let flow = Flow::new("f")
        .max_parallel(1)
        .task(plan(|_| &["read", "think", "write"]))
        .task(step(&calls, &broken))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(state(&report, "step"), TaskState::Failed);
    assert_eq!(state(&report, "report"), TaskState::Skipped);

    broken.lock().unwrap().clear();
    calls.lock().unwrap().clear();
    request(&store, &report.run_id, Control::Retry, "step[1]");
    let report = engine(&store).resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(*calls.lock().unwrap(), ["think"]);
    assert_eq!(report.outputs["report"], json!(["READ", "THINK", "WRITE"]));
}

#[tokio::test]
async fn tolerated_failures_leave_their_outputs_out() {
    let store = TempStore::new();
    let broken = Arc::new(Mutex::new(vec!["think"]));
    let flow = Flow::new("f")
        .task(plan(|_| &["read", "think"]))
        .task(step(&Calls::default(), &broken).spawned(by_plan().tolerate(1)))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["report"], json!(["READ"]));
}

#[tokio::test]
async fn several_tasks_can_spawn_the_same_one_and_the_failed_one_is_retried() {
    let store = TempStore::new();
    let calls = Calls::default();
    let works = Arc::new(Mutex::new(false));
    let second = {
        let works = Arc::clone(&works);
        Task::new("second", move |ctx| {
            let works = *works.lock().unwrap();
            async move {
                if !works {
                    return Err(TaskError::msg("not yet"));
                }
                ctx.spawn("step", "late")?;
                Ok(Value::Null)
            }
        })
    };
    // Slower than the failure of the other one, which must not close the list.
    let first = Task::new("plan", |ctx| async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        ctx.spawn("step", "early")?;
        Ok(Value::Null)
    });
    let flow = Flow::new("f")
        .task(first)
        .task(second)
        .task(step(&calls, &Arc::default()).spawned(Spawned::by(["plan", "second"], "name")))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(state(&report, "step[0]"), TaskState::Done);
    assert_eq!(state(&report, "step"), TaskState::Skipped);
    let why = reason(&store, &report.run_id, "step");
    assert!(why.contains("needs `second`, which is failed"), "{why}");

    *works.lock().unwrap() = true;
    request(&store, &report.run_id, Control::Retry, "second");
    let report = engine(&store).resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["report"], json!(["EARLY", "LATE"]));
    assert_eq!(*calls.lock().unwrap(), ["early", "late"]);
}

#[tokio::test]
async fn instances_of_a_mapped_task_can_spawn_too() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .max_parallel(1)
        .task(Task::new("topics", |_| async { Ok(json!(["a", "b"])) }))
        .task(
            Task::new("plan", |ctx| async move {
                let topic: String = ctx.input("topic")?;
                ctx.spawn("step", format!("{topic}1"))?;
                ctx.spawn("step", format!("{topic}2"))?;
                Ok(Value::Null)
            })
            .map(Map::over("topics", "topic")),
        )
        .task(step(&Calls::default(), &Arc::default()))
        .task(report_task());
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["report"], json!(["A1", "A2", "B1", "B2"]));
}

#[tokio::test]
async fn a_loop_that_spawns_without_end_stops_at_the_limit() {
    let store = TempStore::new();
    let calls = Calls::default();
    let accepted = Arc::new(Mutex::new(0));
    let endless = {
        let accepted = Arc::clone(&accepted);
        Task::new("plan", move |ctx| {
            let accepted = Arc::clone(&accepted);
            async move {
                loop {
                    ctx.spawn("step", "more")?;
                    *accepted.lock().unwrap() += 1;
                }
            }
        })
    };
    let flow = Flow::new("f")
        .max_instances(50)
        .task(endless.retries(3))
        .task(step(&calls, &Arc::default()));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let why = reason(&store, &report.run_id, "plan");
    assert!(why.contains("more than 50 instances"), "{why}");
    assert_eq!(*accepted.lock().unwrap(), 50);
    assert!(calls.lock().unwrap().is_empty());
}

/// Each of them fits on its own, and together they do not.
#[tokio::test]
async fn tasks_that_spawn_at_once_share_the_limit() {
    let store = TempStore::new();
    let calls = Calls::default();
    let both = Arc::new(tokio::sync::Barrier::new(2));
    let creator = |name: &str| {
        let both = Arc::clone(&both);
        Task::new(name, move |ctx| {
            let both = Arc::clone(&both);
            async move {
                both.wait().await;
                for _ in 0..3 {
                    ctx.spawn("step", "one")?;
                }
                Ok(Value::Null)
            }
        })
    };
    let flow = Flow::new("f")
        .max_instances(5)
        .task(creator("plan"))
        .task(creator("other"))
        .task(step(&calls, &Arc::default()).spawned(Spawned::by(["plan", "other"], "name")));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let failed = ["plan", "other"]
        .iter()
        .filter(|task| state(&report, task) == TaskState::Failed)
        .count();
    assert_eq!(failed, 1);
    assert_eq!(calls.lock().unwrap().len(), 3);
}

/// An endless chain adds one at a time, so it meets the limit at the start of
/// an attempt.
#[tokio::test]
async fn a_chain_without_end_stops_at_the_limit() {
    let store = TempStore::new();
    let forever = Task::new("step", |ctx| async move {
        ctx.spawn("step", "again")?;
        Ok(Value::Null)
    });
    let flow = Flow::new("f")
        .max_instances(20)
        .task(plan(|_| &["first"]))
        .task(forever.spawned(by_plan()));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(state(&report, "step[19]"), TaskState::Failed);
    assert!(!report.tasks.contains_key("step[20]"));
}

#[tokio::test]
async fn a_task_spawns_only_what_the_flow_says_and_only_while_it_runs() {
    let store = TempStore::new();
    let kept: Arc<Mutex<Option<Spawner>>> = Arc::default();
    let plan = {
        let kept = Arc::clone(&kept);
        Task::new("plan", move |ctx| {
            *kept.lock().unwrap() = Some(ctx.spawner());
            async move { Ok(Value::Null) }
        })
    };
    let wrong = Task::new("wrong", |ctx| async move {
        ctx.spawn("step", "mine")?;
        Ok(Value::Null)
    });
    let flow = Flow::new("f")
        .task(plan)
        .task(wrong)
        .task(step(&Calls::default(), &Arc::default()));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    let why = reason(&store, &report.run_id, "wrong");
    assert!(why.contains("`wrong` cannot spawn `step`"), "{why}");

    let spawner = kept.lock().unwrap().take().unwrap();
    let late = spawner.spawn("step", "late").unwrap_err().to_string();
    assert!(late.contains("the attempt of `plan` is over"), "{late}");
}

#[tokio::test]
async fn the_cache_keeps_the_instances_and_not_the_task_that_spawned_them() {
    let store = TempStore::new();
    let calls = Calls::default();
    let flow = || {
        Flow::new("f")
            .task(plan(|_| &["read", "write"]).cache(true))
            .task(step(&calls, &Arc::default()).cache(true))
            .task(report_task())
    };
    for _ in 0..2 {
        let report = engine(&store).run(&flow(), json!({})).await.unwrap();
        assert_eq!(report.outputs["report"], json!(["READ", "WRITE"]));
    }
    assert_eq!(calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn secrets_stay_out_of_what_a_task_spawns() {
    let store = TempStore::new();
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("token");
    std::fs::write(&file, "s3cr3t-value").unwrap();
    let plan = Task::new("plan", |ctx| async move {
        let token = ctx.secret("token")?.expose().to_owned();
        ctx.spawn("step", format!("use {token}"))?;
        Ok(Value::Null)
    });
    let flow = Flow::new("f")
        .task(plan.secret("token", SecretRef::file(&file)))
        .task(step(&Calls::default(), &Arc::default()));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    let output = report.outputs["step"].to_string();
    assert!(!output.contains("S3CR3T-VALUE"), "{output}");
}

#[tokio::test]
async fn cancelling_the_spawned_task_first_cancels_what_comes_later() {
    let store = TempStore::new();
    let calls = Calls::default();
    let slow = Task::new("plan", |ctx| async move {
        ctx.log("started");
        tokio::time::sleep(Duration::from_millis(300)).await;
        ctx.spawn("step", "read")?;
        Ok(Value::Null)
    });
    let flow = Flow::new("f")
        .task(slow)
        .task(step(&calls, &Arc::default()))
        .task(report_task());
    let engine = engine(&store);
    let cancel = async {
        loop {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let Ok(open) = Store::open(&store.0) else {
                continue;
            };
            let runs = open.runs(1, RunFilter::default()).unwrap();
            let Some(run) = runs.first() else { continue };
            let states = open.task_states(&run.id).unwrap();
            if states.iter().any(|t| t.state == TaskState::Running) {
                return request(&store, &run.id, Control::Cancel, "step");
            }
        }
    };
    let params = json!({});
    let (report, ()) = tokio::join!(engine.run(&flow, params), cancel);
    let report = report.unwrap();
    assert_eq!(report.state, RunState::Cancelled);
    assert_eq!(state(&report, "plan"), TaskState::Done);
    assert_eq!(state(&report, "step[0]"), TaskState::Cancelled);
    assert!(calls.lock().unwrap().is_empty());

    request(&store, &report.run_id, Control::Retry, "step");
    let report = engine.resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["report"], json!(["READ"]));
}

/// Stops the run again and again after a growing time, so that the stops fall
/// before, during and after each step spawns the next. The first plan is
/// rejected, so they also fall around the steps it leaves behind.
#[tokio::test]
async fn a_run_stopped_at_any_moment_ends_with_every_output() {
    let expected = json!([40, 30, 20, 10, 0]);
    for round in 0..15 {
        let store = TempStore::new();
        let flow = countdown(true);
        let run = engine(&store);
        let _ = tokio::time::timeout(Duration::from_millis(round), run.run(&flow, json!({}))).await;
        let runs = Store::open(&store.0)
            .unwrap()
            .runs(1, RunFilter::default())
            .unwrap();
        // Stopped before the run existed, so there is nothing to resume.
        let Some(run) = runs.first() else { continue };
        let mut stop = 1;
        loop {
            let engine = engine(&store);
            let resumed = engine.resume(&flow, &run.id);
            match tokio::time::timeout(Duration::from_millis(stop), resumed).await {
                Ok(Ok(report)) => {
                    assert_eq!(report.state, RunState::Succeeded);
                    assert_eq!(report.outputs["report"], expected, "round {round}");
                    let states = report.tasks.values();
                    let ran = states.filter(|state| state.succeeded()).count();
                    assert_eq!(ran, 8, "round {round}");
                    break;
                }
                // It had already ended when it was stopped.
                Ok(Err(Error::RunFinished(_, state))) => {
                    assert_eq!(state, RunState::Succeeded);
                    break;
                }
                Ok(Err(err)) => panic!("round {round}: {err}"),
                Err(_) => stop += 1,
            }
        }
        assert_intact(&store, &run.id);
    }
}

#[test]
fn a_flow_that_spawns_wrongly_is_refused_before_it_runs() {
    let noop = |name: &str| Task::new(name, |_| async { Ok(Value::Null) });
    let step = || noop("step").spawned(by_plan());
    let cases = [
        (vec![step()], "unknown `plan`"),
        (
            vec![noop("step").spawned(Spawned::by(["step"], "name"))],
            "can always spawn more of itself",
        ),
        (
            vec![noop("step").spawned(Spawned::by([""; 0], "name"))],
            "no task spawns `step`",
        ),
        (
            vec![noop("plan"), step().run_if(RunIf::AllDone)],
            "spawned task `step` cannot have a run_if",
        ),
        (
            vec![noop("plan"), step().map(Map::over("plan", "one"))],
            "both mapped and spawned",
        ),
        (
            vec![noop("plan"), noop("name"), step().after(["name"])],
            "reads its element as `name`",
        ),
        (
            vec![noop("plan"), noop("step[0]"), step()],
            "named like an instance",
        ),
        (vec![noop("plan").after(["step"]), step()], "cycle"),
    ];
    for (tasks, expected) in cases {
        let flow = tasks.into_iter().fold(Flow::new("f"), Flow::task);
        let err = flow.check().unwrap_err().to_string();
        assert!(err.contains(expected), "{err}");
    }
    let flow = Flow::new("f").task(noop("plan")).task(step());
    assert!(flow.to_mermaid().contains("plan --> step"));
}

/// Limit: only catches a graph that grows far slower than it should.
#[tokio::test]
async fn two_thousand_instances_run_in_seconds() {
    let store = TempStore::new();
    let many = Task::new("plan", |ctx| async move {
        for step in 0..2_000 {
            ctx.spawn("step", format!("s{step}"))?;
        }
        Ok(Value::Null)
    });
    let flow = Flow::new("f")
        .max_parallel(16)
        .task(many)
        .task(step(&Calls::default(), &Arc::default()));
    let started = Instant::now();
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["step"].as_array().unwrap().len(), 2_000);
    // Every change of state is written to disk, which is slower on Windows.
    let limit = if cfg!(windows) { 240 } else { 60 };
    assert!(started.elapsed() < Duration::from_secs(limit));
}

/// Every value that a task spawns is stored at once, which reads the key of the
/// run first. That has to wait for its turn like any other write.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_goes_on_while_somebody_else_writes_all_the_time() {
    let store = TempStore::in_file();
    let (calls, broken) = (Calls::default(), Arc::default());
    let flow = Flow::new("busy")
        .task(plan(|_| &["a", "b"]))
        .task(step(&calls, &broken));
    Store::open(&store.0).unwrap();

    let over = Arc::new(AtomicBool::new(false));
    let writer = std::thread::spawn({
        let (path, over) = (store.0.clone(), Arc::clone(&over));
        move || {
            let conn = rusqlite::Connection::open(path).unwrap();
            conn.busy_timeout(Duration::from_secs(5)).unwrap();
            while !over.load(Ordering::Relaxed) {
                conn.execute_batch("BEGIN IMMEDIATE").unwrap();
                std::thread::sleep(Duration::from_millis(5));
                conn.execute_batch("COMMIT").unwrap();
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    });
    let mut reports = Vec::new();
    for _ in 0..5 {
        reports.push(engine(&store).run(&flow, Value::Null).await);
    }
    over.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    for report in reports {
        assert_eq!(report.unwrap().state, RunState::Succeeded);
    }
}
