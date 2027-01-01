//! Verifiers that compare an output with those of earlier runs.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{
    Control, Engine, Flow, OnReject, Replay, RunReport, RunState, Store, Task, TaskError, Usual,
    Verdict,
};

/// A task that returns how many rows it loaded, which the test changes.
#[derive(Clone, Default)]
struct Rows(Arc<AtomicU64>);

impl Rows {
    fn task(&self) -> Task {
        let rows = self.clone();
        Task::new("load", move |_| {
            let now = rows.0.load(Ordering::SeqCst);
            async move { Ok(json!({ "rows": now })) }
        })
    }

    async fn run(&self, store: &TempStore, flow: &Flow, rows: u64, params: Value) -> RunReport {
        self.0.store(rows, Ordering::SeqCst);
        Engine::new(&store.0).run(flow, params).await.unwrap()
    }
}

fn count(output: &Value) -> Result<f64, TaskError> {
    output["rows"]
        .as_f64()
        .ok_or_else(|| TaskError::msg("no rows"))
}

/// What the verifiers said about the run, as (passed, feedback).
fn said(store: &TempStore, report: &RunReport) -> Vec<(bool, String)> {
    let verdicts = Store::open(&store.0)
        .unwrap()
        .verdicts(&report.run_id)
        .unwrap();
    let said = verdicts.into_iter();
    said.map(|v| (v.passed, v.feedback.unwrap_or_default()))
        .collect()
}

fn approve(store: &TempStore, run: &RunReport, task: &str) {
    Store::open(&store.0)
        .unwrap()
        .request(&run.run_id, Control::Approve, Some(task), "ana", None)
        .unwrap();
}

#[tokio::test]
async fn a_number_far_from_the_usual_is_rejected() {
    let (store, rows) = (TempStore::new(), Rows::default());
    let task = rows.task().usual("rows", Usual::within(0.4), count);
    let flow = Flow::new("f").task(task);

    for (n, now) in [100, 110, 90].into_iter().enumerate() {
        let report = rows.run(&store, &flow, now, json!({})).await;
        assert_eq!(report.state, RunState::Succeeded);
        let few = format!("{now}, with too few earlier runs to compare, {n} of 3");
        assert_eq!(said(&store, &report), [(true, few)]);
    }

    let bad = rows.run(&store, &flow, 59, json!({})).await;
    assert_eq!(bad.state, RunState::Failed);
    let far = "59 is more than 40% away from the usual 100, the median of 3 earlier runs";
    assert_eq!(said(&store, &bad), [(false, far.into())]);

    // The bad one did not become the new normal, and the median of four is between two.
    let good = rows.run(&store, &flow, 61, json!({})).await;
    assert_eq!(
        said(&store, &good),
        [(true, "61, and the usual is 100".into())]
    );
    let next = rows.run(&store, &flow, 130, json!({})).await;
    assert_eq!(
        said(&store, &next),
        [(true, "130, and the usual is 95".into())]
    );
}

#[tokio::test]
async fn a_person_can_accept_a_new_normal() {
    let (store, rows) = (TempStore::new(), Rows::default());
    let usual = Usual::within(0.1).last(1).at_least(1);
    let task = rows.task().usual("rows", usual, count);
    let flow = Flow::new("f").task(task.on_reject(OnReject::Escalate));
    rows.run(&store, &flow, 100, json!({})).await;

    let moved = rows.run(&store, &flow, 500, json!({})).await;
    assert_eq!(moved.state, RunState::Waiting);
    approve(&store, &moved, "load");
    let engine = Engine::new(&store.0);
    let approved = engine.resume(&flow, &moved.run_id).await.unwrap();
    assert_eq!(approved.state, RunState::Succeeded);

    let after = rows.run(&store, &flow, 520, json!({})).await;
    assert_eq!(after.state, RunState::Succeeded);
}

/// A flow whose verifier says which earlier outputs it was given.
fn telling(rows: &Rows, across: &'static [&'static str]) -> Flow {
    let task = rows.task().verify("tell", move |check| async move {
        let earlier = check.earlier(3, across).await?;
        let rows: Vec<&Value> = earlier.iter().map(|output| &output["rows"]).collect();
        Ok(Verdict::Note(json!(rows).to_string()))
    });
    Flow::new("f").task(task)
}

#[tokio::test]
async fn only_runs_with_the_same_params_count() {
    let (store, rows) = (TempStore::new(), Rows::default());
    let flow = telling(&rows, &["day"]);
    let run = async |now: u64, city: &str, day: u32| {
        let report = rows
            .run(&store, &flow, now, json!({ "city": city, "day": day }))
            .await;
        said(&store, &report).pop().unwrap().1
    };
    assert_eq!(run(1, "oslo", 1).await, "[]");
    assert_eq!(run(100, "madrid", 1).await, "[]");
    assert_eq!(run(2, "oslo", 2).await, "[1]");
    assert_eq!(run(3, "oslo", 3).await, "[2,1]");
    assert_eq!(run(4, "oslo", 4).await, "[3,2,1]");
    assert_eq!(run(5, "oslo", 5).await, "[4,3,2]", "only the last three");

    let strict = telling(&rows, &[]);
    let report = rows
        .run(&store, &strict, 6, json!({ "city": "oslo", "day": 2 }))
        .await;
    assert_eq!(said(&store, &report)[0].1, "[2]");
}

#[tokio::test]
async fn a_replay_compares_with_what_its_run_saw() {
    let (store, rows) = (TempStore::new(), Rows::default());
    let flow = telling(&rows, &[]);
    rows.run(&store, &flow, 1, json!({})).await;
    let second = rows.run(&store, &flow, 2, json!({})).await;
    rows.run(&store, &flow, 3, json!({})).await;

    let engine = Engine::new(&store.0);
    let again = engine
        .replay(&flow, &second.run_id, Replay::new())
        .await
        .unwrap();
    assert_eq!(said(&store, &again), [(true, "[1]".into())]);
    // A replay is no earlier run for the next one.
    let fourth = rows.run(&store, &flow, 4, json!({})).await;
    assert_eq!(said(&store, &fourth), [(true, "[3,2,1]".into())]);
}

/// The output was good, and the run was not.
#[tokio::test]
async fn a_run_that_failed_later_does_not_count() {
    let (store, rows) = (TempStore::new(), Rows::default());
    let publish = Task::new("publish", |ctx| async move {
        match ctx.inputs["load"]["rows"] == 1 {
            true => Err(TaskError::msg("no room")),
            false => Ok(Value::Null),
        }
    });
    let flow = telling(&rows, &[]).task(publish.after(["load"]));
    let failed = rows.run(&store, &flow, 1, json!({})).await;
    assert_eq!(failed.state, RunState::Failed);
    let next = rows.run(&store, &flow, 2, json!({})).await;
    assert_eq!(said(&store, &next), [(true, "[]".into())]);
}

#[tokio::test]
async fn a_run_that_was_still_going_does_not_count() {
    let (store, rows) = (TempStore::new(), Rows::default());
    let sign = Task::new("sign", |_| async { Ok(Value::Null) }).approve("ana");
    let flow = telling(&rows, &[]).task(sign);
    let engine = Engine::new(&store.0);
    let first = rows.run(&store, &flow, 1, json!({})).await;
    let second = rows.run(&store, &flow, 2, json!({})).await;
    for run in [&first, &second] {
        approve(&store, run, "sign");
        let ended = engine.resume(&flow, &run.run_id).await.unwrap();
        assert_eq!(ended.state, RunState::Succeeded);
    }
    // By now the first one has succeeded, which the second did not see.
    let again = engine
        .replay(&flow, &second.run_id, Replay::new())
        .await
        .unwrap();
    assert_eq!(said(&store, &again), [(true, "[]".into())]);
}

#[tokio::test]
async fn what_cannot_be_compared_is_said() {
    let (store, rows) = (TempStore::new(), Rows::default());
    let report = rows
        .run(&store, &telling(&rows, &["dya"]), 1, json!({ "day": 1 }))
        .await;
    assert_eq!(report.state, RunState::Failed);
    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let reasons: Vec<String> = history.into_iter().filter_map(|e| e.reason).collect();
    let wrong = "across `dya`, which is not a parameter";
    assert!(reasons.iter().any(|r| r.contains(wrong)), "{reasons:?}");

    // An earlier output with a label that the task no longer has.
    let secret = Flow::new("g").task(rows.task().labels(["pii"]));
    rows.run(&store, &secret, 1, json!({})).await;
    let public = rows.task().usual("rows", Usual::within(0.1), count);
    let report = rows
        .run(&store, &Flow::new("g").task(public), 1, json!({}))
        .await;
    assert_eq!(report.state, RunState::Failed);

    for (usual, why) in [
        (Usual::within(0.0), "within must be over 0, not 0"),
        (Usual::within(0.1).at_least(0), "at_least must be 1 or more"),
        (
            Usual::within(0.1).last(2),
            "looks at the last 2 runs and needs at least 3",
        ),
    ] {
        let flow = Flow::new("f").task(rows.task().usual("rows", usual, count));
        let err = flow.check().unwrap_err().to_string();
        assert!(
            err.contains("task `load` has a wrong verifier `rows`"),
            "{err}"
        );
        assert!(err.contains(why), "{err}");
    }
}
