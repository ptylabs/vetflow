//! Inputs a careful user would not write but a real one does: names in any
//! script or with SQL in them, JSON as deep as the store allows and deeper,
//! large outputs and flows with thousands of tasks.

mod common;

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{Engine, Error, Flow, RunFilter, RunState, Store, Task, TaskState};

/// `levels` arrays nested inside each other around a number.
fn nested(levels: usize) -> Value {
    let mut value = json!(1);
    for _ in 0..levels {
        value = json!([value]);
    }
    value
}

#[tokio::test]
async fn task_names_in_any_script_or_with_sql_in_them_are_kept_as_written() {
    let store = TempStore::new();
    let long = "n".repeat(10_000);
    let names = [
        "ñandú report",
        "日本語のタスク",
        "🚀 launch",
        "x'); DROP TABLE runs;--",
        "line\nbreak",
        long.as_str(),
    ];
    let mut flow = Flow::new("odd names");
    for name in names {
        let output = json!(name);
        flow = flow.task(Task::new(name, move |_| {
            let output = output.clone();
            async move { Ok(output) }
        }));
    }
    let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);

    let store = Store::open(&store.0).unwrap();
    for name in names {
        let done = store
            .history(&report.run_id)
            .unwrap()
            .into_iter()
            .find(|e| e.task.as_deref() == Some(name) && e.state == "done")
            .unwrap();
        assert_eq!(
            store
                .get_blob(&report.run_id, &done.output.unwrap())
                .unwrap(),
            json!(name)
        );
    }
}

#[tokio::test]
async fn the_deepest_output_the_store_reads_back_comes_out_of_the_cache() {
    let store = TempStore::new();
    let deepest = nested(127);
    let value = deepest.clone();
    let flow = Flow::new("f").task(
        Task::new("deep", move |_| {
            let value = value.clone();
            async move { Ok(value) }
        })
        .cache(true),
    );
    for _ in 0..2 {
        let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
        assert_eq!(report.outputs["deep"], deepest);
    }
}

#[tokio::test]
async fn floats_come_back_from_the_store_bit_for_bit() {
    let store = TempStore::new();
    // Each of these read back one bit off before exact float parsing was on.
    let floats: [f64; 3] = [
        3.0318594544552594e-81,
        1.823068700026078e-191,
        8.02854915222967e-264,
    ];
    let flow = Flow::new("f").task(Task::new(
        "floats",
        move |_| async move { Ok(json!(floats)) },
    ));
    let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();

    let store = Store::open(&store.0).unwrap();
    let done = store
        .history(&report.run_id)
        .unwrap()
        .into_iter()
        .find(|e| e.state == "done")
        .unwrap();
    let stored = store
        .get_blob(&report.run_id, &done.output.unwrap())
        .unwrap();
    let read: Vec<f64> = serde_json::from_value(stored).unwrap();
    for (wrote, read) in floats.iter().zip(&read) {
        assert_eq!(
            wrote.to_bits(),
            read.to_bits(),
            "{wrote} came back as {read}"
        );
    }
}

#[tokio::test]
async fn an_output_too_deep_to_read_back_fails_the_task_once_and_breaks_nothing() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(
        Task::new("deep", |_| async { Ok(nested(128)) })
            .retries(3)
            .cache(true),
    );
    for _ in 0..2 {
        let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
        assert_eq!(report.state, RunState::Failed);
        assert_eq!(report.tasks["deep"], TaskState::Failed);
        let history = Store::open(&store.0)
            .unwrap()
            .history(&report.run_id)
            .unwrap();
        let failures: Vec<_> = history
            .iter()
            .filter(|e| e.task.as_deref() == Some("deep") && e.state == "failed")
            .collect();
        assert_eq!(failures.len(), 1, "trying again gives the same value");
        assert!(
            failures[0]
                .reason
                .as_deref()
                .unwrap()
                .contains("deeper than")
        );
    }
}

#[tokio::test]
async fn params_too_deep_to_read_back_are_refused_before_a_run_exists() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(Task::new("a", |_| async { Ok(json!(1)) }));
    let err = Engine::new(&store.0)
        .run(&flow, nested(128))
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::TooDeep(_)), "{err}");
    let runs = Store::open(&store.0)
        .unwrap()
        .runs(10, RunFilter::default())
        .unwrap();
    assert!(runs.is_empty());
}

#[tokio::test]
async fn a_large_output_is_stored_whole_and_noted() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(Task::new("big", |_| async {
        Ok(Value::String("x".repeat(20_000_000)))
    }));
    let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
    let store = Store::open(&store.0).unwrap();
    let done = store
        .history(&report.run_id)
        .unwrap()
        .into_iter()
        .find(|e| e.state == "done")
        .unwrap();
    assert!(
        done.reason.is_some(),
        "the history says why the store grows"
    );
    let output = store
        .get_blob(&report.run_id, &done.output.unwrap())
        .unwrap();
    assert_eq!(output.as_str().map(str::len), Some(20_000_000));
}

#[tokio::test]
async fn thousands_of_tasks_side_by_side_or_in_one_chain_all_finish() {
    let store = TempStore::new();
    let mut wide = Flow::new("wide");
    let mut chain = Flow::new("chain").task(Task::new("t0", |_| async { Ok(json!(0)) }));
    for i in 0..2000 {
        wide = wide.task(Task::new(format!("t{i}"), |_| async { Ok(json!(1)) }));
    }
    for i in 1..2000 {
        let previous = format!("t{}", i - 1);
        chain = chain.task(
            Task::new(format!("t{i}"), move |ctx| {
                let previous = previous.clone();
                async move { Ok(json!(ctx.input::<i64>(&previous)? + 1)) }
            })
            .after([format!("t{}", i - 1)]),
        );
    }
    let report = Engine::new(&store.0).run(&wide, json!({})).await.unwrap();
    assert_eq!(report.outputs.len(), 2000);
    let report = Engine::new(&store.0).run(&chain, json!({})).await.unwrap();
    assert_eq!(report.outputs["t1999"], json!(1999));
}
