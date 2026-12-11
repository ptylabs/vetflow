//! Read API of the store, as used by the CLI.

mod common;

use common::TempStore;
use serde_json::json;
use vetflow_core::{Engine, Error, Flow, Store, Task, TaskError};

#[tokio::test]
async fn history_lists_every_transition_in_order() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(
        Task::new("flaky", |ctx| async move {
            if ctx.attempt == 1 {
                return Err(TaskError::msg("first try fails"));
            }
            Ok(json!("ok"))
        })
        .retries(1),
    );
    let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();

    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let rows: Vec<_> = history
        .iter()
        .map(|e| {
            (
                e.task.as_deref(),
                e.attempt,
                e.state.as_str(),
                e.actor.as_str(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            (None, 0, "running", "scheduler"),
            (Some("flaky"), 0, "pending", "scheduler"),
            (Some("flaky"), 1, "running", "scheduler"),
            (Some("flaky"), 1, "pending", "policy"),
            (Some("flaky"), 2, "running", "scheduler"),
            (Some("flaky"), 2, "done", "scheduler"),
            (None, 0, "succeeded", "scheduler"),
        ]
    );
    assert!(
        history[3]
            .reason
            .as_deref()
            .unwrap()
            .contains("first try fails")
    );
    assert!(history[5].output.is_some());
    assert!(
        history
            .windows(2)
            .all(|w| w[0].seq < w[1].seq && w[0].at <= w[1].at)
    );
}

#[tokio::test]
async fn resolve_run_accepts_unique_prefixes_only() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(Task::new("t", |_| async { Ok(json!(null)) }));
    let engine = Engine::new(&store.0);
    let a = engine.run(&flow, json!({})).await.unwrap().run_id;
    let b = engine.run(&flow, json!({})).await.unwrap().run_id;
    let s = Store::open(&store.0).unwrap();

    assert_eq!(s.resolve_run(&a).unwrap(), a);
    let shared = a.chars().zip(b.chars()).take_while(|(x, y)| x == y).count();
    assert_eq!(s.resolve_run(&b[..=shared].to_lowercase()).unwrap(), b);
    assert!(matches!(
        s.resolve_run(&a[..shared]),
        Err(Error::AmbiguousRun(_))
    ));
    assert!(matches!(s.resolve_run("ZZZZ"), Err(Error::RunNotFound(_))));
    assert!(matches!(s.resolve_run("01%"), Err(Error::RunNotFound(_))));
    assert!(matches!(s.resolve_run(""), Err(Error::RunNotFound(_))));
}
