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

#[tokio::test]
async fn runs_lists_newest_first_and_filters_by_flow() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let task = || Task::new("t", |_| async { Ok(json!(null)) });
    let a1 = engine
        .run(&Flow::new("a").task(task()), json!({}))
        .await
        .unwrap()
        .run_id;
    let b1 = engine
        .run(&Flow::new("b").task(task()), json!({}))
        .await
        .unwrap()
        .run_id;
    let a2 = engine
        .run(&Flow::new("a").task(task()), json!({}))
        .await
        .unwrap()
        .run_id;
    let s = Store::open(&store.0).unwrap();

    let ids =
        |runs: Vec<vetflow_core::RunSummary>| runs.into_iter().map(|r| r.id).collect::<Vec<_>>();
    assert_eq!(
        ids(s.runs(10, None, None).unwrap()),
        [a2.clone(), b1, a1.clone()]
    );
    assert_eq!(ids(s.runs(10, None, Some("a")).unwrap()), [a2.clone(), a1]);
    assert_eq!(ids(s.runs(1, None, Some("a")).unwrap()), [a2]);
    assert!(s.runs(10, None, Some("missing")).unwrap().is_empty());
    assert!(
        s.runs(10, None, None)
            .unwrap()
            .iter()
            .all(|r| r.state == Some(vetflow_core::RunState::Succeeded))
    );
}
