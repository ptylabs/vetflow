//! Read API of the store, as used by the CLI.

mod common;

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{Engine, Error, Flow, RunFilter, RunState, Store, Task, TaskError};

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
async fn runs_lists_newest_first_and_filters_in_the_query() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let task = || Task::new("t", |_| async { Ok(json!(null)) });
    let failing = || Task::new("t", |_| async { Err::<Value, _>(TaskError::msg("no")) });
    let a1 = engine
        .run(&Flow::new("a").task(task()), json!({}))
        .await
        .unwrap()
        .run_id;
    let b1 = engine
        .run(&Flow::new("b").task(failing()), json!({}))
        .await
        .unwrap()
        .run_id;
    let a2 = engine
        .run(&Flow::new("a").task(failing()), json!({}))
        .await
        .unwrap()
        .run_id;
    let s = Store::open(&store.0).unwrap();
    let ids = |limit: u32, filter: RunFilter<'_>| {
        let runs = s.runs(limit, filter).unwrap();
        runs.into_iter().map(|r| r.id).collect::<Vec<_>>()
    };
    let flow = |name| RunFilter {
        flow: Some(name),
        ..RunFilter::default()
    };
    let failed = RunFilter {
        state: Some(RunState::Failed),
        ..RunFilter::default()
    };

    assert_eq!(
        ids(10, RunFilter::default()),
        [a2.clone(), b1.clone(), a1.clone()]
    );
    assert_eq!(ids(10, flow("a")), [a2.clone(), a1.clone()]);
    assert_eq!(ids(1, flow("a")), std::slice::from_ref(&a2));
    assert!(ids(10, flow("missing")).is_empty());

    assert_eq!(ids(10, failed), [a2.clone(), b1.clone()]);
    // The limit counts matching runs, so the newest failed run of `b` is
    // found even behind a newer run of `a`.
    let failed_b = RunFilter {
        flow: Some("b"),
        ..failed
    };
    assert_eq!(ids(1, failed_b), [b1]);
    let succeeded = RunFilter {
        state: Some(RunState::Succeeded),
        ..RunFilter::default()
    };
    assert_eq!(ids(10, succeeded), [a1]);

    let since = |at| RunFilter {
        since: Some(at),
        ..failed
    };
    assert_eq!(ids(10, since(0)).len(), 2);
    assert!(ids(10, since(i64::MAX)).is_empty());
}
