mod common;

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{Engine, Error, Flow, Pruned, RunFilter, RunState, Store, Task, TaskError};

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

#[tokio::test]
async fn prune_deletes_old_finished_runs_with_their_outputs_and_cache() {
    let store = TempStore::in_file();
    let engine = Engine::new(&store.0).poll_interval(std::time::Duration::from_millis(10));
    let output = |name: &str, value: Value| {
        Task::new(name, move |_| {
            let value = value.clone();
            async move { Ok(value) }
        })
    };
    // Old runs. `shared` gives the same output as the new run below, and
    // `cached` puts its output in the cache. Every run keeps its own copy of
    // what it made.
    let only_old = engine
        .run(
            &Flow::new("old").task(output("t", json!("only old"))),
            json!({}),
        )
        .await
        .unwrap();
    engine
        .run(
            &Flow::new("shared").task(output("t", json!("shared"))),
            json!({}),
        )
        .await
        .unwrap();
    engine
        .run(
            &Flow::new("cached").task(output("t", json!("cached")).cache(true)),
            json!({}),
        )
        .await
        .unwrap();
    let failing = Task::new("t", |ctx| async move {
        ctx.log("about to fail");
        Err::<Value, _>(TaskError::msg("no"))
    });
    engine
        .run(&Flow::new("failed").task(failing), json!({}))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let cutoff = jiff::Timestamp::now().as_millisecond();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    engine
        .run(
            &Flow::new("new").task(output("t", json!("shared"))),
            json!({}),
        )
        .await
        .unwrap();

    // An old run that is still going.
    let (release, wait) = tokio::sync::oneshot::channel::<()>();
    let wait = std::sync::Mutex::new(Some(wait));
    let blocked = Flow::new("going").task(Task::new("t", move |_| {
        let wait = wait.lock().unwrap().take();
        async move {
            if let Some(wait) = wait {
                let _ = wait.await;
            }
            Ok(Value::Null)
        }
    }));
    let going = tokio::spawn({
        let engine = engine.clone();
        async move { engine.run(&blocked, json!({})).await.unwrap() }
    });
    let mut s = Store::open(&store.0).unwrap();
    while s.runs(10, RunFilter::default()).unwrap().len() < 6 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let blob_count = || {
        let conn = rusqlite::Connection::open(&store.0).unwrap();
        conn.query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let blobs_before = blob_count();

    // Counted as if every finished run were old: all five of them and the
    // four outputs they made.
    let would = s.prune(i64::MAX, true).unwrap();
    assert_eq!(
        would,
        Pruned {
            runs: 5,
            blobs: 4,
            events: 0
        }
    );
    assert_eq!(
        s.runs(10, RunFilter::default()).unwrap().len(),
        6,
        "a dry run deletes nothing"
    );
    assert_eq!(blob_count(), blobs_before);

    // Every finished run before the cutoff goes with its outputs. `new` keeps
    // its own copy of `shared`, and the run still going is never touched.
    let pruned = s.prune(cutoff, false).unwrap();
    assert_eq!(
        pruned,
        Pruned {
            runs: 4,
            blobs: 3,
            events: 0
        }
    );
    assert!(matches!(
        s.run_info(&only_old.run_id),
        Err(Error::RunNotFound(_))
    ));
    let left: Vec<_> = s
        .runs(10, RunFilter::default())
        .unwrap()
        .into_iter()
        .map(|r| r.flow)
        .collect();
    assert_eq!(left, ["going", "new"]);
    assert_eq!(blob_count(), blobs_before - 3);
    assert_eq!(
        engine
            .run(
                &Flow::new("cached").task(output("t", json!("fresh")).cache(true)),
                json!({})
            )
            .await
            .unwrap()
            .outputs["t"],
        json!("fresh"),
        "a pruned run takes its cache entries with it, so the task runs again"
    );

    // With no age limit at all, the run still going is the only one left.
    s.prune(i64::MAX, false).unwrap();
    let left: Vec<_> = s
        .runs(10, RunFilter::default())
        .unwrap()
        .into_iter()
        .map(|r| r.flow)
        .collect();
    assert_eq!(left, ["going"]);

    release.send(()).unwrap();
    going.await.unwrap();
}
