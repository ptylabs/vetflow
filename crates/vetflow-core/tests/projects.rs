//! Several projects sharing one store keep their runs, cache and schedules
//! apart.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::json;
mod common;

use common::TempStore;
use vetflow_core::{
    CancellationToken, Daemon, Engine, Error, Flow, RunFilter, RunState, Schedule, Store, Task,
};

/// A flow called `etl` in `project` whose cached task counts its calls.
fn etl(project: &str, calls: &Arc<AtomicUsize>) -> Flow {
    let counter = Arc::clone(calls);
    Flow::new("etl").in_project(project).task(
        Task::new("extract", move |_| {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(json!([1, 2, 3]))
            }
        })
        .cache(true),
    )
}

#[tokio::test]
async fn flows_with_the_same_name_in_two_projects_do_not_share_the_cache() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let calls = Arc::new(AtomicUsize::new(0));

    engine
        .run(&etl("weather", &calls), json!({}))
        .await
        .unwrap();
    engine.run(&etl("sales", &calls), json!({})).await.unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "each project computes its own"
    );

    engine
        .run(&etl("weather", &calls), json!({}))
        .await
        .unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "a project still hits its own cache"
    );
}

#[tokio::test]
async fn runs_are_listed_with_their_project_and_filtered_by_it() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let calls = Arc::new(AtomicUsize::new(0));
    let weather = engine
        .run(&etl("weather", &calls), json!({}))
        .await
        .unwrap();
    let sales = engine.run(&etl("sales", &calls), json!({})).await.unwrap();

    let s = Store::open(&store.0).unwrap();
    let all: Vec<_> = s
        .runs(10, RunFilter::default())
        .unwrap()
        .into_iter()
        .map(|r| (r.id, r.project))
        .collect();
    assert_eq!(
        all,
        [
            (sales.run_id.clone(), "sales".to_string()),
            (weather.run_id.clone(), "weather".to_string())
        ]
    );
    let only_weather = s
        .runs(
            10,
            RunFilter {
                project: Some("weather"),
                flow: Some("etl"),
                ..RunFilter::default()
            },
        )
        .unwrap();
    assert_eq!(only_weather.len(), 1);
    assert_eq!(only_weather[0].id, weather.run_id);
    assert_eq!(s.run_info(&sales.run_id).unwrap().project, "sales");
}

#[tokio::test]
async fn a_run_is_only_continued_by_the_flow_of_its_own_project() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let calls = Arc::new(AtomicUsize::new(0));
    let run = engine
        .run(&etl("weather", &calls), json!({}))
        .await
        .unwrap();

    match engine.resume(&etl("sales", &calls), &run.run_id).await {
        Err(Error::InvalidFlow(message)) => assert!(message.contains("weather"), "{message}"),
        other => panic!("expected InvalidFlow, got {other:?}"),
    }
}

#[test]
fn a_flow_belongs_to_the_running_program_unless_told_otherwise() {
    let program = std::env::current_exe().unwrap();
    let program = program.file_stem().unwrap().to_str().unwrap();
    assert_eq!(Flow::new("etl").project(), program);
    assert_eq!(Flow::new("etl").in_project("weather").project(), "weather");
}

#[tokio::test]
async fn a_flow_with_an_empty_project_is_refused() {
    let store = TempStore::new();
    let flow = Flow::new("etl")
        .in_project("")
        .task(Task::new("one", |_| async { Ok(json!(1)) }));
    assert!(matches!(
        Engine::new(&store.0).run(&flow, json!({})).await,
        Err(Error::InvalidFlow(_))
    ));
}

#[tokio::test]
async fn one_daemon_runs_the_schedules_of_same_named_flows_in_two_projects() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let every_second = || Schedule::cron("* * * * * *", "UTC").unwrap();
    let shutdown = CancellationToken::new();
    let daemon = Daemon::new(Engine::new(&store.0).poll_interval(Duration::from_millis(10)))
        .tick(Duration::from_millis(20))
        .flow(etl("weather", &calls), [every_second()])
        .flow(etl("sales", &calls), [every_second()]);
    let task = tokio::spawn(daemon.run(shutdown.clone()));

    let s = Store::open(&store.0).unwrap();
    let succeeded = |project: &str| {
        s.runs(
            100,
            RunFilter {
                project: Some(project),
                ..RunFilter::default()
            },
        )
        .unwrap()
        .iter()
        .filter(|r| r.state == Some(RunState::Succeeded))
        .count()
    };
    for _ in 0..500 {
        if succeeded("weather") >= 1 && succeeded("sales") >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    task.await.unwrap().unwrap();
    assert!(succeeded("weather") >= 1, "weather ran on schedule");
    assert!(succeeded("sales") >= 1, "sales ran on schedule");
}
