//! Backfills on a real store. They run what is missing, once, and go on where
//! they were after a stop.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value, json};
mod common;

use common::TempStore;
use vetflow_core::{Backfill, Covered, Engine, Flow, RunFilter, RunState, Store, Task, TaskError};

/// The days whose task ran, in order.
type Ran = Arc<Mutex<Vec<String>>>;

/// A flow that fails on `bad` and never ends on `stuck`.
fn load(ran: &Ran, bad: &'static str, stuck: &'static str) -> Flow {
    let ran = ran.clone();
    Flow::new("load").task(Task::new("load", move |ctx| {
        let ran = ran.clone();
        async move {
            let day = ctx.params["interval_start"].as_str().unwrap()[..10].to_owned();
            ran.lock().unwrap().push(day.clone());
            if day == stuck {
                std::future::pending::<()>().await;
            }
            if day == bad {
                return Err(TaskError::msg("the source has no such day"));
            }
            Ok(json!(day))
        }
    }))
}

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0)
        .poll_interval(Duration::from_millis(10))
        .lease(Duration::from_millis(300))
}

fn four_days() -> Backfill {
    Backfill::new("2026-11-01", "2026-11-04", "1d").unwrap()
}

fn states(intervals: &[Covered]) -> Vec<RunState> {
    let runs = intervals.iter().map(|covered| covered.run.as_ref());
    runs.map(|run| run.unwrap().1).collect()
}

fn take(ran: &Ran) -> Vec<String> {
    std::mem::take(&mut *ran.lock().unwrap())
}

#[tokio::test]
async fn it_runs_only_the_intervals_that_did_not_succeed_yet() {
    use RunState::{Failed, Succeeded};
    let (store, ran) = (TempStore::new(), Ran::default());

    let first = engine(&store)
        .backfill(&load(&ran, "2026-11-02", ""), &four_days())
        .await
        .unwrap();
    // The day that fails does not stop the ones after it.
    assert_eq!(states(&first), [Succeeded, Failed, Succeeded, Succeeded]);
    assert_eq!(take(&ran).len(), 4);
    let (run, _) = first[0].run.as_ref().unwrap();
    let params = Store::open(&store.0).unwrap().params(run).unwrap();
    assert_eq!(
        params,
        json!({
            "interval_start": "2026-11-01T00:00:00+00:00",
            "interval_end": "2026-11-02T00:00:00+00:00",
        })
    );

    let flow = load(&ran, "", "");
    let again = engine(&store).backfill(&flow, &four_days()).await.unwrap();
    assert_eq!(states(&again), [Succeeded; 4]);
    assert_eq!(take(&ran), ["2026-11-02"]);
    assert_eq!(again[0], first[0]);

    // Other params are other work, and `force` does all of it again.
    let shop = Map::from_iter([("shop".to_owned(), Value::from("north"))]);
    let north = four_days().params(shop);
    engine(&store).backfill(&flow, &north).await.unwrap();
    assert_eq!(take(&ran).len(), 4);
    let forced = four_days().force();
    engine(&store).backfill(&flow, &forced).await.unwrap();
    assert_eq!(take(&ran).len(), 4);
}

#[tokio::test]
async fn it_continues_the_run_it_was_stopped_in() {
    let (store, ran) = (TempStore::new(), Ran::default());
    {
        let (engine, flow, days) = (engine(&store), load(&ran, "", "2026-11-02"), four_days());
        let second_day_runs = async {
            while ran.lock().unwrap().len() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            _ = engine.backfill(&flow, &days) => panic!("the second day never ends"),
            () = second_day_runs => {}
        }
    }
    assert_eq!(take(&ran), ["2026-11-01", "2026-11-02"]);

    let flow = load(&ran, "", "");
    let done = engine(&store).backfill(&flow, &four_days()).await.unwrap();
    assert_eq!(states(&done), [RunState::Succeeded; 4]);
    assert_eq!(take(&ran), ["2026-11-02", "2026-11-03", "2026-11-04"]);
    let runs = Store::open(&store.0)
        .unwrap()
        .runs(10, RunFilter::default())
        .unwrap();
    assert_eq!(runs.len(), 4);
}

#[tokio::test]
async fn it_executes_as_many_runs_at_once_as_it_was_told() {
    let store = TempStore::new();
    let now = Arc::new(Mutex::new((0, 0)));
    let seen = now.clone();
    let flow = Flow::new("load").task(Task::new("load", move |_| {
        let now = now.clone();
        async move {
            {
                let mut now = now.lock().unwrap();
                now.0 += 1;
                now.1 = now.1.max(now.0);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            now.lock().unwrap().0 -= 1;
            Ok(Value::Null)
        }
    }));
    let days = Backfill::new("2026-11-01", "2026-11-06", "1d").unwrap();
    engine(&store)
        .backfill(&flow, &days.parallel(2))
        .await
        .unwrap();
    assert_eq!(seen.lock().unwrap().1, 2);
}
