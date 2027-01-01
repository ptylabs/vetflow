//! Pools limit how many tasks run at once across runs and processes that share
//! a store.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{
    Engine, Error, Flow, Map, Pool, RunFilter, RunState, Store, Task, TaskError, Verdict,
};

const CHILD_STORE: &str = "VETFLOW_POOL_STORE";

/// The tasks that started and ended, in order.
type Events = Arc<Mutex<Vec<String>>>;

fn engine(store: &Path) -> Engine {
    Engine::new(store)
        .poll_interval(Duration::from_millis(10))
        .lease(Duration::from_secs(1))
}

/// Works for `ms` and notes when.
fn call(events: &Events, name: &str, ms: u64, slots: u32) -> Task {
    let events = events.clone();
    let note = move |event: &str, task: &str| {
        events.lock().unwrap().push(format!("{event} {task}"));
    };
    Task::new(name, move |ctx| {
        let note = note.clone();
        async move {
            note("start", &ctx.task);
            tokio::time::sleep(Duration::from_millis(ms)).await;
            note("end", &ctx.task);
            Ok(Value::Null)
        }
    })
    .pool(Pool::new("api", slots))
}

fn only_run(store: &Store) -> Option<String> {
    let runs = store.runs(1, RunFilter::default()).unwrap();
    runs.into_iter().next().map(|run| run.id)
}

fn most_at_once(events: &Events) -> usize {
    let (mut now, mut most) = (0_usize, 0);
    for event in events.lock().unwrap().iter() {
        now = match event.starts_with("start") {
            true => now + 1,
            false => now - 1,
        };
        most = most.max(now);
    }
    most
}

#[tokio::test]
async fn runs_that_share_a_pool_never_go_past_its_slots() {
    let (store, events) = (TempStore::new(), Events::default());
    drop(Store::open(&store.0).unwrap());
    let flow = |name: &str| {
        (0..4).fold(Flow::new(name), |flow, i| {
            flow.task(call(&events, &format!("{name}-{i}"), 40, 2))
        })
    };
    let (a, b) = (flow("a"), flow("b"));
    // With the usual lease, which a disk that stops for a moment does not let lapse.
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    let (a, b) = tokio::join!(engine.run(&a, json!({})), engine.run(&b, json!({})));
    assert_eq!(a.unwrap().state, RunState::Succeeded);
    assert_eq!(b.unwrap().state, RunState::Succeeded);
    assert_eq!(events.lock().unwrap().len(), 16);
    assert_eq!(most_at_once(&events), 2);
}

#[tokio::test]
async fn a_long_run_does_not_keep_a_short_one_waiting_until_it_ends() {
    let (store, events) = (TempStore::new(), Events::default());
    let many = Flow::new("many")
        .task(Task::new("list", |_| async {
            Ok(json!((0..20).collect::<Vec<_>>()))
        }))
        .task(call(&events, "each", 30, 1).map(Map::over("list", "item")));
    let one = Flow::new("one").task(call(&events, "single", 30, 1));
    let engine = engine(&store.0);
    let late = async {
        while events.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        engine.run(&one, json!({})).await
    };
    let (many, one) = tokio::join!(engine.run(&many, json!({})), late);
    assert_eq!(many.unwrap().state, RunState::Succeeded);
    assert_eq!(one.unwrap().state, RunState::Succeeded);
    let events = events.lock().unwrap();
    let turn = events.iter().position(|e| e == "start single").unwrap();
    assert!(turn <= 8, "it got its turn after {turn} events");
}

#[tokio::test]
async fn waiting_for_a_slot_is_pending_and_not_part_of_the_timeout() {
    let (store, events) = (TempStore::new(), Events::default());
    let limit = Duration::from_millis(400);
    let flow = Flow::new("etl")
        .task(call(&events, "a", 250, 1).timeout(limit))
        .task(call(&events, "b", 250, 1).timeout(limit))
        .task(call(&events, "c", 250, 1).timeout(limit));
    let look = async {
        while events.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let s = Store::open(&store.0).unwrap();
        let run = only_run(&s).unwrap();
        let states = s.task_states(&run).unwrap();
        let pending = states.iter().filter(|t| t.state.as_str() == "pending");
        assert_eq!(pending.count(), 2);
        let waits = s.pool_waits(&run).unwrap();
        assert_eq!(waits.len(), 1);
        assert_eq!(
            (waits[0].pool.as_str(), waits[0].task.as_str()),
            ("api", "b")
        );
        run
    };
    let engine = engine(&store.0);
    let (report, run) = tokio::join!(engine.run(&flow, json!({})), look);
    assert_eq!(report.unwrap().state, RunState::Succeeded);
    let s = Store::open(&store.0).unwrap();
    assert_eq!(s.pool_waits(&run).unwrap(), []);
}

#[tokio::test]
async fn an_attempt_that_fails_or_times_out_frees_its_slot() {
    let store = TempStore::new();
    let pool = || Pool::new("api", 1);
    let flow = Flow::new("etl")
        .task(
            Task::new("fails", |ctx| async move {
                match ctx.attempt {
                    1 => Err(TaskError::msg("not yet")),
                    _ => Ok(Value::Null),
                }
            })
            .retries(1)
            .retry_delay(Duration::from_millis(50))
            .pool(pool()),
        )
        .task(
            Task::new("hangs", |_| std::future::pending())
                .timeout(Duration::from_millis(50))
                .pool(pool()),
        )
        .task(Task::new("last", |_| async { Ok(Value::Null) }).pool(pool()));
    let engine = engine(&store.0);
    let work = engine.run(&flow, json!({}));
    let report = tokio::time::timeout(Duration::from_secs(10), work);
    let report = report.await.expect("a slot was never freed").unwrap();
    let states: Vec<&str> = report.tasks.values().map(|state| state.as_str()).collect();
    assert_eq!(states, ["done", "failed", "done"]);
}

#[tokio::test]
async fn a_rate_holds_for_every_stretch_of_time_and_for_later_runs() {
    let store = TempStore::new();
    let started = Arc::new(Mutex::new(Vec::new()));
    let every = Duration::from_secs(1);
    let flow = (0..4).fold(Flow::new("ask"), |flow, i| {
        let started = started.clone();
        let task = Task::new(format!("ask-{i}"), move |_| {
            started.lock().unwrap().push(Instant::now());
            async { Ok(Value::Null) }
        });
        flow.task(task.pool(Pool::rate("model", 3, every)))
    });
    for _ in 0..2 {
        // The second run has an engine of its own, as after a restart.
        let report = engine(&store.0).run(&flow, json!({})).await.unwrap();
        assert_eq!(report.state, RunState::Succeeded);
    }
    let started = started.lock().unwrap();
    assert_eq!(started.len(), 8);
    // The body starts after the store counted it, and how long after depends on
    // the machine.
    let late = Duration::from_millis(400);
    for four in started.windows(4) {
        assert!(four[3] - four[0] + late >= every, "{:?}", four[3] - four[0]);
    }
}

/// A task that makes three calls at the same time, each in a turn of `pool`.
fn three_calls(events: &Events, name: &str, pool: Pool, ms: u64) -> Task {
    let events = events.clone();
    Task::new(name, move |ctx| {
        let (events, pool) = (events.clone(), pool.clone());
        async move {
            let call = async |i: u8| {
                ctx.step("call", i, async |_, _| {
                    let _turn = ctx.turn(&pool).await?;
                    events.lock().unwrap().push(format!("start {i}"));
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                    events.lock().unwrap().push(format!("end {i}"));
                    Ok(i)
                })
                .await
            };
            let all = tokio::try_join!(call(1), call(2), call(3))?;
            Ok(json!([all.0, all.1, all.2]))
        }
    })
}

#[tokio::test]
async fn the_calls_of_a_task_take_turns_that_do_not_count_for_its_timeout() {
    let (store, events) = (TempStore::new(), Events::default());
    let pool = Pool::new("api", 1);
    // Three calls of a second one after another, in each of two tasks. The last one
    // to end takes six, three of them its own, and the rest of the limit is for a
    // slow disk.
    let task = |name: &str| {
        three_calls(&events, name, pool.clone(), 1000).timeout(Duration::from_millis(5500))
    };
    let flow = Flow::new("f").task(task("a")).task(task("b"));
    let started = Instant::now();
    let report = engine(&store.0).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded, "{report:?}");
    assert!(started.elapsed() >= Duration::from_secs(6));
    assert_eq!(events.lock().unwrap().len(), 12);
    assert_eq!(most_at_once(&events), 1);
}

#[tokio::test]
async fn the_time_of_the_calls_themselves_still_counts_for_the_timeout() {
    let (store, events) = (TempStore::new(), Events::default());
    let slow = three_calls(&events, "slow", Pool::new("api", 3), 5_000);
    let flow = Flow::new("f").task(slow.timeout(Duration::from_millis(200)));
    let report = engine(&store.0).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);

    // The slots of the attempt that timed out are free.
    let next = three_calls(&events, "next", Pool::new("api", 1), 1);
    let next = Flow::new("next").task(next.timeout(Duration::from_secs(5)));
    let report = engine(&store.0).run(&next, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded, "{report:?}");
}

#[tokio::test]
async fn calls_keep_to_a_rate_and_stored_answers_take_no_turn() {
    let (store, starts) = (TempStore::new(), Arc::new(Mutex::new(Vec::new())));
    let every = Duration::from_millis(400);
    let times = starts.clone();
    let task = Task::new("ask", move |ctx| {
        let times = times.clone();
        async move {
            let pool = Pool::rate("model", 2, every);
            for i in 0..4 {
                ctx.step("call", i, async |_, _| {
                    let _turn = ctx.turn(&pool).await?;
                    times.lock().unwrap().push(Instant::now());
                    Ok(i)
                })
                .await?;
            }
            match ctx.attempt {
                1 => Err(TaskError::msg("after its calls")),
                _ => Ok(Value::Null),
            }
        }
    })
    .retries(1);
    let flow = Flow::new("f").task(task);
    let report = engine(&store.0).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let starts = starts.lock().unwrap();
    assert_eq!(starts.len(), 4);
    for three in starts.windows(3) {
        let apart = three[2] - three[0];
        // The first may be noted late, when the machine is slow.
        assert!(apart >= every.mul_f32(0.75), "{apart:?}");
    }
}

#[tokio::test]
async fn a_call_cannot_take_a_turn_of_the_pool_its_task_is_in() {
    let (store, events) = (TempStore::new(), Events::default());
    let task = three_calls(&events, "a", Pool::new("api", 1), 1).pool(Pool::new("api", 1));
    let report = engine(&store.0)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert_eq!(report.state, RunState::Failed);
    let s = Store::open(&store.0).unwrap();
    let history = s.history(&report.run_id).unwrap();
    let reasons: Vec<&str> = history.iter().filter_map(|e| e.reason.as_deref()).collect();
    assert!(
        reasons[0].contains("the task itself is in the pool `api`"),
        "{reasons:?}"
    );
}

#[tokio::test]
async fn verifiers_take_turns_of_the_pool_that_their_tasks_run_in() {
    let (store, events) = (TempStore::new(), Events::default());
    let pool = Pool::new("api", 1);
    let task = |name: &str| {
        let (of_check, pool_of_check) = (events.clone(), pool.clone());
        call(&events, name, 100, 1).verify("judge", move |check| {
            let (events, pool) = (of_check.clone(), pool_of_check.clone());
            async move {
                let _turn = check.turn(&pool).await?;
                events.lock().unwrap().push("start judge".into());
                tokio::time::sleep(Duration::from_millis(100)).await;
                events.lock().unwrap().push("end judge".into());
                Ok(Verdict::Pass)
            }
        })
    };
    let flow = Flow::new("f")
        .task(task("a"))
        .task(task("b"))
        .task(task("c"));
    let report = engine(&store.0).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded, "{report:?}");
    assert_eq!(events.lock().unwrap().len(), 12);
    assert_eq!(most_at_once(&events), 1);
}

#[tokio::test]
async fn the_time_of_a_verdict_leaves_out_what_it_waited() {
    let store = TempStore::new();
    let (held, holding) = tokio::sync::oneshot::channel();
    let held = Arc::new(Mutex::new(Some(held)));
    let holder = Task::new("holder", move |ctx| {
        let held = held.clone();
        async move {
            let _turn = ctx.turn(&Pool::new("api", 1)).await?;
            let _ = held.lock().unwrap().take().unwrap().send(());
            tokio::time::sleep(Duration::from_millis(1_500)).await;
            Ok(Value::Null)
        }
    });
    let holding = Arc::new(Mutex::new(Some(holding)));
    let checked = Task::new("checked", move |_| {
        let holding = holding.lock().unwrap().take().unwrap();
        async move {
            holding.await.unwrap();
            Ok(Value::Null)
        }
    })
    .verify("judge", |check| async move {
        let _turn = check.turn(&Pool::new("api", 1)).await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(Verdict::Pass)
    });
    let started = Instant::now();
    let flow = Flow::new("f").task(holder).task(checked);
    let report = engine(&store.0).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded, "{report:?}");
    assert!(started.elapsed() >= Duration::from_millis(1_500));
    let s = Store::open(&store.0).unwrap();
    let took = s.verdicts(&report.run_id).unwrap()[0].took_ms;
    assert!((50..1_000).contains(&took), "{took} ms");
}

#[test]
fn a_pool_that_makes_no_sense_is_refused() {
    for (pool, why) in [
        (Pool::new("", 1), "without a name"),
        (Pool::new("api", 0), "without slots"),
        (Pool::rate("api", 0, Duration::from_secs(1)), "no task can"),
        (
            Pool::new("api", 1).and_rate(1, Duration::ZERO),
            "no task can",
        ),
    ] {
        let task = Task::new("a", |_| async { Ok(Value::Null) }).pool(pool);
        let refused = Flow::new("etl").task(task).check();
        assert!(
            matches!(&refused, Err(Error::InvalidFlow(msg)) if msg.contains(why)),
            "{refused:?}"
        );
    }
}

/// Not a test of its own, but the process that the next one starts and kills
/// while its task has the only slot.
#[test]
fn pool_child() {
    let Some(store) = std::env::var_os(CHILD_STORE).map(PathBuf::from) else {
        return;
    };
    let flow = Flow::new("holder").task(call(&Events::default(), "hold", 60_000, 1));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime
        .block_on(engine(&store).run(&flow, json!({})))
        .unwrap();
}

/// Kills the child even when an assertion fails first.
struct Holder(Child);

impl Drop for Holder {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slot_of_a_killed_process_is_free_once_its_lease_lapses() {
    let (store, events) = (TempStore::new(), Events::default());
    drop(Store::open(&store.0).unwrap());
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["pool_child", "--exact", "--nocapture"])
        .env(CHILD_STORE, &store.0)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let holder = Holder(child);
    let deadline = Instant::now() + Duration::from_secs(20);
    let holds = || {
        let s = Store::open(&store.0).unwrap();
        let run = only_run(&s)?;
        let states = s.task_states(&run).unwrap();
        states
            .iter()
            .any(|t| t.state.as_str() == "running")
            .then_some(())
    };
    while holds().is_none() {
        assert!(Instant::now() < deadline, "the child never took the slot");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let flow = Flow::new("next").task(call(&events, "next", 1, 1));
    let (engine, seen) = (engine(&store.0), events.clone());
    let next = tokio::spawn(async move { engine.run(&flow, json!({})).await });
    // Longer than the lease, which the living process keeps renewing.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(seen.lock().unwrap().is_empty(), "two had the only slot");
    drop(holder);
    let report = tokio::time::timeout(Duration::from_secs(10), next);
    let report = report.await.expect("the slot was never freed");
    assert_eq!(report.unwrap().unwrap().state, RunState::Succeeded);
}
