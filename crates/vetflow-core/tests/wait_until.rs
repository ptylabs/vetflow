//! Tasks that ask from time to time whether something is ready.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{
    CancellationToken, Control, Daemon, Engine, Flow, Map, OnReject, Replay, RunFilter, RunState,
    Spawned, Store, Task, TaskError, TaskState, Verdict, WaitUntil,
};

const MS: Duration = Duration::from_millis(1);

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// Something that is ready the `ready`th time that anyone asks.
#[derive(Clone)]
struct Outside {
    asked: Arc<AtomicU32>,
    ready: u32,
}

impl Outside {
    fn ready_at(ready: u32) -> Self {
        Self {
            asked: Arc::default(),
            ready,
        }
    }

    fn never() -> Self {
        Self::ready_at(u32::MAX)
    }

    fn asked(&self) -> u32 {
        self.asked.load(Ordering::SeqCst)
    }

    fn task(&self, wait: WaitUntil) -> Task {
        let outside = self.clone();
        Task::wait_until("file", wait, move |_| {
            let asked = outside.asked.fetch_add(1, Ordering::SeqCst) + 1;
            let found = (asked >= outside.ready).then(|| json!(format!("{asked}.csv")));
            async move { Ok(found) }
        })
    }

    fn flow(&self, wait: WaitUntil) -> Flow {
        let load = Task::new("load", |ctx| async move { ctx.input::<Value>("file") });
        Flow::new("f")
            .in_project("p")
            .task(self.task(wait))
            .task(load.after(["file"]))
    }
}

fn open(store: &TempStore) -> Store {
    Store::open(&store.0).unwrap()
}

/// The states and reasons that a task had, or the run with `None`.
fn moves(store: &TempStore, run: &str, task: Option<&str>) -> Vec<(String, String)> {
    let history = open(store).history(run).unwrap().into_iter();
    let of_task = history.filter(|entry| entry.task.as_deref() == task);
    of_task
        .map(|entry| (entry.state, entry.reason.unwrap_or_default()))
        .collect()
}

fn states(store: &TempStore, run: &str, task: Option<&str>) -> Vec<String> {
    let moves = moves(store, run, task).into_iter();
    moves.map(|(state, _)| state).collect()
}

fn only_run(store: &TempStore) -> String {
    let runs = open(store).runs(10, RunFilter::default()).unwrap();
    assert_eq!(runs.len(), 1);
    runs[0].id.clone()
}

async fn until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..1_500 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn it_asks_until_it_finds_something_and_the_history_does_not_grow() {
    let (store, outside) = (TempStore::new(), Outside::ready_at(12));
    let flow = outside.flow(WaitUntil::every(5 * MS));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["load"], json!("12.csv"));
    assert_eq!(outside.asked(), 12);
    let run = &report.run_id;
    let of_file = moves(&store, run, Some("file"));
    let of_file: Vec<_> = of_file.iter().map(|(s, r)| (&s[..], &r[..])).collect();
    let waits = "waiting for an answer, asked every 5ms";
    assert_eq!(
        of_file,
        [
            ("pending", ""),
            ("waiting", waits),
            ("running", ""),
            ("done", "")
        ]
    );
    assert_eq!(states(&store, run, None), ["running", "succeeded"]);
    assert_eq!(open(&store).verify(run).unwrap(), None);
    assert_eq!(open(&store).asks(run).unwrap(), []);
}

#[tokio::test]
async fn when_the_time_is_up_it_asks_once_more_and_a_retry_begins_again() {
    let (store, outside) = (TempStore::new(), Outside::ready_at(3));
    // It asks at once and when the time is up, long before the next hour.
    let hourly = WaitUntil::every(Duration::from_secs(3600)).within(200 * MS);
    let (engine, flow) = (engine(&store), outside.flow(hourly));
    let report = engine.run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(outside.asked(), 2);
    let run = report.run_id;
    let (_, why) = moves(&store, &run, Some("file")).pop().unwrap();
    assert_eq!(why, "it was not ready in time, asked every 3600s");

    let mut s = open(&store);
    s.request(&run, Control::Retry, Some("file"), "ana", None)
        .unwrap();
    let report = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(report.outputs["load"], json!("3.csv"));
}

#[tokio::test]
async fn a_question_that_ends_after_the_time_is_up_is_not_the_last_one() {
    let store = TempStore::new();
    let asked = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&asked);
    let wait = WaitUntil::every(Duration::from_secs(3600)).within(50 * MS);
    // It arrives while the first question, which does not see it, takes too long.
    let ask = Task::wait_until("file", wait, move |_| {
        let nth = counter.fetch_add(1, Ordering::SeqCst) + 1;
        async move {
            tokio::time::sleep(100 * MS).await;
            Ok((nth == 2).then(|| json!("there")))
        }
    });
    let flow = Flow::new("f").task(ask);
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(asked.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn the_time_that_is_left_outlives_the_process() {
    let (store, outside) = (TempStore::new(), Outside::never());
    let limit = Duration::from_secs(3);
    let flow = outside.flow(WaitUntil::every(20 * MS).within(limit));
    let started = Instant::now();
    let died = engine(&store);
    tokio::select! {
        _ = died.run(&flow, json!({})) => panic!("it goes on asking"),
        () = until("some questions", || outside.asked() > 2) => {}
    }
    let run = only_run(&store);
    let before = open(&store).asks(&run).unwrap().remove(0);
    // Nobody has it for a while, which counts too.
    tokio::time::sleep(limit / 10).await;

    let asked = outside.asked();
    let watch = async {
        until("another question", || outside.asked() > asked).await;
        open(&store).asks(&run).unwrap().remove(0)
    };
    let engine = engine(&store);
    let resumed = tokio::time::timeout(limit * 5, engine.resume(&flow, &run));
    let (report, after) = tokio::join!(resumed, watch);
    let report = report.expect("its time began again");
    assert_eq!((after.since, after.until), (before.since, before.until));
    assert_eq!(report.unwrap().state, RunState::Failed);
    assert!(started.elapsed() >= limit);
    let expected = ["pending", "waiting", "running", "failed"];
    assert_eq!(states(&store, &run, Some("file")), expected);
}

#[tokio::test]
async fn an_error_uses_the_retries_and_not_more_time() {
    let store = TempStore::new();
    let asked = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&asked);
    let wait = WaitUntil::every(5 * MS).within(Duration::from_secs(60));
    let ask = Task::wait_until("file", wait, move |ctx| {
        let nth = counter.fetch_add(1, Ordering::SeqCst) + 1;
        async move {
            match nth {
                3 | 5 => Err(TaskError::msg("the server is down")),
                7 => Ok(Some(json!(ctx.attempt))),
                _ => Ok(None),
            }
        }
    });
    let flow = |retries| {
        let ask = ask.clone().retries(retries).retry_delay(5 * MS);
        Flow::new("f").task(ask)
    };
    let report = engine(&store).run(&flow(2), json!({})).await.unwrap();
    assert_eq!(report.outputs["file"], json!(3));
    let once = ["waiting", "running", "pending"];
    let expected = [
        &["pending"],
        &once[..],
        &once[..],
        &["waiting", "running", "done"],
    ];
    let run = &report.run_id;
    assert_eq!(states(&store, run, Some("file")), expected.concat());

    asked.store(0, Ordering::SeqCst);
    let report = engine(&store).run(&flow(1), json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let (_, why) = moves(&store, &report.run_id, Some("file")).pop().unwrap();
    assert_eq!(why, "the server is down");
}

#[tokio::test]
async fn other_tasks_take_its_place_while_it_waits() {
    let store = TempStore::new();
    let done = Arc::new(AtomicU32::new(0));
    let (sees, counts) = (Arc::clone(&done), done);
    // It is only ready once the others, which need the only place, have ended.
    let wait = Task::wait_until("wait", WaitUntil::every(5 * MS), move |_| {
        let ready = sees.load(Ordering::SeqCst) == 3;
        async move { Ok(ready.then(|| json!("ready"))) }
    });
    let mut flow = Flow::new("f").max_parallel(1).task(wait);
    for name in ["a", "b", "c"] {
        let counts = Arc::clone(&counts);
        flow = flow.task(Task::new(name, move |_| {
            let counts = Arc::clone(&counts);
            async move {
                tokio::time::sleep(20 * MS).await;
                counts.fetch_add(1, Ordering::SeqCst);
                Ok(Value::Null)
            }
        }));
    }
    let run = tokio::time::timeout(Duration::from_secs(20), async {
        engine(&store).run(&flow, json!({})).await
    });
    let report = run.await.expect("it held the place").unwrap();
    assert_eq!(report.state, RunState::Succeeded);
}

/// A daemon with the flow, until the token is cancelled.
fn serve(
    store: &TempStore,
    flow: Flow,
) -> (
    CancellationToken,
    impl Future<Output = Result<(), vetflow_core::Error>>,
) {
    let stop = CancellationToken::new();
    let daemon = Daemon::new(engine(store)).tick(20 * MS).flow(flow, []);
    let running = tokio::spawn(daemon.run(stop.clone()));
    (stop, async { running.await.unwrap() })
}

#[tokio::test]
async fn a_daemon_leaves_the_run_until_it_is_time_to_ask() {
    let (store, outside) = (TempStore::new(), Outside::ready_at(2));
    let every = Duration::from_millis(5_500);
    let flow = || outside.flow(WaitUntil::every(every));
    let (stop, stopped) = serve(&store, flow());
    until("the daemon", || {
        !open(&store).served_flows().unwrap().is_empty()
    })
    .await;
    let run = open(&store)
        .start("p", "f", &json!({}), "ana", false)
        .unwrap();
    let state = || open(&store).run_state(&run).unwrap();
    until("it to wait", || state() == Some(RunState::Waiting)).await;
    let asked = Instant::now();
    let before = open(&store).history(&run).unwrap().len();
    tokio::time::sleep(300 * MS).await;
    assert_eq!(outside.asked(), 1);
    assert_eq!(open(&store).history(&run).unwrap().len(), before);
    // Nobody has it, so another daemon can go on with it.
    stop.cancel();
    stopped.await.unwrap();
    let (stop, stopped) = serve(&store, flow());
    until("it to end", || state() == Some(RunState::Succeeded)).await;
    assert!(asked.elapsed() > every - 500 * MS, "{:?}", asked.elapsed());
    assert_eq!(outside.asked(), 2);
    stop.cancel();
    stopped.await.unwrap();
    let of_run = ["running", "waiting", "running", "succeeded"];
    // The first one is the row of who started it.
    assert!(states(&store, &run, None).ends_with(&of_run.map(String::from)));
    assert_eq!(open(&store).verify(&run).unwrap(), None);
}

#[tokio::test]
async fn a_daemon_keeps_a_run_that_asks_again_soon_and_leaves_a_paused_one_alone() {
    let (store, outside) = (TempStore::new(), Outside::never());
    let flow = outside.flow(WaitUntil::every(10 * MS));
    let (stop, stopped) = serve(&store, flow);
    until("the daemon", || {
        !open(&store).served_flows().unwrap().is_empty()
    })
    .await;
    let run = open(&store)
        .start("p", "f", &json!({}), "ana", false)
        .unwrap();
    until("some questions", || outside.asked() > 10).await;
    let state = || open(&store).run_state(&run).unwrap();
    assert_eq!(state(), Some(RunState::Running));

    let ask = |control| {
        open(&store)
            .request(&run, control, None, "ana", None)
            .unwrap()
    };
    ask(Control::Pause);
    until("the pause", || state() == Some(RunState::Paused)).await;
    tokio::time::sleep(100 * MS).await;
    let (asked, before) = (outside.asked(), open(&store).history(&run).unwrap().len());
    tokio::time::sleep(300 * MS).await;
    assert_eq!(outside.asked(), asked);
    assert_eq!(open(&store).history(&run).unwrap().len(), before);
    ask(Control::Resume);
    until("it to ask again", || outside.asked() > asked + 3).await;

    // A stopped daemon leaves it as one that waits, for the next one.
    stop.cancel();
    stopped.await.unwrap();
    assert_eq!(state(), Some(RunState::Waiting));
    ask(Control::Cancel);
    let flow = outside.flow(WaitUntil::every(10 * MS));
    let report = engine(&store).resume(&flow, &run).await.unwrap();
    assert_eq!(report.state, RunState::Cancelled);
    assert_eq!(report.tasks["file"], TaskState::Cancelled);
    assert_eq!(open(&store).asks(&run).unwrap(), []);
}

#[tokio::test]
async fn a_question_can_be_stopped_in_the_middle() {
    let store = TempStore::new();
    let asked = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&asked);
    let wait = Task::wait_until("slow", WaitUntil::every(5 * MS), move |_| {
        let first = counter.fetch_add(1, Ordering::SeqCst) == 0;
        async move {
            if first {
                std::future::pending::<()>().await;
            }
            Ok(Some(json!("ready")))
        }
    });
    let (engine, flow) = (engine(&store), Flow::new("f").in_project("p").task(wait));
    let pause = async {
        until("a question", || asked.load(Ordering::SeqCst) == 1).await;
        let run = only_run(&store);
        open(&store)
            .request(&run, Control::PauseHard, None, "ana", None)
            .unwrap();
        run
    };
    let (report, run) = tokio::join!(engine.run(&flow, json!({})), pause);
    assert_eq!(report.unwrap().state, RunState::Paused);
    assert_eq!(states(&store, &run, Some("slow")), ["pending", "waiting"]);
    open(&store)
        .request(&run, Control::Resume, None, "ana", None)
        .unwrap();
    let report = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(asked.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn each_instance_waits_for_its_own_and_a_verifier_can_ask_for_another() {
    let store = TempStore::new();
    let list = Task::new("names", |_| async { Ok(json!([1, 2, 3])) });
    let asked = Arc::new(AtomicU32::new(0));
    let arrive = Task::wait_until("arrive", WaitUntil::every(5 * MS), move |ctx| {
        let nth = asked.fetch_add(1, Ordering::SeqCst);
        async move {
            let name: u32 = ctx.input("name")?;
            Ok((nth > name * 5).then(|| json!([name, nth])))
        }
    })
    .map(Map::over("names", "name"))
    .verify("late enough", |ctx| async move {
        Ok(match ctx.output[1].as_u64() > Some(20) {
            true => Verdict::Pass,
            false => Verdict::Reject("too early".into()),
        })
    })
    .on_reject(OnReject::Retry(100));
    let flow = Flow::new("f").task(list).task(arrive);
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let names = report.outputs["arrive"].as_array().unwrap().iter();
    let names: Vec<_> = names.map(|found| found[0].clone()).collect();
    assert_eq!(names, [1, 2, 3]);
}

#[tokio::test]
async fn what_has_its_answer_no_longer_asks_while_the_run_waits_for_a_person() {
    let (store, outside) = (TempStore::new(), Outside::ready_at(2));
    let publish = Task::new("publish", |_| async { Ok(json!("draft")) });
    let flow = outside
        .flow(WaitUntil::every(5 * MS))
        .task(publish.after(["load"]).approve("ana"));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);
    // Otherwise a daemon would take the run again and again.
    assert_eq!(open(&store).asks(&report.run_id).unwrap(), []);
}

#[tokio::test]
async fn a_replay_takes_what_the_run_found() {
    let (store, outside) = (TempStore::new(), Outside::ready_at(3));
    let (engine, flow) = (engine(&store), outside.flow(WaitUntil::every(5 * MS)));
    let report = engine.run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let run = report.run_id;
    for replay in [Replay::new(), Replay::new().live()] {
        let again = engine.replay(&flow, &run, replay).await.unwrap();
        assert_eq!(again.outputs["load"], json!("3.csv"));
    }
    assert_eq!(outside.asked(), 3, "nobody asked again");

    let limit = WaitUntil::every(5 * MS).within(100 * MS);
    let flow = Outside::never().flow(limit);
    let run = engine.run(&flow, json!({})).await.unwrap().run_id;
    let again = engine.replay(&flow, &run, Replay::new()).await.unwrap();
    assert_eq!(again.state, RunState::Failed);
    let (_, why) = moves(&store, &again.run_id, Some("file")).pop().unwrap();
    assert_eq!(why, format!("it was never ready in run {run}"));
}

#[tokio::test]
async fn what_makes_no_sense_is_refused() {
    let task = || Outside::never().task(WaitUntil::every(MS));
    let spawned = Task::new("part", |_| async { Ok(Value::Null) });
    let spawned = spawned.spawned(Spawned::by(["file"], "n"));
    for (flow, why) in [
        (
            Flow::new("f").task(task().timeout(MS)),
            "use `WaitUntil::within`",
        ),
        (Flow::new("f").task(task().cache(true)), "a cache entry"),
        (Flow::new("f").task(task().on("gpu")), "a machine"),
        (
            Flow::new("f").task(Outside::never().task(WaitUntil::every(Duration::ZERO))),
            "wait some time",
        ),
        (
            Flow::new("f").task(task()).task(spawned),
            "cannot be spawned by `file`",
        ),
    ] {
        let err = flow.check().unwrap_err().to_string();
        assert!(err.contains(why), "{err}");
    }

    let store = TempStore::new();
    let steps = Task::wait_until("file", WaitUntil::every(MS), |ctx| async move {
        ctx.step("look", (), |_, _| async { Ok(Some(json!(1))) })
            .await
    });
    let flow = Flow::new("f").task(steps.retries(5));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let (_, why) = moves(&store, &report.run_id, Some("file")).pop().unwrap();
    assert!(why.contains("cannot make the step `look`"), "{why}");
}
