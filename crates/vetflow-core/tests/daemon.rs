use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{
    After, CancellationToken, Control, Daemon, Engine, Error, Flow, Outcome, Overlap, Replay,
    RunFilter, RunState, Schedule, Store, Task, TaskError, TaskState, WaitUntil,
};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0)
        .poll_interval(Duration::from_millis(10))
        .lease(Duration::from_millis(300))
}

fn daemon(store: &TempStore) -> Daemon {
    Daemon::new(engine(store)).tick(Duration::from_millis(20))
}

/// Polls the store until `done` holds, failing after ten seconds.
async fn wait_for(store: &TempStore, what: &str, done: impl Fn(&Store) -> bool) {
    let s = Store::open(&store.0).unwrap();
    for _ in 0..1_000 {
        if done(&s) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let runs = s.runs(100, RunFilter::default()).unwrap();
    panic!(
        "timed out waiting for {what} with {runs:?} and {:?}",
        s.schedules().unwrap()
    );
}

fn finished_runs(s: &Store) -> Vec<String> {
    s.runs(100, RunFilter::default())
        .unwrap()
        .into_iter()
        .filter(|r| r.state == Some(RunState::Succeeded))
        .map(|r| r.id)
        .collect()
}

#[tokio::test]
async fn starts_runs_on_schedule_and_records_why() {
    let store = TempStore::new();
    let flow = Flow::new("tick").task(Task::new("echo", |ctx| async move {
        Ok(ctx.params["region"].clone())
    }));
    let every_second = Schedule::cron("* * * * * *", "UTC")
        .unwrap()
        .params(json!({ "region": "eu" }));
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(
        daemon(&store)
            .flow(flow, [every_second])
            .run(shutdown.clone()),
    );

    wait_for(&store, "two scheduled runs", |s| {
        finished_runs(s).len() >= 2
    })
    .await;
    shutdown.cancel();
    task.await.unwrap().unwrap();

    let s = Store::open(&store.0).unwrap();
    let run = finished_runs(&s).remove(0);
    let first = s.history(&run).unwrap().remove(0);
    assert_eq!(first.state, "running");
    assert_eq!(
        first.reason.as_deref(),
        Some(r#"cron * * * * * * UTC {"region":"eu"}"#)
    );
    assert_eq!(s.params(&run).unwrap(), json!({ "region": "eu" }));
}

#[tokio::test]
async fn a_schedule_can_give_each_run_the_interval_it_covers() {
    let store = TempStore::new();
    let flow = Flow::new("tick").task(Task::new("echo", |_| async { Ok(Value::Null) }));
    let every_second = Schedule::cron("* * * * * *", "UTC").unwrap().interval();
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(
        daemon(&store)
            .flow(flow, [every_second])
            .run(shutdown.clone()),
    );
    wait_for(&store, "a scheduled run", |s| !finished_runs(s).is_empty()).await;
    shutdown.cancel();
    task.await.unwrap().unwrap();

    let s = Store::open(&store.0).unwrap();
    let params = s.params(&finished_runs(&s)[0]).unwrap();
    let at = |name: &str| -> jiff::Timestamp { params[name].as_str().unwrap().parse().unwrap() };
    let length = at("interval_end").as_second() - at("interval_start").as_second();
    assert_eq!(length, 1);
}

/// A flow that returns its param `value`, or fails when it is null.
fn readings() -> Flow {
    Flow::new("readings").task(Task::new("read", |ctx| async move {
        match &ctx.params["value"] {
            Value::Null => Err(TaskError::msg("no reading")),
            value => Ok(value.clone()),
        }
    }))
}

/// Adds up what two of those runs returned.
fn total() -> Flow {
    Flow::new("total").task(Task::new("add", |ctx| async move {
        let runs = ctx.params["after_runs"].as_array().unwrap().clone();
        let mut sum = 0;
        for run in &runs {
            let value: i64 = ctx.output_of(run.as_str().unwrap(), "read").await?;
            sum += value;
        }
        Ok(json!(sum))
    }))
}

#[tokio::test]
async fn a_flow_starts_after_every_few_runs_of_another_also_while_no_daemon_ran() {
    let store = TempStore::new();
    let serve = || {
        let shutdown = CancellationToken::new();
        let after = After::new("readings", Outcome::Succeeded).count(2);
        let task = tokio::spawn(
            daemon(&store)
                .flow(total(), [Schedule::after(after)])
                .run(shutdown.clone()),
        );
        (shutdown, task)
    };
    let read = async |value: Value| {
        let params = json!({ "value": value });
        engine(&store).run(&readings(), params).await.unwrap();
    };
    let totals = |s: &Store| -> Vec<Value> {
        let filter = RunFilter::default()
            .flow("total")
            .state(RunState::Succeeded);
        let mut runs = s.runs(100, filter).unwrap();
        runs.reverse();
        let output = |run: &str| s.output(run, "add").unwrap().unwrap();
        runs.iter().map(|run| output(&run.id)).collect()
    };

    // It ended before anyone waited for it, so it does not count.
    read(json!(1_000)).await;
    let (shutdown, task) = serve();
    wait_for(&store, "the schedule", |s| {
        !s.schedules().unwrap().is_empty()
    })
    .await;
    read(json!(1)).await;
    read(Value::Null).await;
    read(json!(2)).await;
    wait_for(&store, "the first total", |s| totals(s) == [json!(3)]).await;
    read(json!(4)).await;
    shutdown.cancel();
    task.await.unwrap().unwrap();

    for value in [5, 6, 7] {
        read(json!(value)).await;
    }
    let (shutdown, task) = serve();
    wait_for(&store, "the totals of what it missed", |s| {
        totals(s) == [json!(3), json!(9), json!(13)]
    })
    .await;
    shutdown.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_schedule_repeats_after_its_last_run_ends_and_keeps_count_over_a_restart() {
    let store = TempStore::new();
    let work = Duration::from_millis(300);
    let gap = Duration::from_millis(600);
    let flow = || {
        Flow::new("poll").task(Task::new("work", move |_| async move {
            tokio::time::sleep(work).await;
            Ok(Value::Null)
        }))
    };
    let serve = || {
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(
            daemon(&store)
                .flow(flow(), [Schedule::every_after_end(gap)])
                .run(shutdown.clone()),
        );
        (shutdown, task)
    };
    // The first daemon stops in the middle of a run, which the second finishes.
    let (shutdown, task) = serve();
    wait_for(&store, "the first run", |s| {
        let schedules = s.schedules().unwrap();
        schedules.first().is_some_and(|entry| entry.started == 1)
    })
    .await;
    shutdown.cancel();
    task.await.unwrap().unwrap();
    let (shutdown, task) = serve();
    wait_for(&store, "the runs", |s| finished_runs(s).len() >= 3).await;
    shutdown.cancel();
    task.await.unwrap().unwrap();
    let s = Store::open(&store.0).unwrap();
    let mut runs = finished_runs(&s);
    runs.reverse();
    let times = |run: &String| {
        let history = s.history(run).unwrap();
        (history[0].at, history.last().unwrap().at)
    };
    for two in runs.windows(2) {
        let waited = times(&two[1]).0 - times(&two[0]).1;
        assert!(waited >= 600, "only {waited} ms");
    }
}

#[tokio::test]
async fn a_moment_starts_one_run_and_every_starts_at_once() {
    let store = TempStore::new();
    let flow = |name: &str| Flow::new(name).task(Task::new("a", |_| async { Ok(Value::Null) }));
    // Far enough for a slow machine to have the daemon running by then, since a
    // moment that has passed starts nothing.
    let soon = jiff::Timestamp::now() + Duration::from_secs(3);
    let once = Schedule::at(&soon.to_string(), "UTC").unwrap();
    let hourly = Schedule::every(Duration::from_secs(3_600));
    assert_eq!(hourly.name(), "every 1h");
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(
        daemon(&store)
            .flow(flow("once"), [once])
            .flow(flow("hourly"), [hourly])
            .run(shutdown.clone()),
    );
    wait_for(&store, "both runs", |s| finished_runs(s).len() == 2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    shutdown.cancel();
    task.await.unwrap().unwrap();
    let s = Store::open(&store.0).unwrap();
    assert_eq!(finished_runs(&s).len(), 2);
    let schedules = s.schedules().unwrap();
    let next = schedules[0].next_run.unwrap();
    assert!(next > jiff::Timestamp::now().as_millisecond() + 3_500_000);
    let why = schedules[1].ended_why.as_deref();
    assert_eq!(why, Some("it never comes due again"));
}

#[tokio::test]
async fn relative_schedules_that_make_no_sense_are_refused() {
    let store = TempStore::new();
    let other = |count| Schedule::after(After::new("other", Outcome::Ended).count(count));
    let itself = Schedule::after(After::new("a", Outcome::Ended));
    for (schedule, why) in [
        (Schedule::every(Duration::ZERO), "no time in between"),
        (other(0), "which are none"),
        (itself, "the flow itself"),
        (other(1).interval(), "only a cron has intervals"),
    ] {
        let flow = Flow::new("a").task(Task::new("a", |_| async { Ok(Value::Null) }));
        let run = daemon(&store).flow(flow, [schedule]);
        let refused = run.run(CancellationToken::new()).await;
        assert!(
            matches!(&refused, Err(Error::InvalidSchedule(msg)) if msg.contains(why)),
            "{refused:?}"
        );
    }
}

#[tokio::test]
async fn reading_labelled_data_of_another_run_needs_the_label() {
    let store = TempStore::new();
    let patients = Flow::new("patients")
        .task(Task::new("list", |_| async { Ok(json!(["ana"])) }).labels(["pii"]));
    let report = engine(&store).run(&patients, json!({})).await.unwrap();
    let params = json!({ "run": report.run_id });
    let read = || {
        Task::new("read", |ctx| async move {
            let run = ctx.params["run"].as_str().unwrap();
            ctx.output_of::<Value>(run, "list").await
        })
    };
    let refused = Flow::new("count").task(read());
    let refused = engine(&store).run(&refused, params.clone()).await.unwrap();
    assert_eq!(refused.state, RunState::Failed);
    let s = Store::open(&store.0).unwrap();
    let history = s.history(&refused.run_id).unwrap();
    let reasons: Vec<&str> = history.iter().filter_map(|e| e.reason.as_deref()).collect();
    assert!(reasons[0].contains("the label `pii`"), "{reasons:?}");

    let allowed = Flow::new("count").task(read().labels(["pii"]));
    let allowed = engine(&store).run(&allowed, params).await.unwrap();
    assert_eq!(allowed.outputs["read"], json!(["ana"]));
}

#[tokio::test]
async fn a_task_ends_the_schedule_of_its_run_and_a_restart_leaves_it_ended() {
    let store = TempStore::new();
    let flow = || {
        Flow::new("study").task(Task::new("collect", |ctx| async move {
            ctx.end_schedule();
            Ok(Value::Null)
        }))
    };
    let every_second = || Schedule::cron("* * * * * *", "UTC").unwrap();
    for _ in 0..2 {
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(
            daemon(&store)
                .flow(flow(), [every_second()])
                .run(shutdown.clone()),
        );
        wait_for(&store, "the schedule to end", |s| {
            let schedules = s.schedules().unwrap();
            schedules.first().is_some_and(|s| s.ended_at.is_some())
        })
        .await;
        // Long enough for another occurrence.
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        shutdown.cancel();
        task.await.unwrap().unwrap();
    }
    let s = Store::open(&store.0).unwrap();
    assert_eq!(finished_runs(&s).len(), 1);
    let why = s.schedules().unwrap().remove(0).ended_why.unwrap();
    assert!(why.starts_with("ended by `collect` of run"), "{why}");
}

#[tokio::test]
async fn continues_a_run_left_behind_by_a_crash() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let build = |hang: bool| {
        let calls = calls.clone();
        Flow::new("etl")
            .task(Task::new("extract", move |_| {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(json!(7))
                }
            }))
            .task(
                Task::new("load", move |ctx| async move {
                    if hang {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                    ctx.input::<i64>("extract").map(Value::from)
                })
                .after(["extract"]),
            )
    };
    // A crash, as far as the store can tell: the run future is forgotten
    // without being dropped, so the lease is never given back.
    let e = engine(&store);
    let crashing = build(true);
    let mut run = Box::pin(e.run(&crashing, json!({})));
    let _ = tokio::time::timeout(Duration::from_millis(150), &mut run).await;
    std::mem::forget(run);

    let shutdown = CancellationToken::new();
    let task = tokio::spawn(daemon(&store).flow(build(false), []).run(shutdown.clone()));
    wait_for(&store, "the run to be continued", |s| {
        finished_runs(s).len() == 1
    })
    .await;
    shutdown.cancel();
    task.await.unwrap().unwrap();

    let s = Store::open(&store.0).unwrap();
    let run = finished_runs(&s).remove(0);
    let load = s
        .task_states(&run)
        .unwrap()
        .into_iter()
        .find(|t| t.task == "load")
        .unwrap();
    assert_eq!((load.state, load.attempt), (TaskState::Done, 2));
    assert_eq!(calls.load(Ordering::SeqCst), 1, "extract was already done");
}

#[tokio::test]
async fn a_shutdown_leaves_the_run_for_the_next_daemon() {
    let store = TempStore::new();
    let slow = |secs| {
        Flow::new("slow").task(Task::new("wait", move |_| async move {
            tokio::time::sleep(Duration::from_secs(secs)).await;
            Ok(Value::Null)
        }))
    };
    // The first daemon starts the run from its schedule and is stopped while
    // the task sleeps. Its grace period is shorter than the task.
    let once = Schedule::cron("* * * * * *", "UTC").unwrap();
    let shutdown = CancellationToken::new();
    let first = tokio::spawn(
        daemon(&store)
            .grace(Duration::from_millis(50))
            .flow(slow(60), [once])
            .run(shutdown.clone()),
    );
    let started = |s: &Store| {
        s.runs(100, RunFilter::default())
            .unwrap()
            .into_iter()
            .find_map(|r| {
                let running = s.task_states(&r.id).unwrap()[0].state == TaskState::Running;
                running.then_some(r.id)
            })
    };
    wait_for(&store, "the task to start", |s| started(s).is_some()).await;
    let s = Store::open(&store.0).unwrap();
    let run = started(&s).unwrap();
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert_eq!(s.run_state(&run).unwrap(), Some(RunState::Running));
    let last = s.history(&run).unwrap().pop().unwrap();
    assert_eq!(last.reason.as_deref(), Some("stopped by shutdown"));

    // The next daemon has no schedule and picks the run up straight away.
    let shutdown = CancellationToken::new();
    let second = tokio::spawn(daemon(&store).flow(slow(0), []).run(shutdown.clone()));
    wait_for(&store, "the run to finish", |s| {
        finished_runs(s).contains(&run)
    })
    .await;
    shutdown.cancel();
    second.await.unwrap().unwrap();
}

#[tokio::test]
async fn rejects_a_flow_registered_twice() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(Task::new("a", |_| async { Ok(Value::Null) }));
    let result = daemon(&store)
        .flow(flow.clone(), [])
        .flow(flow, [])
        .run(CancellationToken::new())
        .await;
    assert!(matches!(result, Err(Error::InvalidFlow(m)) if m.contains("twice")));
}

/// Runs a flow every second whose task takes longer, until two runs succeed,
/// and returns the most runs that executed at once.
async fn most_runs_at_once(schedule: Schedule, max_runs: Option<usize>) -> usize {
    let store = TempStore::new();
    let executing = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let (now, peak) = (Arc::clone(&executing), Arc::clone(&most));
    let flow = Flow::new("slow").task(Task::new("work", move |_| {
        let (now, peak) = (Arc::clone(&now), Arc::clone(&peak));
        async move {
            let at_once = now.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(at_once, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(1_500)).await;
            now.fetch_sub(1, Ordering::SeqCst);
            Ok(Value::Null)
        }
    }));
    let mut daemon = daemon(&store).flow(flow, [schedule]);
    if let Some(max) = max_runs {
        daemon = daemon.max_runs(max);
    }
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(daemon.run(shutdown.clone()));
    wait_for(&store, "two finished runs", |s| finished_runs(s).len() >= 2).await;
    shutdown.cancel();
    task.await.unwrap().unwrap();
    most.load(Ordering::SeqCst)
}

fn every_second() -> Schedule {
    Schedule::cron("* * * * * *", "UTC").unwrap()
}

#[tokio::test]
async fn a_schedule_does_not_overlap_its_unfinished_run_by_default() {
    assert_eq!(most_runs_at_once(every_second(), None).await, 1);
    let waiting = every_second().on_overlap(Overlap::Wait);
    assert_eq!(most_runs_at_once(waiting, None).await, 1);
}

#[tokio::test]
async fn overlapping_runs_are_allowed_up_to_the_daemon_limit() {
    let allowed = || every_second().on_overlap(Overlap::Allow);
    assert!(most_runs_at_once(allowed(), None).await >= 2);
    assert_eq!(most_runs_at_once(allowed(), Some(1)).await, 1);
}

#[tokio::test]
async fn an_unfinished_replay_does_not_hold_back_a_schedule() {
    let store = TempStore::in_file();
    let flow = || Flow::new("f").task(Task::new("a", |_| async { Ok(json!(1)) }));
    let first = engine(&store).run(&flow(), json!({})).await.unwrap();
    let replayed = Store::open(&store.0)
        .unwrap()
        .replay(&first.run_id, &Replay::new())
        .unwrap();
    // Another process holds it, so the daemon cannot finish it.
    rusqlite::Connection::open(&store.0)
        .unwrap()
        .execute(
            "UPDATE active_runs SET owner = 'other', lease_until = 9000000000000000
             WHERE run_id = ?1",
            [&replayed],
        )
        .unwrap();
    let every_second = Schedule::cron("* * * * * *", "UTC").unwrap();
    let shutdown = CancellationToken::new();
    let serving = tokio::spawn(
        daemon(&store)
            .flow(flow(), [every_second])
            .run(shutdown.clone()),
    );
    wait_for(&store, "a scheduled run", |s| finished_runs(s).len() > 1).await;
    shutdown.cancel();
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_daemon_executes_a_replay_that_someone_asked_for() {
    let store = TempStore::new();
    let flow = || Flow::new("f").task(Task::new("a", |_| async { Ok(json!(1)) }));
    let first = engine(&store).run(&flow(), json!({})).await.unwrap();
    let asked = Store::open(&store.0)
        .unwrap()
        .replay(&first.run_id, &Replay::new().from("a"))
        .unwrap();
    let shutdown = CancellationToken::new();
    let serving = tokio::spawn(daemon(&store).flow(flow(), []).run(shutdown.clone()));
    wait_for(&store, "the replay", |s| finished_runs(s).contains(&asked)).await;
    shutdown.cancel();
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_run_asked_for_by_hand_needs_a_daemon_that_has_the_flow_free() {
    let store = TempStore::new();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let open = Arc::clone(&gate);
    let flow = Flow::new("report")
        .in_project("p")
        .task(Task::new("build", move |ctx| {
            let gate = Arc::clone(&open);
            async move {
                gate.acquire().await.unwrap().forget();
                Ok(ctx.params["day"].clone())
            }
        }));
    let mut s = Store::open(&store.0).unwrap();
    let params = json!({ "day": "monday" });
    let start =
        |s: &mut Store, flow: &str, alongside| s.start("p", flow, &params, "ana", alongside);
    assert!(matches!(
        start(&mut s, "report", false),
        Err(Error::NotServed { .. })
    ));

    let shutdown = CancellationToken::new();
    let task = tokio::spawn(daemon(&store).flow(flow, []).run(shutdown.clone()));
    wait_for(&store, "the daemon to say what it serves", |s| {
        !s.served_flows().unwrap().is_empty()
    })
    .await;
    assert!(matches!(
        start(&mut s, "other", false),
        Err(Error::NotServed { .. })
    ));
    let first = start(&mut s, "report", false).unwrap();
    let busy = start(&mut s, "report", false).unwrap_err();
    assert!(
        matches!(&busy, Error::FlowBusy { run, .. } if *run == first),
        "{busy}"
    );
    let second = start(&mut s, "report", true).unwrap();
    gate.add_permits(2);
    wait_for(&store, "both runs", |s| finished_runs(s).len() == 2).await;
    shutdown.cancel();
    task.await.unwrap().unwrap();

    let finished = finished_runs(&s);
    assert!(finished.contains(&first) && finished.contains(&second));
    let started = s.history(&first).unwrap().remove(0);
    assert_eq!(started.actor, "user:ana");
    assert_eq!(started.reason.as_deref(), Some("started by hand"));
    assert_eq!(s.params(&first).unwrap(), params);
    assert_eq!(s.served_flows().unwrap(), [], "it stopped serving");
}

/// Runs `flow` with daemons that die each time a body tells that it is `there`, until
/// the run ends or `deaths` of them did. Gives the state of the run.
async fn die_again_and_again(
    store: &TempStore,
    flow: impl Fn() -> Flow,
    there: &tokio::sync::Notify,
    deaths: usize,
) -> RunState {
    // Somebody starts it by hand, and that process is the first to die.
    let (by_hand, first) = (engine(store), flow());
    tokio::select! {
        () = there.notified() => {}
        _ = by_hand.run(&first, json!({})) => panic!("it ended"),
    }
    let s = Store::open(&store.0).unwrap();
    let run = s.runs(1, RunFilter::default()).unwrap().remove(0).id;
    let state = || {
        let s = Store::open(&store.0).unwrap();
        s.run_state(&run).unwrap().unwrap()
    };
    for _ in 0..deaths {
        let daemon = daemon(store).flow(flow(), []);
        let daemon = tokio::spawn(daemon.run(CancellationToken::new()));
        let ended = async {
            while !state().is_terminal() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            () = there.notified() => {}
            () = ended => {}
            () = tokio::time::sleep(Duration::from_secs(10)) => panic!("nothing happened"),
        }
        daemon.abort();
        let _ = daemon.await;
        if state().is_terminal() {
            break;
        }
    }
    state()
}

#[tokio::test]
async fn a_task_that_brings_down_every_daemon_ends_up_failing() {
    let (store, there) = (TempStore::new(), Arc::new(tokio::sync::Notify::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let flow = || {
        let (there, calls) = (there.clone(), calls.clone());
        let task = Task::new("killer", move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            there.notify_one();
            std::future::pending()
        });
        Flow::new("f").task(task.retries(1).retry_delay(Duration::from_millis(1)))
    };
    let state = die_again_and_again(&store, flow, &there, 10).await;
    assert_eq!(state, RunState::Failed);
    // Two are forgiven, the third uses up the retry and the fourth fails it.
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    let s = Store::open(&store.0).unwrap();
    let run = s.runs(1, RunFilter::default()).unwrap().remove(0).id;
    let mut last = s.history(&run).unwrap().into_iter().rev();
    let last = last.find(|entry| entry.task.is_some()).unwrap();
    let reason = last.reason.unwrap();
    assert!(
        reason.contains("the process died again and again"),
        "{reason}"
    );
}

#[tokio::test]
async fn a_question_that_brings_down_every_daemon_fails_its_task() {
    let (store, there) = (TempStore::new(), Arc::new(tokio::sync::Notify::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let flow = || {
        let (there, calls) = (there.clone(), calls.clone());
        let wait = WaitUntil::every(Duration::from_millis(1));
        Flow::new("f").task(Task::wait_until("killer", wait, move |_| {
            // The first ones end, so what counts is how many died in a row.
            let ends = calls.fetch_add(1, Ordering::SeqCst) < 5;
            if !ends {
                there.notify_one();
            }
            async move {
                match ends {
                    true => Ok(None),
                    false => std::future::pending().await,
                }
            }
        }))
    };
    let state = die_again_and_again(&store, flow, &there, 10).await;
    assert_eq!(state, RunState::Failed);
    assert_eq!(calls.load(Ordering::SeqCst), 5 + 3);
}

#[tokio::test]
async fn a_task_that_gets_further_each_time_survives_every_death() {
    let (store, there) = (TempStore::new(), Arc::new(tokio::sync::Notify::new()));
    let flow = || {
        let there = there.clone();
        Flow::new("f").task(Task::new("long", move |ctx| {
            let there = there.clone();
            async move {
                for part in 1..=8 {
                    ctx.step("part", part, |_, _| async move { Ok(part) })
                        .await?;
                    if ctx.attempt == part {
                        there.notify_one();
                        std::future::pending::<()>().await;
                    }
                }
                Ok(Value::Null)
            }
        }))
    };
    let state = die_again_and_again(&store, flow, &there, 20).await;
    assert_eq!(state, RunState::Succeeded);
}

/// A run left halfway by a flow with a task that [`changed`] no longer has.
async fn left_by_another_version(store: &TempStore) -> String {
    let before = Flow::new("f").task(Task::new("old", |_| std::future::pending()));
    let engine = engine(store);
    let run = engine.run(&before, json!({}));
    let stopped = tokio::time::timeout(Duration::from_millis(200), run);
    assert!(stopped.await.is_err());
    let runs = Store::open(&store.0).unwrap().runs(1, RunFilter::default());
    runs.unwrap().remove(0).id
}

fn changed() -> Flow {
    Flow::new("f").task(Task::new("new", |_| async { Ok(json!(1)) }))
}

fn state(s: &Store, run: &str) -> Option<RunState> {
    s.run_state(run).unwrap()
}

/// The reasons why the run got stuck, each time.
fn stuck(s: &Store, run: &str) -> Vec<String> {
    let history = s.history(run).unwrap();
    let stuck = history.into_iter().filter(|entry| entry.state == "stuck");
    stuck.map(|entry| entry.reason.unwrap()).collect()
}

#[tokio::test]
async fn a_run_that_cannot_go_on_says_so_and_a_person_can_end_it() {
    let store = TempStore::in_file();
    let run = left_by_another_version(&store).await;
    let shutdown = CancellationToken::new();
    let serving = tokio::spawn(daemon(&store).flow(changed(), []).run(shutdown.clone()));
    let is = |wanted| {
        let run = run.clone();
        move |s: &Store| state(s, &run) == Some(wanted)
    };
    wait_for(&store, "the run to be stuck", is(RunState::Stuck)).await;
    let mut s = Store::open(&store.0).unwrap();
    let why = format!("invalid flow run {run} has task `old`, not in the flow");
    assert_eq!(stuck(&s, &run), [why]);

    s.request(&run, Control::Cancel, None, "ana", None).unwrap();
    wait_for(&store, "the run to end", is(RunState::Cancelled)).await;
    shutdown.cancel();
    serving.await.unwrap().unwrap();
    let tasks = s.task_states(&run).unwrap();
    assert!(tasks.iter().all(|t| t.state == TaskState::Cancelled));
    assert_eq!(s.history(&run).unwrap().pop().unwrap().actor, "user:ana");
    assert_eq!(s.verify(&run).unwrap(), None);
}

#[tokio::test]
async fn a_stuck_run_goes_on_with_a_daemon_that_can_and_says_the_same_only_once() {
    let store = TempStore::in_file();
    let run = left_by_another_version(&store).await;
    for _ in 0..2 {
        let shutdown = CancellationToken::new();
        let serving = tokio::spawn(daemon(&store).flow(changed(), []).run(shutdown.clone()));
        wait_for(&store, "the run to be stuck", |s| {
            !stuck(s, &run).is_empty()
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        shutdown.cancel();
        serving.await.unwrap().unwrap();
    }
    assert_eq!(stuck(&Store::open(&store.0).unwrap(), &run).len(), 1);

    let whole = Flow::new("f").task(Task::new("old", |_| async { Ok(json!(1)) }));
    let shutdown = CancellationToken::new();
    let serving = tokio::spawn(daemon(&store).flow(whole, []).run(shutdown.clone()));
    wait_for(&store, "the run", |s| finished_runs(s).contains(&run)).await;
    shutdown.cancel();
    serving.await.unwrap().unwrap();
}

/// The store refuses what a task gives back, as a full disk would, until it no longer does.
#[tokio::test]
async fn a_stuck_run_is_tried_again_when_someone_asks() {
    let store = TempStore::in_file();
    let task = Task::new("a", |_| async { Ok(json!("much")) });
    let flow = Flow::new("f").in_project("p").task(task);
    drop(Store::open(&store.0).unwrap());
    let sql = rusqlite::Connection::open(&store.0).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER full BEFORE INSERT ON blobs BEGIN SELECT RAISE(ABORT, 'no room'); END",
    )
    .unwrap();
    let shutdown = CancellationToken::new();
    let serving = tokio::spawn(daemon(&store).flow(flow, []).run(shutdown.clone()));
    let mut s = Store::open(&store.0).unwrap();
    wait_for(&store, "the daemon", |s| {
        !s.served_flows().unwrap().is_empty()
    })
    .await;
    let run = s.start("p", "f", &json!({}), "ana", false).unwrap();
    wait_for(&store, "the run to be stuck", |s| stuck(s, &run).len() == 1).await;
    assert!(stuck(&s, &run)[0].contains("no room"));

    sql.execute_batch("DROP TRIGGER full").unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(state(&s, &run), Some(RunState::Stuck));
    s.request(&run, Control::Resume, None, "ana", None).unwrap();
    wait_for(&store, "the run", |s| finished_runs(s).contains(&run)).await;
    shutdown.cancel();
    serving.await.unwrap().unwrap();
}
