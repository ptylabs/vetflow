//! A flow used as a task of another one.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{
    Control, Engine, Error, Flow, Map, OnReject, RunIf, RunReport, RunState, SecretRef, Spawned,
    Store, Task, TaskError, TaskState, Verdict,
};

/// The name of each body that ran, in order.
type Ran = Arc<Mutex<Vec<String>>>;

type MakeParams = fn() -> Result<Value, TaskError>;

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// Returns `output` after noting that it ran.
fn gives(ran: &Ran, name: &str, output: Value) -> Task {
    let ran = Arc::clone(ran);
    Task::new(name, move |ctx| {
        ran.lock().unwrap().push(ctx.task);
        let output = output.clone();
        async move { Ok(output) }
    })
}

fn fails_while(broken: &Arc<AtomicBool>, ran: &Ran, name: &str) -> Task {
    let (broken, ran) = (Arc::clone(broken), Arc::clone(ran));
    Task::new(name, move |ctx| {
        ran.lock().unwrap().push(ctx.task);
        let broken = broken.load(Ordering::SeqCst);
        async move {
            if broken {
                return Err(TaskError::msg("the disk is full"));
            }
            Ok(json!("fixed"))
        }
    })
}

/// Keeps the sales over the params' `least`, and writes how many there are.
fn report_flow(ran: &Ran) -> Flow {
    let ran = Arc::clone(ran);
    Flow::new("report")
        .task(Task::new("clean", move |ctx| {
            ran.lock().unwrap().push(ctx.task);
            async move {
                let least = ctx.params["least"].as_i64().unwrap_or(0);
                let sales: Vec<i64> = serde_json::from_value(ctx.params["sales"].clone())?;
                let kept: Vec<i64> = sales.into_iter().filter(|sale| *sale >= least).collect();
                Ok(json!(kept))
            }
        }))
        .task(
            Task::new("write", |ctx| async move {
                let sales: Vec<i64> = ctx.input("clean")?;
                Ok(json!(format!("{} sales", sales.len())))
            })
            .after(["clean"]),
        )
}

fn with_sales(task: Task) -> Task {
    task.after(["sales"])
        .params(|inputs, params| Ok(json!({ "sales": inputs["sales"], "least": params["least"] })))
}

fn weekly(ran: &Ran) -> Flow {
    Flow::new("weekly")
        .task(gives(ran, "sales", json!([5, 20, 30])))
        .task(with_sales(Task::flow("report", report_flow(ran), "write")))
        .task(
            Task::new("send", |ctx| async move {
                Ok(json!({ "inputs": ctx.inputs, "params": *ctx.params }))
            })
            .after(["report"]),
        )
}

fn states(report: &RunReport) -> Vec<(&str, TaskState)> {
    let states = report.tasks.iter();
    states
        .map(|(name, state)| (name.as_str(), *state))
        .collect()
}

fn reason(store: &TempStore, run_id: &str, task: &str) -> String {
    let history = Store::open(&store.0).unwrap().history(run_id).unwrap();
    let last = history
        .into_iter()
        .rfind(|entry| entry.task.as_deref() == Some(task));
    last.and_then(|entry| entry.reason).unwrap_or_default()
}

fn request(store: &TempStore, run_id: &str, action: Control, task: &str) {
    Store::open(&store.0)
        .unwrap()
        .request(run_id, action, Some(task), "ana", None)
        .unwrap();
}

/// Starts the run and stops it once `task` runs, which leaves it as a crash
/// would, except that its lease is free.
async fn interrupted_at(store: &TempStore, flow: &Flow, task: &str) -> String {
    let engine = engine(store);
    let run = engine.run(flow, json!({}));
    let running = async {
        loop {
            tokio::time::sleep(Duration::from_millis(5)).await;
            let Ok(open) = Store::open(&store.0) else {
                continue;
            };
            let Ok(runs) = open.runs(1, Default::default()) else {
                continue;
            };
            let Some(run) = runs.first() else { continue };
            let tasks = open.task_states(&run.id).unwrap();
            if tasks
                .iter()
                .any(|t| t.task == task && t.state == TaskState::Running)
            {
                return run.id.clone();
            }
        }
    };
    tokio::select! {
        report = run => panic!("the run ended: {report:?}"),
        id = running => id,
    }
}

fn message(flow: &Flow) -> String {
    match flow.check() {
        Err(Error::InvalidFlow(why)) => why,
        other => panic!("accepted: {other:?}"),
    }
}

#[tokio::test]
async fn a_flow_reads_from_the_tasks_before_it_and_gives_one_output() {
    let store = TempStore::new();
    let flow = weekly(&Ran::default());
    let params = json!({"least": 10});
    let report = engine(&store).run(&flow, params.clone()).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let done = TaskState::Done;
    let expected = ["report", "report/clean", "report/write", "sales", "send"];
    assert_eq!(states(&report), expected.map(|name| (name, done)).to_vec());
    assert_eq!(report.outputs["report"], json!("2 sales"));
    // The tasks of the inner flow are none of its business.
    let read = json!({ "inputs": { "report": "2 sales" }, "params": params });
    assert_eq!(report.outputs["send"], read);
    let mut open = Store::open(&store.0).unwrap();
    let after = [
        ("report", "sales"),
        ("report/write", "report/clean"),
        ("send", "report"),
    ];
    let after = after.map(|(task, before)| (task.to_owned(), vec![before.to_owned()]));
    assert_eq!(open.dependencies(&report.run_id).unwrap(), after.into());
    assert!(open.verify(&report.run_id).unwrap().is_none());
    open.prune(i64::MAX, false).unwrap();
    assert!(open.dependencies(&report.run_id).unwrap().is_empty());
}

#[tokio::test]
async fn without_params_of_its_own_it_gets_those_of_the_run() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(Task::flow("report", report_flow(&Ran::default()), "write"));
    let report = engine(&store)
        .run(&flow, json!({"sales": [1], "least": 1}))
        .await
        .unwrap();
    assert_eq!(report.outputs["report"], json!("1 sales"));
}

#[tokio::test]
async fn one_flow_serves_twice_and_inside_another() {
    let store = TempStore::new();
    let ran = Ran::default();
    let shop = |name: &str, sales: Value| {
        Task::flow(name, report_flow(&ran), "write")
            .params(move |_, _| Ok(json!({ "sales": sales })))
    };
    let both = Flow::new("both")
        .task(shop("madrid", json!([1, 2])))
        .task(shop("oslo", json!([3])))
        .task(
            Task::new("join", |ctx| async move { Ok(json!(ctx.inputs)) }).after(["madrid", "oslo"]),
        );
    let flow = Flow::new("f").task(Task::flow("shops", both, "join"));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    let joined = json!({ "madrid": "2 sales", "oslo": "1 sales" });
    assert_eq!(report.outputs["shops"], joined);
    assert_eq!(report.outputs["shops/madrid/write"], json!("2 sales"));
}

#[tokio::test]
async fn an_inner_flow_waits_for_its_turn_without_the_poll() {
    let store = TempStore::new();
    let ran = Ran::default();
    let cached = Flow::new("inner").task(gives(&ran, "one", json!(1)).cache(true));
    let flow = Flow::new("f")
        .task(Task::flow(
            "inner",
            Flow::new("m").task(Task::flow("deep", cached, "one")),
            "deep",
        ))
        .task(gives(&ran, "last", json!(2)).after(["inner"]));
    // A poll this long would end the test by its time limit.
    let slow = Engine::new(&store.0).poll_interval(Duration::from_secs(600));
    for _ in 0..2 {
        let run = slow.run(&flow, json!({}));
        let report = tokio::time::timeout(Duration::from_secs(20), run)
            .await
            .expect("it waited for the poll")
            .unwrap();
        assert_eq!(report.outputs["inner"], json!(1));
    }
    let ones = |ran: &Ran| {
        ran.lock()
            .unwrap()
            .iter()
            .filter(|t| t.ends_with("one"))
            .count()
    };
    assert_eq!(ones(&ran), 1, "the second run used the cache");
}

#[tokio::test]
async fn it_shares_the_cache_with_the_flow_run_by_itself() {
    let store = TempStore::new();
    let ran = Ran::default();
    let inner = || Flow::new("inner").task(gives(&ran, "one", json!(1)).cache(true));
    let engine = engine(&store);
    engine.run(&inner(), json!({"day": 1})).await.unwrap();
    let outer = |day: i64| {
        Flow::new("f")
            .task(Task::flow("part", inner(), "one").params(move |_, _| Ok(json!({ "day": day }))))
    };
    engine.run(&outer(1), json!({})).await.unwrap();
    assert_eq!(*ran.lock().unwrap(), ["one"]);
    engine.run(&outer(2), json!({})).await.unwrap();
    assert_eq!(*ran.lock().unwrap(), ["one", "part/one"]);
}

/// The flow stays open with a task that waits for a person, so that what
/// failed in it can be retried.
#[tokio::test]
async fn a_retry_reaches_what_failed_inside() {
    let cases = [
        (
            "part",
            vec![
                "part/two",
                "part/deep/broken",
                "part/result",
                "part/tidy",
                "last",
            ],
        ),
        ("part/two", vec!["part/two", "part/tidy"]),
        ("part/deep/broken", vec!["part/deep/broken"]),
    ];
    for (target, expected) in cases {
        let store = TempStore::new();
        let (ran, broken) = (Ran::default(), Arc::new(AtomicBool::new(true)));
        let deep = Flow::new("deep").task(fails_while(&broken, &ran, "broken"));
        let inner = Flow::new("inner")
            .task(gives(&ran, "one", json!(1)))
            .task(fails_while(&broken, &ran, "two").after(["one"]))
            .task(Task::flow("deep", deep, "broken").after(["one"]))
            .task(gives(&ran, "result", json!("ok")).after(["two", "deep"]))
            .task(
                gives(&ran, "tidy", json!(null))
                    .after(["two"])
                    .run_if(RunIf::AllDone),
            );
        let held = Task::new("held", |_| async { Ok(json!(null)) }).approve("ana");
        let flow = Flow::new("f")
            .task(Task::flow("part", inner, "result"))
            .task(gives(&ran, "last", json!(null)).after(["part"]))
            .task(held);
        let engine = engine(&store);
        let failed = engine.run(&flow, json!({})).await.unwrap();
        assert_eq!(failed.state, RunState::Waiting);
        assert_eq!(failed.tasks["part"], TaskState::Failed);
        assert_eq!(failed.tasks["part/deep"], TaskState::Failed);
        assert_eq!(failed.tasks["last"], TaskState::Skipped);
        let why = reason(&store, &failed.run_id, "part");
        assert_eq!(why, "needs `part/two`, which is failed");

        broken.store(false, Ordering::SeqCst);
        ran.lock().unwrap().clear();
        request(&store, &failed.run_id, Control::Retry, target);
        let retried = engine.resume(&flow, &failed.run_id).await.unwrap();
        let mut again = ran.lock().unwrap().clone();
        again.sort();
        let mut expected = expected.clone();
        expected.sort_unstable();
        assert_eq!(again, expected, "retry of {target}");
        let whole = target == "part";
        let state = if whole {
            TaskState::Done
        } else {
            TaskState::Failed
        };
        assert_eq!(retried.tasks["part"], state, "retry of {target}");
        request(&store, &failed.run_id, Control::Approve, "held");
        let ended = engine.resume(&flow, &failed.run_id).await.unwrap();
        let state = if whole {
            RunState::Succeeded
        } else {
            RunState::Failed
        };
        assert_eq!(ended.state, state);
        let open = Store::open(&store.0).unwrap();
        assert!(open.verify(&failed.run_id).unwrap().is_none());
    }
}

#[tokio::test]
async fn a_flow_that_never_started_starts_once_the_task_before_it_is_retried() {
    let store = TempStore::new();
    let (ran, broken) = (Ran::default(), Arc::new(AtomicBool::new(true)));
    let deep = Flow::new("deep").task(gives(&ran, "one", json!(1)));
    let inner = Flow::new("inner")
        .task(Task::flow("deep", deep, "one"))
        .task(gives(&ran, "always", json!(1)).run_if(RunIf::AllDone));
    let flow = Flow::new("f")
        .task(fails_while(&broken, &ran, "first"))
        .task(Task::flow("part", inner, "deep").after(["first"]))
        .task(Task::new("held", |_| async { Ok(json!(null)) }).approve("ana"));
    let engine = engine(&store);
    let failed = engine.run(&flow, json!({})).await.unwrap();
    for task in ["part", "part/deep", "part/deep/one", "part/always"] {
        assert_eq!(failed.tasks[task], TaskState::Skipped, "{task}");
    }
    let why = reason(&store, &failed.run_id, "part/deep/one");
    assert_eq!(why, "needs `part/deep`, which is skipped");

    broken.store(false, Ordering::SeqCst);
    request(&store, &failed.run_id, Control::Retry, "first");
    let retried = engine.resume(&flow, &failed.run_id).await.unwrap();
    assert_eq!(retried.outputs["part"], json!(1));
    assert_eq!(retried.tasks["part/always"], TaskState::Done);
}

#[tokio::test]
async fn a_condition_decides_on_the_flow_as_a_whole() {
    let store = TempStore::new();
    let ran = Ran::default();
    let flow = weekly(&ran);
    let mut calm = Flow::new("weekly");
    calm = calm.task(gives(&ran, "sales", json!([1]))).task(
        with_sales(Task::flow("report", report_flow(&ran), "write")).when("busy", |inputs, _| {
            Ok(inputs["sales"].as_array().is_some_and(|s| s.len() > 1))
        }),
    );
    let report = engine(&store).run(&calm, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.tasks["report"], TaskState::Skipped);
    assert_eq!(report.tasks["report/clean"], TaskState::Skipped);
    assert_eq!(*ran.lock().unwrap(), ["sales"]);

    // With the same sales as the last time there is nothing to report.
    let changed = Flow::new("weekly")
        .task(gives(&ran, "sales", json!([5, 20, 30])))
        .task(
            with_sales(Task::flow("report", report_flow(&ran), "write")).after_changed(["sales"]),
        );
    engine(&store)
        .run(&flow, json!({"least": 1}))
        .await
        .unwrap();
    let report = engine(&store)
        .run(&changed, json!({"least": 1}))
        .await
        .unwrap();
    assert_eq!(report.tasks["report/write"], TaskState::Skipped);
}

#[tokio::test]
async fn conditions_inside_look_at_the_tasks_of_their_flow() {
    let store = TempStore::new();
    let ran = Ran::default();
    // Outside there is a `new` too, which changes every time.
    let inner = Flow::new("inner")
        .task(gives(&ran, "new", json!(1)))
        .task(gives(&ran, "slow", json!(null)).when("never", |_, _| Ok(false)))
        .task(gives(&ran, "changed", json!(2)).after_changed(["new"]))
        .task(
            Task::new("first", |ctx| async move { Ok(json!(ctx.inputs)) })
                .after_any(["slow", "new"]),
        );
    let count = AtomicUsize::new(0);
    let outside = Task::new("new", move |_| {
        let n = count.fetch_add(1, Ordering::SeqCst);
        async move { Ok(json!(n)) }
    });
    let flow = Flow::new("f")
        .task(outside)
        .task(Task::flow("part", inner, "first"));
    let engine = engine(&store);
    let first = engine.run(&flow, json!({})).await.unwrap();
    assert_eq!(first.tasks["part/changed"], TaskState::Done);
    assert_eq!(first.outputs["part"], json!({ "slow": null, "new": 1 }));
    let second = engine.run(&flow, json!({})).await.unwrap();
    assert_eq!(second.tasks["part/changed"], TaskState::Skipped);
    let why = reason(&store, &second.run_id, "part/changed");
    assert_eq!(
        why,
        format!("`part/new` did not change since run {}", first.run_id)
    );
}

#[tokio::test]
async fn a_flow_whose_result_is_skipped_is_skipped() {
    let store = TempStore::new();
    let ran = Ran::default();
    let inner = Flow::new("inner").task(gives(&ran, "one", json!(1))).task(
        gives(&ran, "two", json!(2))
            .after(["one"])
            .when("never", |_, _| Ok(false)),
    );
    let flow = Flow::new("f")
        .task(Task::flow("part", inner, "two"))
        .task(gives(&ran, "last", json!(null)).after(["part"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.tasks["part"], TaskState::Skipped);
    assert_eq!(report.tasks["last"], TaskState::Skipped);
    assert_eq!(
        reason(&store, &report.run_id, "part"),
        "needs `part/two`, which is skipped"
    );
}

#[tokio::test]
async fn mapped_and_spawned_tasks_work_inside() {
    let store = TempStore::new();
    let number = |name: &str| {
        Task::new(name, |ctx| async move {
            let n: i64 = ctx.input("n")?;
            if n == 3 {
                return Err(TaskError::msg("no three"));
            }
            ctx.spawn("more", n * 10)?;
            Ok(json!(n))
        })
    };
    let inner = Flow::new("inner")
        .task(Task::new("list", |ctx| async move {
            Ok(ctx.params["list"].clone())
        }))
        .task(number("each").map(Map::over("list", "n").tolerate(1)))
        .task(
            Task::new("more", |ctx| async move {
                assert_eq!(ctx.inputs["list"], json!([1, 2, 3]));
                Ok(ctx.inputs["m"].clone())
            })
            .after(["list"])
            .spawned(Spawned::by(["each"], "m")),
        )
        .task(
            Task::new("sum", |ctx| async move {
                let failures: Vec<&String> = ctx.failures.keys().collect();
                Ok(json!({ "inputs": ctx.inputs, "failures": failures }))
            })
            .after(["each", "more"]),
        );
    let flow = Flow::new("f")
        .task(Task::flow("part", inner, "sum").params(|_, _| Ok(json!({ "list": [1, 2, 3] }))));
    let engine = engine(&store);
    let report = engine.run(&flow, json!({})).await.unwrap();
    let mut sum = report.outputs["part"].clone();
    sum["inputs"]["more"]
        .as_array_mut()
        .unwrap()
        .sort_by_key(Value::as_i64);
    let expected = json!({
        "inputs": { "each": [1, 2], "more": [10, 20] },
        "failures": ["each[2]"],
    });
    assert_eq!(sum, expected);
    assert_eq!(report.tasks["part/each[2]"], TaskState::Failed);
    assert_eq!(report.tasks["part/more[1]"], TaskState::Done);
}

#[tokio::test]
async fn both_limits_on_parallel_tasks_hold() {
    // Outer limit, inner limit, and the most that may run in the inner flow
    // and in total.
    for (outer, inner, most_inside, most) in [(4, 2, 2, 4), (2, 4, 2, 2)] {
        let store = TempStore::new();
        let live: Arc<Mutex<Vec<String>>> = Arc::default();
        let peaks = Arc::new(Mutex::new((0, 0)));
        let work = |name: String| {
            let (live, peaks) = (Arc::clone(&live), Arc::clone(&peaks));
            Task::new(name, move |ctx| {
                let (live, peaks) = (Arc::clone(&live), Arc::clone(&peaks));
                async move {
                    {
                        let mut live = live.lock().unwrap();
                        live.push(ctx.task.clone());
                        let inside = live.iter().filter(|t| t.starts_with("part/")).count();
                        let mut peaks = peaks.lock().unwrap();
                        *peaks = (peaks.0.max(inside), peaks.1.max(live.len()));
                    }
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    live.lock().unwrap().retain(|t| t != &ctx.task);
                    Ok(json!(1))
                }
            })
        };
        let mut part = Flow::new("inner").max_parallel(inner);
        // One of the inner tasks is in a flow deeper still.
        part = part.task(Task::flow(
            "deep",
            Flow::new("d").task(work("a".into())),
            "a",
        ));
        for n in 0..5 {
            part = part.task(work(format!("i{n}")));
        }
        let mut flow = Flow::new("f").max_parallel(outer);
        flow = flow.task(Task::flow("part", part, "i0"));
        for n in 0..5 {
            flow = flow.task(work(format!("o{n}")));
        }
        let report = engine(&store).run(&flow, json!({})).await.unwrap();
        assert_eq!(report.state, RunState::Succeeded);
        assert_eq!(*peaks.lock().unwrap(), (most_inside, most));
    }
}

#[tokio::test]
async fn both_limits_on_instances_hold() {
    let numbers = |limit: usize| {
        Flow::new("numbers")
            .max_instances(limit)
            .task(Task::new("list", |_| async { Ok(json!([1, 2, 3])) }))
            .task(Task::new("each", |_| async { Ok(json!(1)) }).map(Map::over("list", "n")))
    };
    for (outer, inner, state) in [
        (3, 3, TaskState::Done),
        (2, 9, TaskState::Failed),
        (9, 2, TaskState::Failed),
    ] {
        let store = TempStore::new();
        let flow =
            Flow::new("f")
                .max_instances(outer)
                .task(Task::flow("part", numbers(inner), "each"));
        let report = engine(&store).run(&flow, json!({})).await.unwrap();
        assert_eq!(report.tasks["part"], state, "{outer} and {inner}");
        if state == TaskState::Failed {
            let why = reason(&store, &report.run_id, "part/each");
            assert!(why.contains("more than 2 instances"), "{why}");
        }
    }
    // Instances outside do not count for the limit inside.
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(Task::new("list", |_| async { Ok(json!([1, 2, 3])) }))
        .task(Task::new("each", |_| async { Ok(json!(1)) }).map(Map::over("list", "n")))
        .task(Task::flow("part", numbers(3), "each").after(["each"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["part"], json!([1, 1, 1]));
}

#[tokio::test]
async fn cancelling_it_stops_what_runs_inside() {
    let store = TempStore::new();
    let slow = Task::new("slow", |_| async {
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(json!(1))
    });
    let inner = Flow::new("inner")
        .task(slow)
        .task(gives(&Ran::default(), "after", json!(1)).after(["slow"]));
    let flow = Flow::new("f")
        .task(Task::flow("part", inner, "after"))
        .task(gives(&Ran::default(), "other", json!(2)));
    let id = interrupted_at(&store, &flow, "part/slow").await;
    request(&store, &id, Control::Cancel, "part");
    let report = engine(&store).resume(&flow, &id).await.unwrap();
    assert_eq!(report.state, RunState::Cancelled);
    for task in ["part", "part/slow", "part/after"] {
        assert_eq!(report.tasks[task], TaskState::Cancelled, "{task}");
    }
    assert_eq!(report.tasks["other"], TaskState::Done);
}

#[tokio::test]
async fn a_run_stopped_inside_goes_on_with_the_same_params() {
    let store = TempStore::new();
    let (ran, slow) = (Ran::default(), Arc::new(AtomicBool::new(true)));
    let waits = Arc::clone(&slow);
    let inner = Flow::new("inner").task(gives(&ran, "one", json!(1))).task(
        Task::new("two", move |ctx| {
            let slow = waits.load(Ordering::SeqCst);
            async move {
                if slow {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                Ok(ctx.params["started"].clone())
            }
        })
        .after(["one"]),
    );
    // Asked again it would give something else.
    let asked = AtomicUsize::new(0);
    let flow =
        Flow::new("f")
            .task(Task::flow("part", inner, "two").params(move |_, _| {
                Ok(json!({ "started": asked.fetch_add(1, Ordering::SeqCst) }))
            }));
    let id = interrupted_at(&store, &flow, "part/two").await;
    slow.store(false, Ordering::SeqCst);
    let report = engine(&store).resume(&flow, &id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["part"], json!(0));
    assert_eq!(*ran.lock().unwrap(), ["part/one"]);
}

#[tokio::test]
async fn an_approval_inside_frees_the_process() {
    let store = TempStore::new();
    let ran = Ran::default();
    let inner = Flow::new("inner")
        .task(gives(&ran, "draft", json!("hello")).approve("ana"))
        .task(gives(&ran, "log", json!(null)).after(["draft"]));
    // The second flow waits for the first one, and so do its tasks.
    let flow = Flow::new("f")
        .task(Task::flow("letter", inner, "draft"))
        .task(
            Task::flow(
                "post",
                Flow::new("p").task(gives(&ran, "stamp", json!(1))),
                "stamp",
            )
            .after_verified(["letter"]),
        );
    let engine = engine(&store);
    let run = engine.run(&flow, json!({}));
    let waiting = tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("it holds the process")
        .unwrap();
    assert_eq!(waiting.state, RunState::Waiting);
    request(&store, &waiting.run_id, Control::Approve, "letter/draft");
    let report = engine.resume(&flow, &waiting.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.tasks["letter"], TaskState::Verified);
    assert_eq!(report.tasks["post/stamp"], TaskState::Done);
}

#[tokio::test]
async fn params_that_cannot_be_made_fail_it() {
    let store = TempStore::new();
    let flow = |fails: MakeParams| {
        Flow::new("f").task(
            Task::flow("report", report_flow(&Ran::default()), "write").params(move |_, _| fails()),
        )
    };
    let nested = || Ok((0..200).fold(json!(1), |inner, _| json!([inner])));
    let cases: [(MakeParams, &str); 3] = [
        (
            || Err(TaskError::msg("no sales")),
            "the params of the flow: no sales",
        ),
        (
            || panic!("oh no"),
            "the params of the flow: panicked: oh no",
        ),
        (nested, "nests JSON deeper"),
    ];
    for (fails, expected) in cases {
        let report = engine(&store).run(&flow(fails), json!({})).await.unwrap();
        assert_eq!(report.state, RunState::Failed);
        assert_eq!(report.tasks["report/write"], TaskState::Skipped);
        let why = reason(&store, &report.run_id, "report");
        assert!(why.contains(expected), "{why}");
    }
}

#[test]
fn a_flow_that_cannot_be_a_task_is_refused() {
    let ran = Ran::default();
    let part = || {
        Task::flow(
            "part",
            Flow::new("i").task(gives(&ran, "one", json!(1))),
            "one",
        )
    };
    let secret = SecretRef::env("TOKEN");
    let cases = [
        (
            part().retries(1),
            "part` is a flow, so it cannot have retries",
        ),
        (part().timeout(Duration::from_secs(1)), "a timeout"),
        (part().cache(true), "a cache entry"),
        (part().secret("token", secret), "secrets"),
        (
            part().verify("v", |_| async { Ok(Verdict::Pass) }),
            "verifiers",
        ),
        (part().approve("ana"), "an approval"),
        (part().run_if(RunIf::AllDone), "a run_if rule"),
        (
            part().after(["list"]).map(Map::over("list", "n")),
            "instances",
        ),
        (
            gives(&ran, "part", json!(1)).params(|_, _| Ok(json!({}))),
            "is not one",
        ),
        (
            Task::flow(
                "part",
                Flow::new("i").task(gives(&ran, "one", json!(1))),
                "two",
            ),
            "gives the output of `two`, which is not a task of its flow",
        ),
    ];
    for (task, expected) in cases {
        let flow = Flow::new("f")
            .task(gives(&ran, "list", json!([1])))
            .task(task);
        let why = message(&flow);
        assert!(why.contains(expected), "{why}");
    }
    let flow = Flow::new("f")
        .task(part())
        .task(gives(&ran, "part/one", json!(1)));
    assert!(message(&flow).contains("`part/one` is named like a task of the flow `part`"));
    // A name that only starts the same is fine.
    Flow::new("f")
        .task(part())
        .task(gives(&ran, "party", json!(1)))
        .check()
        .unwrap();
    let flow = Flow::new("f")
        .task(part())
        .task(gives(&ran, "more", json!(1)).spawned(Spawned::by(["part"], "n")));
    assert!(message(&flow).contains("cannot be spawned by `part`, which is a flow"));
    // What is wrong inside is found before anything runs.
    let wrong = Flow::new("inner").task(gives(&ran, "one", json!(1)).after(["ghost"]));
    let flow = Flow::new("f").task(Task::flow("part", wrong, "one"));
    assert!(message(&flow).contains("inner: task `one` depends on unknown `ghost`"));
    let unchecked = Flow::new("f")
        .task(part())
        .task(gives(&ran, "next", json!(1)).after_verified(["part"]));
    assert!(message(&unchecked).contains("which has no verifier or approval"));
}

#[test]
fn the_type_of_its_result_is_the_type_of_the_flow() {
    let ran = Ran::default();
    let text = || gives(&ran, "one", json!("x")).returns(json!({ "type": "string" }));
    let reads = |schema: Value| {
        gives(&ran, "next", json!(1))
            .after(["part"])
            .reads("part", schema)
    };
    let inner = Flow::new("i").task(text());
    let flow = Flow::new("f")
        .task(Task::flow("part", inner.clone(), "one"))
        .task(reads(json!({ "type": "array" })));
    let why =
        "task `next` cannot read what `part` gives it, which is a string where it needs a list";
    assert!(message(&flow).ends_with(why));
    let mapped = Flow::new("i")
        .task(gives(&ran, "list", json!([1])))
        .task(text().map(Map::over("list", "n")));
    let flow = Flow::new("f")
        .task(Task::flow("part", mapped, "one"))
        .task(reads(json!({ "type": "array" })));
    flow.check().unwrap();
}

#[tokio::test]
async fn a_rejection_that_aborts_inside_ends_the_whole_run() {
    let store = TempStore::new();
    let ran = Ran::default();
    let bad = gives(&ran, "one", json!(1))
        .verify("never", |_| async { Ok(Verdict::Reject("no".into())) })
        .on_reject(OnReject::Abort);
    let flow = Flow::new("f")
        .task(Task::flow("part", Flow::new("i").task(bad), "one"))
        .task(gives(&ran, "last", json!(1)).after(["part"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(report.tasks["part"], TaskState::Failed);
    assert_eq!(report.tasks["last"], TaskState::Cancelled);
}

#[tokio::test]
async fn cancelling_one_task_inside_cancels_the_flow_once_the_others_end() {
    let store = TempStore::new();
    let ran = Ran::default();
    let slow = Task::new("slow", |_| async {
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(json!(1))
    });
    let inner = Flow::new("inner")
        .task(slow)
        .task(gives(&ran, "result", json!(1)));
    let flow = Flow::new("f").task(Task::flow("part", inner, "result"));
    let id = interrupted_at(&store, &flow, "part/slow").await;
    request(&store, &id, Control::Cancel, "part/slow");
    let report = engine(&store).resume(&flow, &id).await.unwrap();
    assert_eq!(report.tasks["part/result"], TaskState::Done);
    assert_eq!(report.tasks["part"], TaskState::Cancelled);
    assert_eq!(report.state, RunState::Cancelled);
}

#[tokio::test]
async fn a_flow_after_any_of_several_reads_the_one_that_succeeded() {
    let store = TempStore::new();
    let ran = Ran::default();
    let params = || Task::new("read", |ctx| async move { Ok((*ctx.params).clone()) });
    // The flow in the middle gives its params on to the one inside it.
    let middle = Flow::new("m").task(Task::flow("deep", Flow::new("d").task(params()), "read"));
    let flow = Flow::new("f")
        .task(gives(&ran, "good", json!(1)))
        .task(gives(&ran, "never", json!(2)).when("no", |_, _| Ok(false)))
        .task(
            Task::flow("part", middle, "deep")
                .after_any(["good", "never"])
                .params(|inputs, _| Ok(json!(inputs))),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["part"], json!({ "good": 1, "never": null }));
}

#[tokio::test]
async fn a_task_inside_can_need_one_of_the_tasks_it_runs_after_any_of() {
    let store = TempStore::new();
    let ran = Ran::default();
    let inner = Flow::new("inner")
        .task(gives(&ran, "good", json!(1)))
        .task(gives(&ran, "never", json!(2)).when("no", |_, _| Ok(false)))
        .task(
            gives(&ran, "both", json!(3))
                .after_any(["good", "never"])
                .after(["never"]),
        );
    let flow = Flow::new("f").task(Task::flow("part", inner, "both"));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["part/both"], TaskState::Skipped);
}
