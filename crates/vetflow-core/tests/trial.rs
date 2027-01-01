//! Trying the code of a task against the earlier runs of its flow.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use vetflow_core::{
    Budget, Engine, Error, Flow, Map, OnReject, RunFilter, RunState, Spawned, Store, Task,
    TaskState, Trial, Usage, Verdict,
};

use common::TempStore;

#[derive(Clone, Default)]
struct Count(Arc<AtomicUsize>);

impl Count {
    fn add(&self) {
        self.0.fetch_add(1, SeqCst);
    }

    fn get(&self) -> usize {
        self.0.load(SeqCst)
    }
}

#[derive(Clone, Default)]
struct Seen {
    read: Count,
    asked: Count,
    sent: Count,
}

/// `read` gives the number of the run, `write` asks a model with `prompt` and has to give
/// a text that `passes`, and `send` cannot be undone.
fn flow(seen: &Seen, prompt: &'static str, passes: fn(&str) -> bool) -> Flow {
    let Seen { read, asked, sent } = seen.clone();
    Flow::new("letters")
        .task(Task::new("read", move |ctx| {
            read.add();
            async move { Ok(ctx.params["n"].clone()) }
        }))
        .task(
            Task::new("write", move |ctx| {
                let asked = asked.clone();
                async move {
                    let n: i64 = ctx.input("read")?;
                    let request = format!("{prompt} {n}");
                    let text: String = ctx
                        .step("ask", request, |request, step| async move {
                            asked.add();
                            step.record_usage(Usage::tokens(8, 2).with_cost(0.5));
                            Ok(request)
                        })
                        .await?;
                    Ok(json!(text))
                }
            })
            .after(["read"])
            .verify("passes", move |check| async move {
                let text = check.output.as_str().unwrap_or_default().to_owned();
                Ok(match passes(&text) {
                    true => Verdict::Pass,
                    false => Verdict::Reject("not good".into()),
                })
            })
            .on_reject(OnReject::Abort),
        )
        .task(
            Task::new("send", move |_| {
                sent.add();
                async { Ok(json!("sent")) }
            })
            .after(["write"]),
        )
}

/// Runs the flow for 1, 2 and 3, and gives the ids. Only the first is rejected.
async fn earlier(engine: &Engine, seen: &Seen) -> Vec<String> {
    let old = flow(seen, "old", |text| text != "old 1");
    let mut ids = Vec::new();
    for n in 1..=3 {
        ids.push(engine.run(&old, json!({ "n": n })).await.unwrap().run_id);
    }
    ids
}

#[tokio::test]
async fn says_what_gets_better_and_what_gets_worse() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let seen = Seen::default();
    let ids = earlier(&engine, &seen).await;
    let before = (seen.read.get(), seen.asked.get(), seen.sent.get());
    assert_eq!(before, (3, 3, 2));

    let new = flow(&seen, "new", |text| text != "new 3");
    let report = engine.trial(&new, &Trial::of("write")).await.unwrap();

    assert_eq!(report.stopped, None);
    let runs: Vec<&str> = report.tried.iter().map(|t| t.run.as_str()).collect();
    assert_eq!(runs, [&ids[2], &ids[1], &ids[0]], "the newest first");
    let sides: Vec<(bool, bool)> = (report.tried.iter())
        .map(|t| (t.before.accepted, t.now.as_ref().unwrap().1.accepted))
        .collect();
    assert_eq!(sides, [(true, false), (true, true), (false, true)]);
    let worse = &report.tried[0].now.as_ref().unwrap().1;
    assert!(worse.reason.as_deref().unwrap().contains("not good"));
    assert_eq!(worse.rejections, 1);
    let (new_run, better) = report.tried[2].now.as_ref().unwrap();
    assert_eq!(better.output, Some(json!("new 1")));
    assert_eq!((better.used.tokens, better.used.cost), (10, 0.5));
    let counts = (seen.read.get(), seen.asked.get(), seen.sent.get());
    assert_eq!(counts, (3, 6, 2), "only the task itself ran again");

    let store = Store::open(&store.0).unwrap();
    assert_eq!(store.run_state(new_run).unwrap(), Some(RunState::Succeeded));
    let states = store.task_states(new_run).unwrap();
    let send = states.iter().find(|t| t.task == "send").unwrap();
    assert_eq!(send.state, TaskState::Skipped);
    assert!(store.verify(&ids[0]).unwrap().is_none());
    assert_eq!(store.run_state(&ids[0]).unwrap(), Some(RunState::Failed));
}

/// The same request takes its old answer, unless the calls have to be fresh.
#[tokio::test]
async fn only_calls_again_for_what_changed() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let seen = Seen::default();
    earlier(&engine, &seen).await;
    let same = flow(&seen, "old", |_| true);

    let trial = Trial::of("write");
    let report = engine.trial(&same, &trial).await.unwrap();
    assert!(
        report
            .tried
            .iter()
            .all(|t| t.now.as_ref().unwrap().1.accepted)
    );
    assert_eq!(seen.asked.get(), 3);

    engine.trial(&same, &trial.fresh()).await.unwrap();
    assert_eq!(seen.asked.get(), 6);
    assert_eq!(seen.sent.get(), 2);
}

#[tokio::test]
async fn takes_the_runs_it_is_told_and_what_comes_after_when_asked() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let seen = Seen::default();
    let ids = earlier(&engine, &seen).await;
    let new = flow(&seen, "new", |_| true);

    let one = Trial::of("write").runs([&ids[1]]).with_the_rest();
    let report = engine.trial(&new, &one).await.unwrap();
    assert_eq!(report.tried.len(), 1);
    assert_eq!(seen.sent.get(), 3);

    let last = engine.look_at_trial(&new, &Trial::of("write").last(2));
    let last = last.unwrap();
    assert_eq!(last.tried.len(), 2);
    assert!(last.tried.iter().all(|t| t.now.is_none()));
    assert_eq!(last.tried[0].before.used.cost, 0.5);
    assert_eq!(seen.asked.get(), 4, "looking makes no call");

    let unknown = engine.trial(&new, &Trial::of("nothing")).await;
    assert!(matches!(unknown, Err(Error::InvalidFlow(_))));
    let not_there = Trial::of("write").runs(["01MB9BNXCDR5FFRXCZZ6SJ84QM"]);
    assert!(engine.trial(&new, &not_there).await.is_err());
    // `send` never ran in the one that was rejected.
    let not_run = Trial::of("send").runs([&ids[0]]);
    let not_run = engine.trial(&new, &not_run).await.unwrap_err().to_string();
    assert!(not_run.contains("did not run `send`"), "{not_run}");
}

/// The run that the budget cut short says nothing of the change, so it does not count.
#[tokio::test]
async fn stops_at_its_budget() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let seen = Seen::default();
    earlier(&engine, &seen).await;
    let new = flow(&seen, "new", |_| true);
    let trial = Trial::of("write").parallel(1);

    let trial = trial.budget(Budget::new().cost(1.0));
    let report = engine.trial(&new, &trial).await.unwrap();
    assert_eq!(seen.asked.get(), 3 + 2);
    let tried: Vec<bool> = report.tried.iter().map(|t| t.now.is_some()).collect();
    assert_eq!(tried, [true, true, false]);
    let why = report.stopped.unwrap();
    assert!(
        why.contains("the trial used up its budget of 1 in cost"),
        "{why}"
    );

    // Three start at once, and only one of them gets to make its call.
    let at_once = trial.clone().parallel(3).budget(Budget::new().steps(1));
    let report = engine.trial(&new, &at_once.fresh()).await.unwrap();
    assert_eq!(seen.asked.get(), 3 + 2 + 1);
    assert_eq!(report.tried.iter().filter(|t| t.now.is_some()).count(), 1);
    assert!(report.stopped.is_some());

    let none = trial.budget(Budget::new());
    assert!(engine.trial(&new, &none).await.is_err());
}

/// Nobody is asked about an output of a trial. What its verifiers say decides.
#[tokio::test]
async fn waits_for_nobody() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let draft = |text: &'static str, on_reject| {
        let task = Task::new("draft", move |_| async move { Ok(json!(text)) })
            .verify("good", |check| async move {
                Ok(match *check.output == json!("good") {
                    true => Verdict::Pass,
                    false => Verdict::Reject("bad".into()),
                })
            })
            .approve("ana")
            .on_reject(on_reject);
        Flow::new("drafts").task(task)
    };
    let old = draft("bad", OnReject::Abort);
    engine.run(&old, json!({})).await.unwrap();

    for (text, accepted) in [("good", true), ("bad", false)] {
        let new = draft(text, OnReject::Escalate);
        let report = engine.trial(&new, &Trial::of("draft")).await.unwrap();
        let (run, now) = report.tried[0].now.clone().unwrap();
        assert_eq!(now.accepted, accepted, "{text}");
        assert_eq!(now.reason.is_none(), accepted, "{text}");
        assert_eq!(now.output, accepted.then(|| json!(text)));
        let store = Store::open(&store.0).unwrap();
        assert_eq!(store.run_state(&run).unwrap(), Some(RunState::Cancelled));
    }
}

/// A trial is not a run of the flow for anything that counts runs, and no daemon goes on
/// with one that was left halfway.
#[tokio::test]
async fn a_trial_that_was_left_halfway_stays_paused() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let seen = Seen::default();
    earlier(&engine, &seen).await;
    let new = Flow::new("letters")
        .task(Task::new("read", |_| async { Ok(Value::Null) }))
        .task(Task::new("write", |_| std::future::pending()).after(["read"]));
    let trial = Trial::of("write").last(1);
    let left = engine.trial(&new, &trial);
    let limit = std::time::Duration::from_millis(400);
    assert!(tokio::time::timeout(limit, left).await.is_err());

    let store = Store::open(&store.0).unwrap();
    let paused = RunFilter::default().state(RunState::Paused);
    assert_eq!(store.runs(10, paused).unwrap().len(), 1);
}

/// `each` runs once per element of `list`, `plan` spawns `step`, and `report` is a flow
/// that spawns too. Each of them makes a call that costs `version`.
fn bigger_flow(ran: &Arc<Mutex<Vec<String>>>, version: u32) -> Flow {
    let task = |name: &str| {
        let ran = Arc::clone(ran);
        Task::new(name, move |ctx| {
            let ran = Arc::clone(&ran);
            async move {
                ran.lock().unwrap().push(ctx.task.clone());
                ctx.step("call", version, |version, step| async move {
                    step.record_usage(Usage::tokens(1, 0).with_cost(f64::from(version)));
                    Ok(version)
                })
                .await?;
                match ctx.task.as_str() {
                    "plan" => ctx.spawn("step", version)?,
                    "report/clean" => ctx.spawn("write", version)?,
                    _ => {}
                }
                match ctx.task.as_str() {
                    "list" => Ok(json!(["a", "b"])),
                    _ => Ok(json!(version)),
                }
            }
        })
    };
    let report = Flow::new("report")
        .task(task("clean"))
        .task(task("write").spawned(Spawned::by(["clean"], "n")));
    Flow::new("bigger")
        .task(task("list"))
        .task(task("each").map(Map::over("list", "item")))
        .task(task("plan").after(["each"]))
        .task(task("step").spawned(Spawned::by(["plan"], "n")))
        .task(Task::flow("report", report, "write").after(["step"]))
        .task(task("end").after(["report"]))
}

/// A task made of others is tried whole, and what it spawns comes after it.
#[tokio::test]
async fn tries_tasks_that_are_made_of_others() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let ran = Arc::new(Mutex::new(Vec::new()));
    let old = bigger_flow(&ran, 1);
    let first = engine.run(&old, json!({})).await.unwrap();
    assert_eq!(first.state, RunState::Succeeded);

    let new = bigger_flow(&ran, 5);
    let cases = [
        ("each", vec!["each[0]", "each[1]"], json!([5, 5])),
        ("plan", vec!["plan"], json!(5)),
        (
            "report",
            vec!["report/clean", "report/write[0]"],
            json!([5]),
        ),
    ];
    for (task, expected, output) in cases {
        ran.lock().unwrap().clear();
        let report = engine.trial(&new, &Trial::of(task)).await.unwrap();
        let tried = &report.tried[0];
        let now = &tried.now.as_ref().unwrap().1;
        ran.lock().unwrap().sort();
        assert_eq!(*ran.lock().unwrap(), expected);
        assert!(now.accepted, "{task} {:?}", now.reason);
        assert_eq!(now.output, Some(output), "{task}");
        let costs = (tried.before.used.cost, now.used.cost);
        let tasks = expected.len() as f64;
        assert_eq!(costs, (tasks, tasks * 5.0), "{task}");
    }

    ran.lock().unwrap().clear();
    let all = Trial::of("plan").with_the_rest();
    engine.trial(&new, &all).await.unwrap();
    let expected = ["plan", "step[0]", "report/clean", "report/write[0]", "end"];
    assert_eq!(*ran.lock().unwrap(), expected);
}

/// There is nothing to try in a run that is still going, or whose content is gone.
#[tokio::test]
async fn leaves_out_what_cannot_be_tried() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let seen = Seen::default();
    let ids = earlier(&engine, &seen).await;
    Store::open(&store.0).unwrap().shred(&ids[2]).unwrap();
    let new = flow(&seen, "new", |_| true);

    // It has run `write`, and waits at `send`.
    let open = Flow::new("letters")
        .task(Task::new("write", |_| async { Ok(json!("open")) }))
        .task(
            Task::new("send", |_| async { Ok(Value::Null) })
                .after(["write"])
                .approve("ana"),
        );
    let open = engine.run(&open, json!({})).await.unwrap();
    assert_eq!(open.state, RunState::Waiting);

    let seen = engine.look_at_trial(&new, &Trial::of("write")).unwrap();
    let runs: Vec<&String> = seen.tried.iter().map(|t| &t.run).collect();
    assert_eq!(runs, [&ids[1], &ids[0]]);

    let chosen = Trial::of("write").runs([&open.run_id]);
    let refused = engine.look_at_trial(&new, &chosen);
    assert!(matches!(refused, Err(Error::RunNotFinished(_))));
    let gone = Trial::of("write").runs([&ids[2]]);
    let gone = engine.trial(&new, &gone).await;
    assert!(matches!(gone, Err(Error::RunKeyGone(_))), "{gone:?}");
}

/// Tasks that the earlier run did not have yet run first, when the one to try needs them.
#[tokio::test]
async fn runs_the_new_tasks_that_it_needs() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let ran = Arc::new(Mutex::new(Vec::new()));
    let task = |name: &str| {
        let ran = Arc::clone(&ran);
        Task::new(name, move |ctx| {
            ran.lock().unwrap().push(ctx.task);
            async { Ok(json!(1)) }
        })
    };
    let old = Flow::new("grows").task(task("write"));
    engine.run(&old, json!({})).await.unwrap();

    ran.lock().unwrap().clear();
    let new = Flow::new("grows")
        .task(task("find"))
        .task(task("choose").after(["find"]))
        .task(task("write").after(["choose"]))
        .task(task("other").after(["find"]));
    let report = engine.trial(&new, &Trial::of("write")).await.unwrap();
    assert!(report.tried[0].now.as_ref().unwrap().1.accepted);
    assert_eq!(*ran.lock().unwrap(), ["find", "choose", "write"]);
}

#[tokio::test]
async fn runs_as_many_at_a_time_as_it_is_told() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let going = Arc::new(Mutex::new((0, 0)));
    let noted = Arc::clone(&going);
    let flow = Flow::new("slow").task(Task::new("wait", move |_| {
        let going = Arc::clone(&noted);
        async move {
            {
                let mut going = going.lock().unwrap();
                going.0 += 1;
                going.1 = going.1.max(going.0);
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            going.lock().unwrap().0 -= 1;
            Ok(Value::Null)
        }
    }));
    for _ in 0..4 {
        engine.run(&flow, json!({})).await.unwrap();
    }
    let trial = Trial::of("wait").parallel(2);
    let report = engine.trial(&flow, &trial).await.unwrap();
    assert!(report.tried.iter().all(|t| t.now.is_some()));
    assert_eq!(going.lock().unwrap().1, 2);
}
