//! Runs that take their answers from the journal of an earlier one.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{
    Engine, Error, Flow, Map, OnReject, Replay, RunReport, RunState, SecretRef, Store, Task,
    TaskCtx, TaskError, TaskState, Verdict,
};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

fn open(store: &TempStore) -> Store {
    Store::open(&store.0).unwrap()
}

/// The outside world, which answers each time with something new.
#[derive(Clone, Default)]
struct World(Arc<Mutex<Vec<String>>>);

impl World {
    fn ask(&self, what: &str) -> Result<String, TaskError> {
        let mut asked = self.0.lock().unwrap();
        asked.push(what.to_owned());
        Ok(format!("{what} #{}", asked.len()))
    }

    fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

async fn ask(ctx: &TaskCtx, world: &World, step: &str, request: &str) -> Result<String, TaskError> {
    ctx.step(step, request, async |request, _| world.ask(request))
        .await
}

/// A task that makes one call for each of `requests` and returns the answers.
fn asks(name: &str, world: &World, requests: &'static [&'static str]) -> Task {
    let world = world.clone();
    Task::new(name, move |ctx| {
        let world = world.clone();
        async move {
            let mut answers = Vec::new();
            for request in requests {
                answers.push(ask(&ctx, &world, "ask", request).await?);
            }
            Ok(json!(answers))
        }
    })
}

/// Why `task` failed or was skipped the last time.
fn reason(store: &TempStore, run: &str, task: &str) -> String {
    let history = open(store).history(run).unwrap();
    let last = history
        .into_iter()
        .rfind(|e| e.task.as_deref() == Some(task));
    last.unwrap().reason.unwrap_or_default()
}

async fn replay(store: &TempStore, flow: &Flow, of: &RunReport, how: Replay) -> RunReport {
    engine(store).replay(flow, &of.run_id, how).await.unwrap()
}

#[tokio::test]
async fn an_unchanged_flow_gives_the_same_outputs_without_calls() {
    let (store, world) = (TempStore::new(), World::default());
    let bodies = World::default();
    let (asked, ran) = (world.clone(), bodies.clone());
    // It fails once outside its steps, and its first output is rejected.
    let draft = Task::new("draft", move |ctx| {
        let (world, bodies) = (asked.clone(), ran.clone());
        async move {
            bodies.ask("draft")?;
            let text = ask(&ctx, &world, "write", "a draft").await?;
            if ctx.attempt == 1 {
                return Err(TaskError::msg("something after the call"));
            }
            Ok(json!([text, ctx.feedback]))
        }
    })
    .cache(true)
    .retries(1)
    .retry_delay(Duration::from_millis(1));
    let judge = World::default();
    let judges = judge.clone();
    let draft = draft
        .verify("judge", move |check| {
            let judge = judges.clone();
            async move {
                let answer: String = check
                    .step("ask", &*check.output, |_, _| async { judge.ask("judge") })
                    .await?;
                Ok(match answer.as_str() {
                    "judge #1" => Verdict::Reject(answer),
                    _ => Verdict::Pass,
                })
            }
        })
        .on_reject(OnReject::Repair(1));
    let each = {
        let world = world.clone();
        Task::new("each", move |ctx| {
            let world = world.clone();
            async move {
                Ok(json!(
                    ask(&ctx, &world, "ask", &ctx.input::<String>("n")?).await?
                ))
            }
        })
    };
    let inner = Flow::new("inner").task(asks("inside", &world, &["same", "same"]));
    let flow = Flow::new("f")
        .task(draft)
        .task(Task::new("list", |_| async { Ok(json!(["x", "y"])) }))
        .task(each.after(["list"]).map(Map::over("list", "n")))
        .task(Task::flow("part", inner, "inside").after(["draft"]));

    let first = engine(&store).run(&flow, json!({"p": 1})).await.unwrap();
    assert_eq!(first.state, RunState::Succeeded);
    let calls = world.count();
    assert_eq!((calls, judge.count()), (6, 2));

    let again = replay(&store, &flow, &first, Replay::new()).await;
    assert_eq!(again.state, RunState::Succeeded);
    assert_eq!(again.outputs, first.outputs);
    assert_eq!(again.tasks, first.tasks);
    assert_eq!((world.count(), judge.count()), (calls, 2));
    assert_eq!(
        bodies.count(),
        6,
        "the code ran, it did not come from the cache"
    );

    let s = open(&store);
    let info = s.run_info(&again.run_id).unwrap().replay.unwrap();
    assert_eq!(
        (info.run.as_str(), info.live),
        (first.run_id.as_str(), false)
    );
    assert_eq!(s.params(&again.run_id).unwrap(), json!({"p": 1}));
    assert_eq!(s.verify(&again.run_id).unwrap(), None);
    // The replay can be replayed, with the answers of the first run.
    let third = replay(&store, &flow, &again, Replay::new()).await;
    assert_eq!(third.outputs, first.outputs);
    assert_eq!(world.count(), calls);
}

#[tokio::test]
async fn a_changed_request_stops_the_replay_and_names_the_call() {
    let (store, world) = (TempStore::new(), World::default());
    let flow = |requests| {
        Flow::new("f")
            .task(asks("agent", &world, requests))
            .task(Task::new("after", |_| async { Ok(json!(1)) }).after(["agent"]))
    };
    let first = engine(&store)
        .run(&flow(&["a", "b"]), json!({}))
        .await
        .unwrap();

    let other = replay(&store, &flow(&["a", "c"]), &first, Replay::new()).await;
    assert_eq!(other.state, RunState::Failed);
    assert_eq!(other.tasks["agent"], TaskState::Failed);
    let expected = format!(
        "step `ask` made a call that run {} did not make, with another request",
        first.run_id
    );
    assert_eq!(reason(&store, &other.run_id, "agent"), expected);
    assert_eq!(other.tasks["after"], TaskState::Cancelled);
    assert_eq!(
        reason(&store, &other.run_id, "after"),
        "replay stopped at `agent`"
    );
    assert_eq!(world.count(), 2);

    // Allowed to call, it only makes the one that is new.
    let live = replay(&store, &flow(&["a", "c"]), &first, Replay::new().live()).await;
    assert_eq!(live.outputs["agent"], json!(["a #1", "c #3"]));
    // What it asked for is in its journal, so it can be replayed in turn.
    let again = replay(&store, &flow(&["a", "c"]), &live, Replay::new()).await;
    assert_eq!(again.outputs, live.outputs);
    assert_eq!(world.count(), 3);
}

#[tokio::test]
async fn a_body_cannot_go_on_after_a_call_without_an_answer() {
    let (store, world) = (TempStore::new(), World::default());
    let flow = |step: &'static str| {
        let world = world.clone();
        Flow::new("f").task(Task::new("agent", move |ctx| {
            let world = world.clone();
            async move {
                Ok(json!(
                    ask(&ctx, &world, step, "a").await.unwrap_or_default()
                ))
            }
        }))
    };
    let first = engine(&store).run(&flow("old"), json!({})).await.unwrap();
    let other = replay(&store, &flow("new"), &first, Replay::new()).await;
    assert_eq!(other.tasks["agent"], TaskState::Failed);
    let expected = format!("step `new` has no answer in run {}", first.run_id);
    assert_eq!(reason(&store, &other.run_id, "agent"), expected);
}

#[tokio::test]
async fn a_call_that_failed_fails_again_unless_calls_are_allowed() {
    let (store, world) = (TempStore::new(), World::default());
    let flow = {
        let world = world.clone();
        Flow::new("f").task(Task::new("agent", move |ctx| {
            let world = world.clone();
            async move {
                let call = |_, _| async {
                    match world.ask("a")?.as_str() {
                        "a #1" => Err(TaskError::msg("the service is down")),
                        text => Ok(json!(text)),
                    }
                };
                ctx.step("ask", (), call).await
            }
        }))
    };
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(first.state, RunState::Failed);

    let again = replay(&store, &flow, &first, Replay::new()).await;
    assert_eq!(
        reason(&store, &again.run_id, "agent"),
        "the service is down"
    );
    assert_eq!(world.count(), 1);
    let live = replay(&store, &flow, &first, Replay::new().live()).await;
    assert_eq!(live.outputs["agent"], json!("a #2"));
}

#[tokio::test]
async fn a_replay_from_a_task_keeps_what_does_not_depend_on_it() {
    let (store, world) = (TempStore::new(), World::default());
    let bodies = World::default();
    let step = |name: &'static str| {
        let bodies = bodies.clone();
        Task::new(name, move |_| {
            let ran = bodies.ask(name);
            async move { Ok(json!(ran?)) }
        })
    };
    let numbers = Task::new("numbers", |_| async { Ok(json!([1, 2])) });
    let inner = || Flow::new("inner").task(step("inside"));
    let flow = Flow::new("f")
        .task(numbers)
        .task(
            step("each")
                .after(["numbers"])
                .map(Map::over("numbers", "n")),
        )
        .task(Task::flow("part", inner(), "inside"))
        .task(
            step("broken")
                .run_if(vetflow_core::RunIf::AllDone)
                .after(["part"]),
        )
        .task(asks("agent", &world, &["a"]).after(["each", "part"]))
        .task(Task::flow("last", inner(), "inside").after(["agent"]));
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(first.state, RunState::Succeeded, "{:?}", first.tasks);
    assert_eq!(bodies.count(), 5);

    let again = replay(&store, &flow, &first, Replay::new().from("agent")).await;
    assert_eq!(again.state, RunState::Succeeded);
    assert_eq!(again.tasks, first.tasks);
    assert_eq!(bodies.count(), 6, "only the task inside `last` ran");
    assert_eq!(world.count(), 1);
    for task in ["each", "part", "agent"] {
        assert_eq!(again.outputs[task], first.outputs[task]);
    }
    assert_eq!(open(&store).verify(&again.run_id).unwrap(), None);
}

#[tokio::test]
async fn a_replay_reads_no_secret() {
    let store = TempStore::in_file();
    let file = store.0.with_extension("secret");
    std::fs::write(&file, "hunter2").unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let given = Arc::clone(&seen);
    let task = Task::new("agent", move |ctx| {
        let seen = Arc::clone(&given);
        async move {
            let token = ctx.secret("token")?.expose().to_owned();
            seen.lock().unwrap().push(token.clone());
            ctx.step("ask", format!("with {token}"), |_, _| async {
                Ok(json!(1))
            })
            .await
        }
    })
    .secret("token", SecretRef::file(&file));
    let flow = Flow::new("f").task(task);
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    std::fs::remove_file(&file).unwrap();

    let again = replay(&store, &flow, &first, Replay::new()).await;
    assert_eq!(again.state, RunState::Succeeded);
    assert_eq!(*seen.lock().unwrap(), ["hunter2", "[redacted]"]);
}

#[tokio::test]
async fn what_came_from_the_cache_does_again_and_a_replay_leaves_the_cache_alone() {
    let (store, world) = (TempStore::new(), World::default());
    let flow = Flow::new("f").task(asks("agent", &world, &["a"]).cache(true));
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    let cached = engine(&store).run(&flow, json!({})).await.unwrap();
    let again = replay(&store, &flow, &cached, Replay::new()).await;
    assert_eq!(again.outputs, first.outputs);
    assert_eq!(world.count(), 1);

    let changed = Flow::new("f").task(asks("agent", &world, &["b"]).version("2").cache(true));
    let live = replay(&store, &changed, &first, Replay::new().live()).await;
    assert_eq!(live.outputs["agent"], json!(["b #2"]));
    let normal = engine(&store).run(&changed, json!({})).await.unwrap();
    assert_eq!(normal.outputs["agent"], json!(["b #3"]));
}

#[tokio::test]
async fn a_replay_compares_with_what_the_old_run_compared_with() {
    let store = TempStore::new();
    let source = |value: u32| {
        Flow::new("f")
            .task(
                Task::new("source", move |_| async move { Ok(json!(value)) })
                    .version(value.to_string()),
            )
            .task(Task::new("load", |_| async { Ok(Value::Null) }).after_changed(["source"]))
    };
    engine(&store).run(&source(1), json!({})).await.unwrap();
    let first = engine(&store).run(&source(2), json!({})).await.unwrap();
    assert_eq!(first.tasks["load"], TaskState::Done);

    let again = replay(&store, &source(2), &first, Replay::new()).await;
    assert_eq!(again.tasks["load"], TaskState::Done);
}

#[tokio::test]
async fn an_interrupted_replay_goes_on() {
    let (store, world) = (TempStore::new(), World::default());
    let flow = |hangs: bool| {
        let world = world.clone();
        Flow::new("f").task(Task::new("agent", move |ctx| {
            let world = world.clone();
            async move {
                let text = ask(&ctx, &world, "ask", "a").await?;
                if hangs {
                    std::future::pending::<()>().await;
                }
                Ok(json!(text))
            }
        }))
    };
    let first = engine(&store).run(&flow(false), json!({})).await.unwrap();
    let id = open(&store).replay(&first.run_id, &Replay::new()).unwrap();
    let e = engine(&store);
    let hanging = flow(true);
    let died = tokio::time::timeout(Duration::from_millis(300), e.resume(&hanging, &id));
    assert!(died.await.is_err());
    let again = engine(&store).resume(&flow(false), &id).await.unwrap();
    assert_eq!(again.outputs, first.outputs);
    assert_eq!(world.count(), 1);
}

#[tokio::test]
async fn what_cannot_be_replayed_is_refused() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(Task::new("list", |_| async { Ok(json!([1])) }))
        .task(
            Task::new("each", |_| async { Ok(json!(1)) })
                .after(["list"])
                .map(Map::over("list", "n")),
        );
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    let refused = async |flow: &Flow, run: &str, how| {
        let result = engine(&store).replay(flow, run, how).await;
        result.unwrap_err().to_string()
    };
    let from = |task: &str| Replay::new().from(task);
    let instance = refused(&flow, &first.run_id, from("each[0]")).await;
    assert!(
        instance.contains("no task `each[0]` to replay from"),
        "{instance}"
    );
    let other = refused(&Flow::new("g"), &first.run_id, Replay::new()).await;
    assert!(other.contains("belongs to flow `f`"), "{other}");
    let unknown = open(&store).replay(&first.run_id, &from("nothing"));
    assert!(matches!(unknown, Err(Error::InvalidFlow(_))));

    let waits = Flow::new("w").task(Task::new("a", |_| async { Ok(json!(1)) }).approve("ops"));
    let waiting = engine(&store).run(&waits, json!({})).await.unwrap();
    assert_eq!(waiting.state, RunState::Waiting);
    let unfinished = open(&store).replay(&waiting.run_id, &Replay::new());
    assert!(matches!(unfinished, Err(Error::RunNotFinished(_))));
    assert_eq!(open(&store).runs(10, Default::default()).unwrap().len(), 2);
}

#[tokio::test]
async fn a_call_that_succeeded_on_a_retry_is_answered_at_once() {
    let (store, world) = (TempStore::new(), World::default());
    let asked = world.clone();
    let task = Task::new("agent", move |ctx| {
        let world = asked.clone();
        async move {
            let first = ctx.attempt == 1;
            let call = |_, _| async {
                let text = world.ask("a")?;
                match first {
                    true => Err(TaskError::msg("the service is down")),
                    false => Ok(json!(text)),
                }
            };
            ctx.step("ask", (), call).await
        }
    });
    let task = task.retries(1).retry_delay(Duration::from_millis(1));
    let flow = Flow::new("f").task(task);
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    let again = replay(&store, &flow, &first, Replay::new()).await;
    assert_eq!(again.outputs, first.outputs);
    let states = open(&store).task_states(&again.run_id).unwrap();
    assert_eq!(states[0].attempt, 1);
}

#[tokio::test]
async fn a_task_the_old_run_did_not_have_runs_with_those_after_it() {
    let store = TempStore::new();
    let one = |name: &str| Task::new(name, |_| async { Ok(json!(1)) });
    let bodies = World::default();
    let last = || {
        let bodies = bodies.clone();
        Task::new("last", move |_| {
            let ran = bodies.ask("last");
            async move { Ok(json!(ran?)) }
        })
    };
    let flow = Flow::new("f").task(one("a")).task(last());
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    let grown = Flow::new("f")
        .task(one("a"))
        .task(one("new"))
        .task(last().after(["new"]));
    let again = replay(&store, &grown, &first, Replay::new().from("a")).await;
    assert_eq!(again.state, RunState::Succeeded);
    assert_eq!(again.outputs["last"], json!("last #2"));
}

#[tokio::test]
async fn a_copied_approval_does_not_say_that_the_person_gave_it_again() {
    let store = TempStore::new();
    let one = |name: &str| Task::new(name, |_| async { Ok(json!(1)) });
    let flow = Flow::new("f")
        .task(one("plan").approve("ops"))
        .task(one("act").after(["plan"]));
    let waiting = engine(&store).run(&flow, json!({})).await.unwrap();
    let approve = vetflow_core::Control::Approve;
    open(&store)
        .request(&waiting.run_id, approve, Some("plan"), "ana", None)
        .unwrap();
    let first = engine(&store).resume(&flow, &waiting.run_id).await.unwrap();
    assert_eq!(first.state, RunState::Succeeded);

    let again = replay(&store, &flow, &first, Replay::new().from("act")).await;
    assert_eq!(again.tasks["plan"], TaskState::Verified);
    let history = open(&store).history(&again.run_id).unwrap();
    let actors: Vec<&str> = history.iter().map(|e| e.actor.as_str()).collect();
    assert!(actors.contains(&"replay"), "{actors:?}");
    assert!(!actors.contains(&"user:ana"), "{actors:?}");
    // From the start, the person is asked about the new output.
    let whole = replay(&store, &flow, &first, Replay::new()).await;
    assert_eq!(whole.state, RunState::Waiting);
}

#[tokio::test]
async fn changing_which_run_it_replays_breaks_the_chain() {
    let store = TempStore::in_file();
    let flow = Flow::new("f").task(Task::new("a", |_| async { Ok(json!(1)) }));
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    let again = replay(&store, &flow, &first, Replay::new()).await;
    rusqlite::Connection::open(&store.0)
        .unwrap()
        .execute(
            "UPDATE runs SET replay_of = NULL WHERE id = ?1",
            [&again.run_id],
        )
        .unwrap();
    assert!(open(&store).verify(&again.run_id).unwrap().is_some());
}

#[tokio::test]
async fn spawned_tasks_are_replayed_and_kept() {
    let (store, world) = (TempStore::new(), World::default());
    let (planner, stepper) = (world.clone(), world.clone());
    let plan = Task::new("plan", move |ctx| {
        let world = planner.clone();
        async move {
            for topic in ["x", "y"] {
                let step = ask(&ctx, &world, "plan", topic).await?;
                ctx.spawn("step", step)?;
            }
            Ok(Value::Null)
        }
    });
    let step = Task::new("step", move |ctx| {
        let world = stepper.clone();
        async move {
            let topic: String = ctx.input("topic")?;
            Ok(json!(ask(&ctx, &world, "work", &topic).await?))
        }
    })
    .spawned(vetflow_core::Spawned::by(["plan"], "topic"));
    let report = Task::new(
        "report",
        |ctx| async move { Ok(ctx.inputs["step"].clone()) },
    );
    let flow = Flow::new("f")
        .task(plan)
        .task(step)
        .task(report.after(["step"]));
    let first = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(first.state, RunState::Succeeded);
    assert_eq!(world.count(), 4);

    for how in [
        Replay::new(),
        Replay::new().from("step"),
        Replay::new().from("report"),
    ] {
        let again = replay(&store, &flow, &first, how.clone()).await;
        assert_eq!(again.state, RunState::Succeeded, "{how:?}");
        assert_eq!(again.tasks, first.tasks, "{how:?}");
        assert_eq!(again.outputs, first.outputs, "{how:?}");
        assert_eq!(world.count(), 4, "{how:?}");
    }
}

#[tokio::test]
async fn a_spawned_task_keeps_what_the_copied_one_of_two_gave_it() {
    let store = TempStore::new();
    // `early` opens the spawned task, only `late` is copied, and the new code
    // of `early` spawns nothing.
    let flow = |spawns: bool| {
        let early = Task::new("early", move |ctx| async move {
            if spawns {
                ctx.spawn("step", "a")?;
            }
            Ok(Value::Null)
        });
        let late = Task::new("late", |ctx| async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            ctx.spawn("step", "b")?;
            Ok(Value::Null)
        });
        let step = Task::new("step", |ctx| async move { ctx.input::<Value>("topic") })
            .spawned(vetflow_core::Spawned::by(["early", "late"], "topic"));
        Flow::new("f").task(early).task(late).task(step)
    };
    let first = engine(&store).run(&flow(true), json!({})).await.unwrap();
    let same = replay(&store, &flow(true), &first, Replay::new().from("early")).await;
    assert_eq!(same.outputs["step"].as_array().unwrap().len(), 2);
    let less = replay(&store, &flow(false), &first, Replay::new().from("early")).await;
    assert_eq!(less.state, RunState::Succeeded);
    assert_eq!(less.outputs["step"], json!(["b"]));
}
