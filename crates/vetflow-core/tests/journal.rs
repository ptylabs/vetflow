//! Calls that a task makes with `ctx.step`, which a later attempt takes from
//! the journal instead of making them again.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::Connection;
use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{
    Break, Content, Control, Engine, Flow, OnReject, RunState, SecretRef, Step, Store, Task,
    TaskCtx, TaskError, TaskState, Usage, Verdict,
};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

fn open(store: &TempStore) -> Store {
    Store::open(&store.0).unwrap()
}

/// The outside world: it remembers what it was asked and answers each time
/// with something new, so an answer that comes twice was not asked for twice.
#[derive(Clone, Default)]
struct World(Arc<Mutex<Vec<String>>>);

impl World {
    async fn ask(&self, what: &str) -> Result<String, TaskError> {
        let mut asked = self.0.lock().unwrap();
        asked.push(what.to_owned());
        Ok(format!("{what} #{}", asked.len()))
    }

    fn asked(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// A task that runs `body` with the world at hand.
fn agent<F, Fut>(world: &World, body: F) -> Task
where
    F: Fn(TaskCtx, World) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, TaskError>> + Send + 'static,
{
    let world = world.clone();
    Task::new("agent", move |ctx| body(ctx, world.clone()))
}

async fn plan_then_write(ctx: &TaskCtx, world: &World) -> Result<Value, TaskError> {
    let plan: String = ctx.step("plan", (), |_, _| world.ask("plan")).await?;
    let text: String = ctx
        .step("write", &plan, async |plan, _| {
            assert!(plan.starts_with("plan #"));
            world.ask("write").await
        })
        .await?;
    Ok(json!([plan, text]))
}

#[tokio::test]
async fn a_retry_takes_the_answers_it_already_has() {
    let (store, world) = (TempStore::new(), World::default());
    let task = agent(&world, |ctx, world| async move {
        let output = plan_then_write(&ctx, &world).await?;
        if ctx.attempt < 3 {
            return Err(TaskError::msg("something after the calls"));
        }
        Ok(output)
    });
    let flow = Flow::new("f").task(task.retries(2));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();

    assert_eq!(report.outputs["agent"], json!(["plan #1", "write #2"]));
    assert_eq!(world.asked(), ["plan", "write"]);
    let steps = open(&store).steps(&report.run_id, "agent").unwrap();
    let seen: Vec<_> = steps.iter().map(|s| (s.attempt, &*s.step)).collect();
    assert_eq!(seen, [(1, "plan"), (1, "write")]);
    assert_eq!(steps[0].request, None);
    assert_eq!(steps[1].request, Some(json!("plan #1")));
    assert_eq!(steps[1].answer, Some(json!("write #2")));
}

#[tokio::test]
async fn a_call_that_failed_is_made_again() {
    let (store, world) = (TempStore::new(), World::default());
    let task = agent(&world, |ctx, world| async move {
        let plan: String = ctx.step("plan", (), |_, _| world.ask("plan")).await?;
        let first = ctx.attempt == 1;
        ctx.step("write", (), |_, step| async move {
            let text = world.ask("write").await?;
            step.record_usage(Usage::tokens(10, 5).with_cost(0.5));
            if first {
                return Err(TaskError::msg("not JSON"));
            }
            Ok(json!([plan, text]))
        })
        .await
    });
    let flow = Flow::new("f").task(task.retries(1));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();

    assert_eq!(report.outputs["agent"], json!(["plan #1", "write #3"]));
    let steps = open(&store).steps(&report.run_id, "agent").unwrap();
    let failed = &steps[1];
    assert!(failed.failed);
    assert_eq!(failed.error.as_deref(), Some("not JSON"));
    assert_eq!(failed.answer, None);
    // What the failed call cost was paid too.
    let used = open(&store).step_usage(&report.run_id).unwrap();
    let total = Usage::tokens(20, 10).with_cost(1.0);
    assert_eq!(used, [("agent".to_owned(), total)].into());
}

#[tokio::test]
async fn a_run_whose_process_died_goes_on_after_the_last_answer() {
    let (store, world) = (TempStore::new(), World::default());
    let task = agent(&world, |ctx, world| async move {
        let plan: String = ctx.step("plan", (), |_, _| world.ask("plan")).await?;
        if ctx.attempt == 1 {
            std::future::pending::<()>().await;
        }
        let text: String = ctx.step("write", (), |_, _| world.ask("write")).await?;
        Ok(json!([plan, text]))
    });
    let flow = Flow::new("f").task(task);
    let e = engine(&store);
    let died = tokio::time::timeout(Duration::from_millis(300), e.run(&flow, json!({})));
    assert!(died.await.is_err());

    let run = open(&store).resolve_run("0").unwrap();
    // Nothing has happened since the step, so no hash covers it yet.
    assert_eq!(open(&store).verify(&run).unwrap(), None);
    let report = e.resume(&flow, &run).await.unwrap();
    assert_eq!(report.outputs["agent"], json!(["plan #1", "write #2"]));
    assert_eq!(world.asked(), ["plan", "write"]);
    assert_eq!(open(&store).verify(&run).unwrap(), None);
}

#[tokio::test]
async fn a_rejected_output_makes_every_call_again() {
    for on_reject in [OnReject::Retry(1), OnReject::Repair(1)] {
        let (store, world) = (TempStore::new(), World::default());
        let task = agent(&world, |ctx, world| async move {
            let output = plan_then_write(&ctx, &world).await?;
            // The attempt after the rejection fails, and the one after that
            // takes what the failed one asked for, not what was rejected.
            if ctx.attempt == 2 {
                return Err(TaskError::msg("after the rejection"));
            }
            Ok(output)
        });
        let task = task
            .retries(1)
            .on_reject(on_reject)
            .verify("second", |check| async move {
                Ok(if check.output[0] == "plan #1" {
                    Verdict::Reject("not the first plan".into())
                } else {
                    Verdict::Pass
                })
            });
        let flow = Flow::new("f").task(task);
        let report = engine(&store).run(&flow, json!({})).await.unwrap();
        assert_eq!(report.outputs["agent"], json!(["plan #3", "write #4"]));
        assert_eq!(world.asked(), ["plan", "write", "plan", "write"]);
    }
}

#[tokio::test]
async fn a_failed_task_retried_by_a_person_takes_the_answers_too() {
    let (store, world) = (TempStore::new(), World::default());
    let task = agent(&world, |ctx, world| async move {
        let output = plan_then_write(&ctx, &world).await?;
        if ctx.attempt == 1 {
            return Err(TaskError::msg("no disk left"));
        }
        Ok(output)
    });
    let flow = Flow::new("f").task(task);
    let failed = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(failed.state, RunState::Failed);
    open(&store)
        .request(&failed.run_id, Control::Retry, Some("agent"), "ana", None)
        .unwrap();
    let report = engine(&store).resume(&flow, &failed.run_id).await.unwrap();
    assert_eq!(report.outputs["agent"], json!(["plan #1", "write #2"]));
    assert_eq!(world.asked(), ["plan", "write"]);
}

#[tokio::test]
async fn another_request_is_another_call() {
    let (store, world) = (TempStore::new(), World::default());
    let task = agent(&world, |ctx, world| async move {
        // As if the prompt had been changed between the two attempts.
        let prompt = if ctx.attempt == 1 { "short" } else { "long" };
        let same: String = ctx.step("ask", "same", |same, _| world.ask(same)).await?;
        let other: String = ctx
            .step("ask", prompt, |prompt, _| world.ask(prompt))
            .await?;
        if ctx.attempt == 1 {
            return Err(TaskError::msg("again"));
        }
        Ok(json!([same, other]))
    });
    let flow = Flow::new("f").task(task.retries(1));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["agent"], json!(["same #1", "long #3"]));
}

/// The same step in a loop, and several at once that end in another order.
#[tokio::test]
async fn equal_calls_keep_their_order() {
    let (store, world) = (TempStore::new(), World::default());
    let task = agent(&world, |ctx, world| async move {
        let mut answers: Vec<String> = Vec::new();
        for _ in 0..3 {
            answers.push(ctx.step("next", (), |_, _| world.ask("next")).await?);
        }
        let slow = |i: usize| {
            let world = world.clone();
            ctx.step("page", (), move |_, _| async move {
                // The last one answers first.
                while world.asked().len() < 5 - i {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                world.ask(&format!("page {i}")).await
            })
        };
        let (a, b, c) = tokio::try_join!(slow(0), slow(1), slow(2))?;
        answers.extend([a, b, c]);
        if ctx.attempt == 1 {
            return Err(TaskError::msg("again"));
        }
        Ok(json!(answers))
    });
    let flow = Flow::new("f").task(task.retries(1));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    let expected = json!([
        "next #1",
        "next #2",
        "next #3",
        "page 0 #6",
        "page 1 #5",
        "page 2 #4"
    ]);
    assert_eq!(report.outputs["agent"], expected);
    assert_eq!(world.asked().len(), 6);
}

#[tokio::test]
async fn secrets_are_replaced_in_what_is_stored_and_in_what_the_task_gets() {
    const KEY: &str = "sk-live-91c3e0";
    let (store, world) = (TempStore::in_file(), World::default());
    let key_file = store.0.with_extension("secret");
    std::fs::write(&key_file, KEY).unwrap();
    let task = agent(&world, |ctx, _| async move {
        let request = json!({ "auth": ctx.secret("key")?.expose() });
        let sent = request.clone();
        let echo: Value = ctx
            .step("echo", &request, |_, _| async { Ok(sent) })
            .await?;
        let refused: Result<Value, _> = ctx
            .step("refused", (), |_, _| async {
                Err(TaskError::msg(format!("bad key {KEY}")))
            })
            .await;
        assert!(refused.is_err());
        if ctx.attempt == 1 {
            // Seen here and not in the output, which is replaced anyway.
            assert_eq!(echo["auth"], "[redacted]");
            return Err(TaskError::msg("again"));
        }
        assert_eq!(echo["auth"], "[redacted]");
        Ok(Value::Null)
    });
    let flow = Flow::new("f").task(task.retries(1).secret("key", SecretRef::file(&key_file)));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    std::fs::remove_file(&key_file).unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let steps = open(&store).steps(&report.run_id, "agent").unwrap();
    assert_eq!(steps.len(), 3, "the echo was not asked for again");
    let stored = serde_json::to_string(&steps).unwrap();
    assert!(!stored.contains(KEY), "{stored}");
    assert_eq!(steps[1].error.as_deref(), Some("bad key [redacted]"));
}

#[tokio::test]
async fn a_step_that_ends_after_its_attempt_is_not_stored() {
    let (store, world) = (TempStore::new(), World::default());
    let late = Arc::new(Mutex::new(None));
    let kept = Arc::clone(&late);
    let task = agent(&world, move |ctx, _| {
        let kept = Arc::clone(&kept);
        async move {
            let Step::New(step) = ctx.journal().begin("late", ())? else {
                return Err(TaskError::msg("nothing was recorded"));
            };
            *kept.lock().unwrap() = Some(step);
            Ok(Value::Null)
        }
    });
    let refused = Arc::new(Mutex::new(String::new()));
    let (step, why) = (Arc::clone(&late), Arc::clone(&refused));
    // The verifier runs under the same attempt, but the body is over.
    let task = task.verify("late", move |_| {
        let (step, why) = (Arc::clone(&step), Arc::clone(&why));
        async move {
            let step = step.lock().unwrap().take().unwrap();
            *why.lock().unwrap() = step.succeed(json!(1)).await.unwrap_err().to_string();
            Ok(Verdict::Pass)
        }
    });
    let flow = Flow::new("f").task(task);
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    let refused = refused.lock().unwrap().clone();
    assert!(refused.contains("the attempt is over"), "{refused}");
    let steps = open(&store).steps(&report.run_id, "agent").unwrap();
    assert!(steps.is_empty());
}

#[tokio::test]
async fn what_the_journal_cannot_hold_fails_the_task_at_once() {
    let store = TempStore::new();
    let deep = (0..200).fold(json!(1), |value, _| json!([value]));
    let (request, answer) = (deep.clone(), deep);
    let flow = Flow::new("f")
        .task(Task::new("nameless", |ctx| async move {
            ctx.step("", (), |_, _| async { Ok(json!(1)) }).await
        }))
        .task(Task::new("request", move |ctx| {
            let request = request.clone();
            async move {
                ctx.step("ask", request, |_, _| async { Ok(json!(1)) })
                    .await
            }
        }))
        .task(Task::new("answer", move |ctx| {
            let answer = answer.clone();
            async move { ctx.step("ask", (), |_, _| async { Ok(answer) }).await }
        }))
        .task(
            Task::new("changed", |ctx| async move {
                if ctx.attempt == 1 {
                    ctx.step("ask", (), |_, _| async { Ok("text".to_owned()) })
                        .await?;
                    return Err(TaskError::msg("again"));
                }
                let number: u32 = ctx.step("ask", (), |_, _| async { Ok(1) }).await?;
                Ok(json!(number))
            })
            .retries(5),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    let history = open(&store).history(&report.run_id).unwrap();
    let why = |task: &str| {
        assert_eq!(report.tasks[task], TaskState::Failed);
        let last = history.iter().rfind(|h| h.task.as_deref() == Some(task));
        last.unwrap().reason.clone().unwrap()
    };
    assert!(why("nameless").contains("needs a name"));
    assert!(why("request").contains("the request of step `ask` nests JSON"));
    assert!(why("answer").contains("the answer of step `ask` nests JSON"));
    assert!(why("changed").contains("the recorded answer of step `ask` is of another type"));
    let last = history.iter().map(|h| h.attempt).max();
    assert_eq!(last, Some(2), "retries cannot fix it");
}

async fn run_with_steps(store: &TempStore) -> String {
    let world = World::default();
    let task = agent(&world, |ctx, world| async move {
        plan_then_write(&ctx, &world).await
    });
    let flow = Flow::new("f").task(task);
    engine(store).run(&flow, json!({})).await.unwrap().run_id
}

fn tamper(store: &TempStore, change: &str) {
    let conn = Connection::open(&store.0).unwrap();
    conn.pragma_update(None, "foreign_keys", false).unwrap();
    conn.execute(change, []).unwrap();
}

#[tokio::test]
async fn changing_or_removing_a_step_breaks_the_chain() {
    let store = TempStore::in_file();
    let run = run_with_steps(&store).await;
    assert_eq!(open(&store).verify(&run).unwrap(), None);
    let conn = Connection::open(&store.0).unwrap();
    let mut covering = conn
        .prepare("SELECT DISTINCT transition FROM steps")
        .unwrap();
    let covering: Vec<i64> = covering
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let [done] = covering[..] else {
        panic!("the transition that ended the attempt covers both steps");
    };
    for change in [
        "UPDATE steps SET attempt = 9 WHERE seq = 1",
        "UPDATE steps SET name = 'other' WHERE seq = 1",
        "UPDATE steps SET nth = 2 WHERE seq = 1",
        "UPDATE steps SET request = x'00' WHERE seq = 1",
        "UPDATE steps SET answer = (SELECT answer FROM steps WHERE seq = 2) WHERE seq = 1",
        "UPDATE steps SET error = x'00' WHERE seq = 1",
        "UPDATE steps SET started_at = 0 WHERE seq = 1",
        "UPDATE steps SET took_ms = 99999 WHERE seq = 1",
        "UPDATE steps SET input_tokens = 1, output_tokens = 1, cost = 1 WHERE seq = 1",
        "DELETE FROM steps WHERE seq = 2",
    ] {
        let store = TempStore::in_file();
        let run = run_with_steps(&store).await;
        tamper(&store, change);
        let found = open(&store).verify(&run).unwrap();
        assert_eq!(found, Some(Break::Transition(done)), "{change}");
    }
}

#[tokio::test]
async fn a_step_added_to_a_finished_run_is_named() {
    const ADD: &str = "INSERT INTO steps (run_id, transition, task, attempt, name, nth, request,
                                          started_at, took_ms)
                       SELECT run_id, :transition, task, 1, 'added', 1, x'00', 1, 1
                       FROM steps WHERE seq = 1";
    for transition in ["NULL", "9999"] {
        let store = TempStore::in_file();
        let run = run_with_steps(&store).await;
        tamper(&store, &ADD.replace(":transition", transition));
        assert_eq!(open(&store).verify(&run).unwrap(), Some(Break::Step(3)));
    }
}

#[tokio::test]
async fn shredding_leaves_no_step_readable_and_pruning_deletes_them() {
    let store = TempStore::in_file();
    let run = run_with_steps(&store).await;
    let mut s = open(&store);
    assert!(s.shred(&run).unwrap());
    assert_eq!(s.content(&run).unwrap(), Content::Shredded);
    let steps = s.steps(&run, "agent").unwrap();
    assert_eq!(steps[1].step, "write");
    assert!(
        steps
            .iter()
            .all(|s| s.request.is_none() && s.answer.is_none() && !s.failed)
    );
    assert_eq!(s.verify(&run).unwrap(), None);

    s.prune(i64::MAX, false).unwrap();
    let left: u32 = Connection::open(&store.0)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM steps", [], |r| r.get(0))
        .unwrap();
    assert_eq!(left, 0);
}

/// Each instance of a mapped task has a journal of its own.
#[tokio::test]
async fn instances_do_not_share_their_answers() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);
    let flow = Flow::new("f")
        .task(Task::new("cities", |_| async {
            Ok(json!(["oslo", "lima"]))
        }))
        .task(
            Task::new("fetch", move |ctx| {
                let counter = Arc::clone(&counter);
                async move {
                    let city: String = ctx.input("city")?;
                    let answer: String = ctx
                        .step("get", (), |_, _| async {
                            counter.fetch_add(1, Ordering::SeqCst);
                            Ok(city)
                        })
                        .await?;
                    if ctx.attempt == 1 {
                        return Err(TaskError::msg("again"));
                    }
                    Ok(json!(answer))
                }
            })
            .retries(1)
            .map(vetflow_core::Map::over("cities", "city")),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["fetch"], json!(["oslo", "lima"]));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

/// A verifier that asks the world about the output and passes from the
/// attempt `from` on.
fn asks_about(task: Task, name: &'static str, world: &World, from: u32) -> Task {
    let world = world.clone();
    task.verify(name, move |check| {
        let world = world.clone();
        async move {
            let ask = |_, _| async move { world.ask(name).await };
            let _: String = check.step("ask", &*check.output, ask).await?;
            Ok(match check.attempt >= from {
                true => Verdict::Pass,
                false => Verdict::Reject("not yet".into()),
            })
        }
    })
}

#[tokio::test]
async fn a_verifier_takes_the_answers_an_earlier_attempt_left() {
    let (store, world) = (TempStore::new(), World::default());
    // The body makes the same call under the name the verifier gives it.
    let task = agent(&world, |ctx, world| async move {
        let ask = |_, _| world.ask("body");
        let _: String = ctx.step("ask", "text", ask).await?;
        Ok(json!("text"))
    });
    let task = asks_about(task, "first", &world, 1).verify("second", |check| async move {
        match check.attempt {
            1 => Err(TaskError::msg("the provider is down")),
            _ => Ok(Verdict::Pass),
        }
    });
    let flow = Flow::new("f").task(task.retries(1));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();

    assert_eq!(report.tasks["agent"], TaskState::Verified);
    assert_eq!(world.asked(), ["body", "first"]);
    let s = open(&store);
    let steps = s.steps(&report.run_id, "agent").unwrap();
    let seen: Vec<_> = steps.iter().map(|s| (s.attempt, &*s.step)).collect();
    assert_eq!(seen, [(1, "ask"), (1, "first/ask")]);
    assert_eq!(steps[1].request, Some(json!("text")));
    assert_eq!(s.verify(&report.run_id).unwrap(), None);
}

#[tokio::test]
async fn a_rejected_output_makes_the_verifiers_ask_again() {
    let (store, world) = (TempStore::new(), World::default());
    let task = agent(&world, |_, _| async { Ok(json!("text")) });
    let task = asks_about(task, "judge", &world, 2).on_reject(OnReject::Retry(1));
    let flow = Flow::new("f").task(task);
    let report = engine(&store).run(&flow, json!({})).await.unwrap();

    assert_eq!(report.tasks["agent"], TaskState::Verified);
    assert_eq!(world.asked(), ["judge", "judge"]);
}

#[tokio::test]
async fn a_process_that_died_while_verifying_does_not_ask_again() {
    let (store, world) = (TempStore::new(), World::default());
    let at_second = Arc::new(tokio::sync::Notify::new());
    let checked = |slow: bool| {
        let at_second = Arc::clone(&at_second);
        let task = agent(&world, |_, _| async { Ok(json!("text")) });
        let task = asks_about(task, "first", &world, 1);
        Flow::new("f").task(task.verify("second", move |_| {
            at_second.notify_one();
            async move {
                if slow {
                    std::future::pending::<()>().await;
                }
                Ok(Verdict::Pass)
            }
        }))
    };
    let (e, flow) = (engine(&store), checked(true));
    tokio::select! {
        _ = e.run(&flow, json!({})) => panic!("the second verifier never ends"),
        () = at_second.notified() => {}
    }
    assert_eq!(world.asked(), ["first"]);

    let run = open(&store).runs(1, Default::default()).unwrap().remove(0);
    let report = engine(&store)
        .resume(&checked(false), &run.id)
        .await
        .unwrap();
    assert_eq!(report.tasks["agent"], TaskState::Verified);
    assert_eq!(world.asked(), ["first"]);
}
