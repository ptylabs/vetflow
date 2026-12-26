//! Limits on what a task or a run may use, over all its attempts.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{
    Budget, BudgetEntry, Control, Engine, Flow, Map, OnReject, RunState, Store, Task, TaskCtx,
    TaskError, TaskState, Usage, Verdict,
};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// Counts the calls that were really made.
type Calls = Arc<AtomicU32>;

/// A call to a model that uses 100 tokens and costs 0.1.
async fn ask(ctx: &TaskCtx, calls: &Calls, question: u32) -> Result<u32, TaskError> {
    ctx.step("ask", question, |step| async move {
        step.record_usage(Usage {
            input_tokens: 90,
            output_tokens: 10,
            cost: Some(0.1),
        });
        Ok(calls.fetch_add(1, Ordering::SeqCst) + 1)
    })
    .await
}

/// A task that asks `questions` different things, one after another.
fn asks(name: &str, calls: &Calls, questions: u32) -> Task {
    let calls = calls.clone();
    Task::new(name, move |ctx| {
        let calls = calls.clone();
        async move {
            for question in 0..questions {
                ask(&ctx, &calls, question).await?;
            }
            Ok(json!("done"))
        }
    })
}

fn budgets(store: &TempStore, run: &str) -> Vec<BudgetEntry> {
    Store::open(&store.0).unwrap().budgets(run).unwrap()
}

/// The last reason in the history of a task.
fn reason(store: &TempStore, run: &str, task: &str) -> String {
    let history = Store::open(&store.0).unwrap().history(run).unwrap();
    let last = history
        .into_iter()
        .rfind(|entry| entry.task.as_deref() == Some(task))
        .unwrap();
    last.reason.unwrap_or_default()
}

#[tokio::test]
async fn a_task_that_uses_up_a_limit_fails_without_retries() {
    let limits = [
        (Budget::new().steps(3), 3, "3 steps"),
        (Budget::new().tokens(200), 2, "200 tokens"),
        // The last call goes past the limit, since it says what it used after.
        (Budget::new().tokens(250), 3, "250 tokens"),
        (Budget::new().cost(0.15), 2, "0.15 in cost"),
        (Budget::new().tokens(100_000).steps(1), 1, "1 steps"),
    ];
    for (budget, made, what) in limits {
        let store = TempStore::new();
        let calls = Calls::default();
        let task = asks("agent", &calls, 50).retries(3).budget(budget);
        let report = engine(&store)
            .run(&Flow::new("f").task(task), json!({}))
            .await
            .unwrap();
        assert_eq!(report.state, RunState::Failed);
        assert_eq!(calls.load(Ordering::SeqCst), made, "{what}");
        assert_eq!(
            reason(&store, &report.run_id, "agent"),
            format!("the task used up its budget of {what}")
        );
        let [entry] = &budgets(&store, &report.run_id)[..] else {
            panic!("one budget");
        };
        assert_eq!(entry.task.as_deref(), Some("agent"));
        assert_eq!(entry.limits, budget);
        assert_eq!(entry.used.steps, u64::from(made));
        assert_eq!(entry.used.tokens, u64::from(made) * 100);
    }
}

#[tokio::test]
async fn every_attempt_counts_and_stored_answers_are_free() {
    let store = TempStore::new();
    let calls = Calls::default();
    let made = calls.clone();
    // Each attempt asks one thing more than the one before and then fails.
    let task = Task::new("agent", move |ctx| {
        let calls = made.clone();
        async move {
            for question in 0..ctx.attempt {
                ask(&ctx, &calls, question).await?;
            }
            Err::<Value, _>(TaskError::msg("not yet"))
        }
    })
    .retries(10)
    .retry_delay(Duration::ZERO)
    .budget(Budget::new().steps(4));
    let report = engine(&store)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    let budget = &budgets(&store, &report.run_id)[0];
    assert_eq!(budget.used.steps, 4);
    let task = Store::open(&store.0)
        .unwrap()
        .task_states(&report.run_id)
        .unwrap()
        .remove(0);
    assert_eq!((task.state, task.attempt), (TaskState::Failed, 5));
}

#[tokio::test]
async fn a_used_up_budget_still_lets_a_retry_finish_with_stored_answers() {
    let store = TempStore::new();
    let calls = Calls::default();
    let made = calls.clone();
    let task = Task::new("agent", move |ctx| {
        let calls = made.clone();
        async move {
            let answer = ask(&ctx, &calls, 0).await?;
            if ctx.attempt == 1 {
                return Err(TaskError::msg("lost the connection to the database"));
            }
            Ok(json!(answer))
        }
    })
    .retries(1)
    .retry_delay(Duration::ZERO)
    .budget(Budget::new().tokens(100));
    let report = engine(&store)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.outputs["agent"], json!(1));
}

#[tokio::test]
async fn a_body_can_return_what_it_has_when_the_budget_is_used_up() {
    let store = TempStore::new();
    let calls = Calls::default();
    let task = Task::new("agent", move |ctx| {
        let calls = calls.clone();
        async move {
            let mut answers = Vec::new();
            for question in 0..50 {
                match ask(&ctx, &calls, question).await {
                    Ok(answer) => answers.push(answer),
                    Err(err) if err.is_over_budget() => break,
                    Err(err) => return Err(err),
                }
            }
            Ok(json!(answers))
        }
    })
    .budget(Budget::new().steps(2));
    let report = engine(&store)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert_eq!(report.outputs["agent"], json!([1, 2]));
}

#[tokio::test]
async fn a_cost_budget_does_not_go_on_after_a_call_without_a_cost() {
    let store = TempStore::new();
    let task = Task::new("agent", |ctx| async move {
        for question in 0..5 {
            ctx.step("ask", question, |step| async move {
                step.record_usage(Usage {
                    input_tokens: 1,
                    output_tokens: 1,
                    cost: None,
                });
                Ok(())
            })
            .await?;
        }
        Ok(Value::Null)
    })
    .budget(Budget::new().cost(1.0));
    let report = engine(&store)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert_eq!(
        reason(&store, &report.run_id, "agent"),
        "the task has a budget in cost, and a call recorded tokens without their cost"
    );
    let used = budgets(&store, &report.run_id)[0].used;
    assert!(used.unpriced);
    assert_eq!(used.steps, 1);
}

/// A verifier that asks a model for 100 tokens and rejects what it sees.
fn strict_judge(task: Task, asked: &Calls) -> Task {
    let asked = asked.clone();
    task.verify("judge", move |check| {
        let asked = asked.clone();
        async move {
            let reason: String = check
                .step("ask", &*check.output, |step| async move {
                    asked.fetch_add(1, Ordering::SeqCst);
                    step.record_usage(Usage {
                        input_tokens: 60,
                        output_tokens: 40,
                        cost: Some(0.1),
                    });
                    Ok("not good".into())
                })
                .await?;
            Ok(Verdict::Reject(reason))
        }
    })
}

#[tokio::test]
async fn judges_count_against_the_budget_of_their_task() {
    let store = TempStore::new();
    let (calls, asked) = (Calls::default(), Calls::default());
    // Each round uses 200 tokens, half by the task and half by the judge.
    let task = strict_judge(asks("agent", &calls, 1), &asked)
        .on_reject(OnReject::Repair(10))
        .budget(Budget::new().tokens(500));
    let report = engine(&store)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(asked.load(Ordering::SeqCst), 2);
    assert_eq!(
        reason(&store, &report.run_id, "agent"),
        "verifier `judge`: the task used up its budget of 500 tokens"
    );
    assert_eq!(budgets(&store, &report.run_id)[0].used.tokens, 500);
}

#[tokio::test]
async fn the_budget_of_a_flow_covers_all_its_tasks() {
    let store = TempStore::new();
    let calls = Calls::default();
    let flow = Flow::new("f")
        .budget(Budget::new().steps(3))
        .task(asks("one", &calls, 2))
        .task(asks("two", &calls, 2).after(["one"]))
        .task(Task::new("plain", |_| async { Ok(json!(1)) }).after(["one"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["one"], TaskState::Done);
    assert_eq!(report.tasks["two"], TaskState::Failed);
    // It makes no calls, so there is nothing to stop.
    assert_eq!(report.tasks["plain"], TaskState::Done);
    assert_eq!(
        reason(&store, &report.run_id, "two"),
        "the run used up its budget of 3 steps"
    );
    let budget = &budgets(&store, &report.run_id)[0];
    assert_eq!((budget.task.as_deref(), budget.used.steps), (None, 3));
}

#[tokio::test]
async fn an_inner_flow_and_each_instance_have_their_own_budget() {
    let store = TempStore::new();
    let calls = Calls::default();
    let inner = Flow::new("inner")
        .budget(Budget::new().steps(3))
        .task(asks("a", &calls, 2))
        .task(asks("b", &calls, 2).after(["a"]));
    let made = calls.clone();
    let each = Task::new("each", move |ctx| {
        let calls = made.clone();
        async move {
            for question in 0..ctx.input::<u32>("n")? {
                ask(&ctx, &calls, question).await?;
            }
            Ok(Value::Null)
        }
    })
    .after(["list"])
    .map(Map::over("list", "n").tolerate(1))
    .budget(Budget::new().steps(2));
    let flow = Flow::new("f")
        .task(Task::flow("part", inner, "b"))
        .task(Task::new("list", |_| async { Ok(json!([1, 2, 3])) }))
        .task(each);
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    let states = ["part/a", "part/b", "each[0]", "each[1]", "each[2]"];
    assert_eq!(
        states.map(|task| report.tasks[task]),
        [
            TaskState::Done,
            TaskState::Failed,
            TaskState::Done,
            TaskState::Done,
            TaskState::Failed
        ]
    );
    assert_eq!(
        reason(&store, &report.run_id, "part/b"),
        "the flow `part` used up its budget of 3 steps"
    );
    let used: Vec<(Option<String>, u64)> = budgets(&store, &report.run_id)
        .into_iter()
        .map(|budget| (budget.task, budget.used.steps))
        .collect();
    let named = |name: &str, steps| (Some(name.to_owned()), steps);
    assert_eq!(
        used,
        [
            named("part", 3),
            named("each[0]", 1),
            named("each[1]", 2),
            named("each[2]", 2)
        ]
    );
}

#[tokio::test]
async fn usage_survives_an_interruption() {
    let store = TempStore::new();
    let calls = Calls::default();
    let made = calls.clone();
    let task = Task::new("agent", move |ctx| {
        let calls = made.clone();
        async move {
            // Each attempt asks something else, so no answer is taken again.
            for question in 0..2 {
                ask(&ctx, &calls, ctx.attempt * 10 + question).await?;
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(Value::Null)
        }
    })
    .budget(Budget::new().steps(3));
    let flow = Flow::new("f").task(task);
    let first = engine(&store);
    let both_calls = async {
        while calls.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Time to store what they used.
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    tokio::select! {
        ended = first.run(&flow, json!({})) => panic!("it ended as {ended:?}"),
        stopped = tokio::time::timeout(Duration::from_secs(30), both_calls) => stopped.unwrap(),
    }

    let run = Store::open(&store.0)
        .unwrap()
        .runs(1, Default::default())
        .unwrap()
        .remove(0)
        .id;
    let report = engine(&store).resume(&flow, &run).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(budgets(&store, &run)[0].used.steps, 3);
}

#[tokio::test]
async fn a_retry_by_hand_gives_the_whole_budget_again() {
    let store = TempStore::new();
    let calls = Calls::default();
    // Holds the run open until the agent was retried, and asks for that once.
    let path = store.0.clone();
    let person = Task::new("person", move |ctx| {
        let path = path.clone();
        async move {
            let mut store = Store::open(&path)?;
            let failures = |store: &Store| -> Result<usize, TaskError> {
                let history = store.history(&ctx.run_id)?;
                let failed = |entry: &&vetflow_core::HistoryEntry| {
                    entry.task.as_deref() == Some("agent") && entry.state == "failed"
                };
                Ok(history.iter().filter(failed).count())
            };
            while failures(&store)? < 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            store.request(&ctx.run_id, Control::Retry, Some("agent"), "ana", None)?;
            while failures(&store)? < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(Value::Null)
        }
    });
    let agent = Task::new("agent", {
        let calls = calls.clone();
        move |ctx| {
            let calls = calls.clone();
            async move {
                for question in 0..50 {
                    ask(&ctx, &calls, ctx.attempt * 100 + question).await?;
                }
                Ok(Value::Null)
            }
        }
    })
    .budget(Budget::new().steps(2));
    let flow = Flow::new("f").task(agent).task(person);
    let run = engine(&store);
    let report = tokio::time::timeout(Duration::from_secs(20), run.run(&flow, json!({})));
    let report = report.await.expect("the retry reached the run").unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(budgets(&store, &report.run_id)[0].used.steps, 2);
}

#[tokio::test]
async fn a_run_keeps_the_budgets_its_flow_has_now_and_prune_deletes_them() {
    let store = TempStore::new();
    let waits = |budget: Option<Budget>| {
        let mut task = Task::new("draft", |_| async { Ok(Value::Null) }).approve("editors");
        task = match budget {
            Some(budget) => task.budget(budget),
            None => task,
        };
        Flow::new("f").task(task)
    };
    let engine = engine(&store);
    let two = waits(Some(Budget::new().steps(2)));
    let run = engine.run(&two, json!({})).await.unwrap().run_id;
    assert_eq!(budgets(&store, &run)[0].limits, Budget::new().steps(2));
    engine.resume(&waits(None), &run).await.unwrap();
    assert_eq!(budgets(&store, &run), []);
    let five = waits(Some(Budget::new().steps(5)));
    engine.resume(&five, &run).await.unwrap();
    assert_eq!(budgets(&store, &run)[0].limits, Budget::new().steps(5));

    let mut opened = Store::open(&store.0).unwrap();
    opened
        .request(&run, Control::Approve, Some("draft"), "ana", None)
        .unwrap();
    engine.resume(&five, &run).await.unwrap();
    let pruned = opened.prune(i64::MAX, false).unwrap();
    assert_eq!(pruned.runs, 1);
    assert_eq!(opened.budgets(&run).unwrap(), []);
}

fn sleeps(name: &str, millis: u64) -> Task {
    Task::new(name, move |_| async move {
        tokio::time::sleep(Duration::from_millis(millis)).await;
        Ok(Value::Null)
    })
}

#[tokio::test]
async fn time_runs_out_over_all_the_attempts() {
    let store = TempStore::new();
    let attempts = Calls::default();
    let started = attempts.clone();
    let task = Task::new("slow", move |_| {
        started.fetch_add(1, Ordering::SeqCst);
        async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            Err::<Value, _>(TaskError::msg("again"))
        }
    })
    .retries(20)
    .retry_delay(Duration::ZERO)
    .budget(Budget::new().time(Duration::from_millis(500)));
    let report = engine(&store)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(
        reason(&store, &report.run_id, "slow"),
        "the task used up its budget of 500ms"
    );
    let used = budgets(&store, &report.run_id)[0].used.time_ms;
    assert!((490..900).contains(&used), "{used}");
}

#[tokio::test]
async fn a_shorter_timeout_still_applies_and_is_retried() {
    let store = TempStore::new();
    let task = sleeps("slow", 5_000)
        .timeout(Duration::from_millis(50))
        .retries(1)
        .retry_delay(Duration::ZERO)
        .budget(Budget::new().time(Duration::from_secs(60)));
    let report = engine(&store)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert_eq!(
        reason(&store, &report.run_id, "slow"),
        "timed out after 50ms"
    );
    let states = Store::open(&store.0).unwrap();
    let states = states.task_states(&report.run_id).unwrap();
    assert_eq!(states[0].attempt, 2);
}

/// Four tasks at the same time for 200 ms use 200 ms of the run and not 800,
/// and the one after them does not start its body once nothing is left.
#[tokio::test]
async fn tasks_that_run_together_use_the_time_of_a_run_once() {
    let store = TempStore::new();
    let names = ["a", "b", "c", "d"];
    let mut flow = Flow::new("f").budget(Budget::new().time(Duration::from_millis(600)));
    for name in names {
        flow = flow.task(sleeps(name, 200));
    }
    let bodies = Calls::default();
    let started = bodies.clone();
    let flow = flow.task(sleeps("long", 5_000).after(names)).task(
        Task::new("late", move |_| {
            started.fetch_add(1, Ordering::SeqCst);
            async { Ok(Value::Null) }
        })
        .after(["long"])
        .run_if(vetflow_core::RunIf::AllDone),
    );
    let clock = std::time::Instant::now();
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    let elapsed = i64::try_from(clock.elapsed().as_millis()).unwrap();
    for name in names {
        assert_eq!(report.tasks[name], TaskState::Done);
    }
    for name in ["long", "late"] {
        assert_eq!(report.tasks[name], TaskState::Failed);
        assert_eq!(
            reason(&store, &report.run_id, name),
            "the run used up its budget of 600ms"
        );
    }
    assert_eq!(bodies.load(Ordering::SeqCst), 0);
    let used = budgets(&store, &report.run_id)[0].used.time_ms;
    assert!((590..=elapsed).contains(&used), "{used} of {elapsed}");
}

#[test]
fn a_budget_that_makes_no_sense_is_refused() {
    let refusal = |flow: Flow| flow.check().unwrap_err().to_string();
    let task = || Task::new("a", |_| async { Ok(Value::Null) });
    let with = |budget| refusal(Flow::new("f").task(task().budget(budget)));
    assert_eq!(
        with(Budget::new()),
        "invalid flow f: task `a` has a budget without limits"
    );
    for budget in [
        Budget::new().steps(0),
        Budget::new().tokens(0),
        Budget::new().time(Duration::ZERO),
        Budget::new().cost(0.0),
        Budget::new().cost(-1.0),
        Budget::new().cost(f64::NAN),
    ] {
        assert_eq!(
            with(budget),
            "invalid flow f: task `a` has a budget with a limit that is not above zero"
        );
    }
    assert_eq!(
        refusal(Flow::new("f").task(task()).budget(Budget::new())),
        "invalid flow f: it has a budget without limits"
    );
    let inner = Task::flow("part", Flow::new("inner").task(task()), "a");
    assert_eq!(
        refusal(Flow::new("f").task(inner.budget(Budget::new().steps(1)))),
        "invalid flow f: task `part` is a flow, so it cannot have a budget, which goes on the flow itself"
    );
}
