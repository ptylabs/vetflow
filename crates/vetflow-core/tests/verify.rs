//! Verifiers and what a rejection does: retry, repair, abort, or fail.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{
    Engine, Flow, OnReject, RunFilter, RunState, Store, Task, TaskError, TaskState, Usage, Verdict,
    VerifyCtx,
};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// A counter shared with task bodies and verifiers.
fn counter() -> Arc<AtomicU32> {
    Arc::new(AtomicU32::new(0))
}

/// A task that returns its attempt number, so verifiers can tell attempts apart.
fn numbered(name: &str, calls: &Arc<AtomicU32>) -> Task {
    let calls = Arc::clone(calls);
    Task::new(name, move |ctx| {
        calls.fetch_add(1, Ordering::SeqCst);
        async move { Ok(json!(ctx.attempt)) }
    })
}

/// Passes once the output reaches `from`.
async fn passes_from(from: u64, ctx: VerifyCtx) -> Result<Verdict, TaskError> {
    let n = ctx.output.as_u64().unwrap_or(0);
    Ok(if n >= from {
        Verdict::Pass
    } else {
        Verdict::Reject(format!("{n} is too low"))
    })
}

#[tokio::test]
async fn repair_gives_the_task_every_earlier_rejection_until_it_passes() {
    let store = TempStore::new();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_by_task = Arc::clone(&seen);
    let flow = Flow::new("f").task(
        Task::new("draft", move |ctx| {
            seen_by_task.lock().unwrap().push(ctx.feedback.clone());
            async move { Ok(json!(ctx.attempt)) }
        })
        .verify("enough", |ctx| passes_from(3, ctx))
        .on_reject(OnReject::Repair(3)),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(report.tasks["draft"], TaskState::Verified);
    assert_eq!(report.outputs["draft"], json!(3));

    let seen = seen.lock().unwrap();
    assert_eq!(seen[0], Vec::<String>::new());
    assert_eq!(
        seen[2],
        vec!["enough: 1 is too low", "enough: 2 is too low"],
        "the third attempt sees both rejections"
    );

    let verdicts = Store::open(&store.0)
        .unwrap()
        .verdicts(&report.run_id)
        .unwrap();
    let passed: Vec<(u32, bool)> = verdicts.iter().map(|v| (v.attempt, v.passed)).collect();
    assert_eq!(passed, [(1, false), (2, false), (3, true)]);
}

#[tokio::test]
async fn a_verdict_keeps_the_tokens_and_cost_its_verifier_recorded() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(
        Task::new("draft", |_| async { Ok(json!("text")) })
            .verify("free", |_| async { Ok(Verdict::Pass) })
            .verify("judge", |ctx| async move {
                // Two calls, and only the second was given prices.
                ctx.record_usage(Usage {
                    input_tokens: 100,
                    output_tokens: 10,
                    cost: None,
                });
                ctx.record_usage(Usage {
                    input_tokens: 50,
                    output_tokens: 5,
                    cost: Some(0.25),
                });
                Ok(Verdict::Pass)
            }),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["draft"], TaskState::Verified);

    let verdicts = Store::open(&store.0)
        .unwrap()
        .verdicts(&report.run_id)
        .unwrap();
    assert_eq!(verdicts[0].usage, None);
    assert_eq!(
        verdicts[1].usage,
        Some(Usage {
            input_tokens: 150,
            output_tokens: 15,
            cost: Some(0.25),
        })
    );
}

#[tokio::test]
async fn retry_runs_the_task_again_without_feedback_and_then_fails_it() {
    let store = TempStore::new();
    let feedback_seen = counter();
    let seen = Arc::clone(&feedback_seen);
    let flow = Flow::new("f")
        .task(
            Task::new("draft", move |ctx| {
                if !ctx.feedback.is_empty() {
                    seen.fetch_add(1, Ordering::SeqCst);
                }
                async move { Ok(json!(ctx.attempt)) }
            })
            .verify("never", |ctx| passes_from(99, ctx))
            .on_reject(OnReject::Retry(1)),
        )
        .task(Task::new("publish", |_| async { Ok(json!(1)) }).after(["draft"]));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(report.tasks["draft"], TaskState::Failed);
    assert_eq!(report.tasks["publish"], TaskState::Skipped);
    assert_eq!(feedback_seen.load(Ordering::SeqCst), 0);

    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let failed = history
        .iter()
        .find(|e| e.task.as_deref() == Some("draft") && e.state == "failed")
        .unwrap();
    assert_eq!(failed.attempt, 2);
    assert_eq!(
        failed.reason.as_deref(),
        Some("rejected by `never`: 2 is too low")
    );
}

#[tokio::test]
async fn by_default_the_first_rejection_fails_the_task() {
    let store = TempStore::new();
    let calls = counter();
    let flow =
        Flow::new("f").task(numbered("draft", &calls).verify("never", |ctx| passes_from(99, ctx)));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["draft"], TaskState::Failed);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn abort_stops_the_whole_run_at_the_first_rejection() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(
            Task::new("draft", |_| async { Ok(json!(0)) })
                .verify("never", |ctx| passes_from(99, ctx))
                .on_reject(OnReject::Abort),
        )
        .task(Task::new("slow", |ctx| async move {
            ctx.cancel.cancelled().await;
            Ok(Value::Null)
        }))
        .task(Task::new("after", |_| async { Ok(json!(1)) }).after(["slow"]));
    let report = tokio::time::timeout(
        Duration::from_secs(10),
        engine(&store).run(&flow, json!({})),
    )
    .await
    .expect("abort does not wait for the slow task")
    .unwrap();
    assert_eq!(report.state, RunState::Failed);
    assert_eq!(report.tasks["draft"], TaskState::Failed);
    assert_eq!(report.tasks["slow"], TaskState::Cancelled);
    assert_eq!(report.tasks["after"], TaskState::Cancelled);
}

#[tokio::test]
async fn verifiers_run_in_order_and_the_first_rejection_stops_the_rest() {
    let store = TempStore::new();
    let second = counter();
    let second_calls = Arc::clone(&second);
    let flow = Flow::new("f").task(
        Task::new("draft", |_| async { Ok(json!(1)) })
            .verify("first", |ctx| passes_from(99, ctx))
            .verify("second", move |_| {
                second_calls.fetch_add(1, Ordering::SeqCst);
                async { Ok(Verdict::Pass) }
            }),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["draft"], TaskState::Failed);
    assert_eq!(second.load(Ordering::SeqCst), 0);
    let verdicts = Store::open(&store.0)
        .unwrap()
        .verdicts(&report.run_id)
        .unwrap();
    assert_eq!(verdicts.len(), 1);
    assert_eq!(verdicts[0].verifier, "first");
}

#[tokio::test]
async fn the_next_task_waits_for_the_verifiers_and_reads_the_verified_output() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(
            Task::new("draft", |ctx| async move { Ok(json!(ctx.attempt * 10)) }).verify(
                "slow check",
                |_| async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    Ok(Verdict::Pass)
                },
            ),
        )
        .task(
            Task::new("publish", |ctx| async move {
                Ok(json!(ctx.input::<u32>("draft")? + 1))
            })
            .after(["draft"]),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.outputs["publish"], json!(11));

    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let at = |task: &str, state: &str| {
        history
            .iter()
            .find(|e| e.task.as_deref() == Some(task) && e.state == state)
            .unwrap()
            .seq
    };
    assert!(at("draft", "done") < at("draft", "verified"));
    assert!(at("draft", "verified") < at("publish", "running"));
}

#[tokio::test]
async fn a_cached_output_is_reused_only_after_the_same_verifiers_passed_it() {
    let store = TempStore::new();
    let calls = counter();
    let checks = counter();
    let flow = |verifier: &str| {
        let checks = Arc::clone(&checks);
        Flow::new("f").task(
            numbered("draft", &calls)
                .cache(true)
                .verify(verifier, move |_| {
                    checks.fetch_add(1, Ordering::SeqCst);
                    async { Ok(Verdict::Pass) }
                }),
        )
    };
    for _ in 0..2 {
        let report = engine(&store)
            .run(&flow("length"), json!({}))
            .await
            .unwrap();
        assert_eq!(report.tasks["draft"], TaskState::Verified);
    }
    assert_eq!(
        (calls.load(Ordering::SeqCst), checks.load(Ordering::SeqCst)),
        (1, 1)
    );

    engine(&store).run(&flow("judge"), json!({})).await.unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "other verifiers never passed the cached output"
    );
}

#[tokio::test]
async fn an_output_that_was_rejected_is_never_cached() {
    let store = TempStore::new();
    let calls = counter();
    let flow = Flow::new("f").task(
        numbered("draft", &calls)
            .cache(true)
            .verify("never", |ctx| passes_from(99, ctx)),
    );
    for _ in 0..2 {
        engine(&store).run(&flow, json!({})).await.unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_crash_while_verifying_runs_only_the_verifiers_again() {
    let store = TempStore::new();
    let calls = counter();
    let hangs = Flow::new("f").task(numbered("draft", &calls).verify("judge", |_| async {
        std::future::pending::<()>().await;
        Ok(Verdict::Pass)
    }));
    // Dropping the run while the verifier waits stops it as a crash would.
    let crashing = engine(&store);
    let run = tokio::time::timeout(Duration::from_millis(300), crashing.run(&hangs, json!({})));
    assert!(run.await.is_err());

    let s = Store::open(&store.0).unwrap();
    let run_id = s.runs(1, RunFilter::default()).unwrap().remove(0).id;
    let passes = Flow::new("f")
        .task(numbered("draft", &calls).verify("judge", |_| async { Ok(Verdict::Pass) }));
    let report = engine(&store).resume(&passes, &run_id).await.unwrap();
    assert_eq!(report.tasks["draft"], TaskState::Verified);
    assert_eq!(report.outputs["draft"], json!(1));
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the body ran once");
}

#[tokio::test]
async fn an_error_in_a_verifier_fails_the_attempt_and_retries_apply() {
    let store = TempStore::new();
    let calls = counter();
    let flow = Flow::new("f").task(
        numbered("draft", &calls)
            .retries(1)
            .retry_delay(Duration::from_millis(1))
            .verify("judge", |ctx| async move {
                if ctx.attempt == 1 {
                    Err(TaskError::msg("provider timed out"))
                } else {
                    Ok(Verdict::Pass)
                }
            }),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["draft"], TaskState::Verified);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    assert!(history.iter().any(|e| {
        e.reason
            .as_deref()
            .is_some_and(|r| r.contains("verifier `judge`: provider timed out"))
    }));
}

#[tokio::test]
async fn a_verifier_sees_the_inputs_the_output_was_made_from() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(Task::new("source", |_| async { Ok(json!("the facts")) }))
        .task(
            Task::new("summary", |_| async { Ok(json!("the facts, shorter")) })
                .after(["source"])
                .verify("faithful", |ctx| async move {
                    let source = ctx.inputs["source"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string();
                    let summary = ctx.output.as_str().unwrap_or_default();
                    Ok(if summary.starts_with(&source) {
                        Verdict::Pass
                    } else {
                        Verdict::Reject("does not use the source".into())
                    })
                }),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["summary"], TaskState::Verified);
}

#[cfg(feature = "schema")]
#[tokio::test]
async fn schema_rejects_an_output_with_every_mismatch_and_repair_fixes_it() {
    let store = TempStore::new();
    let schema = json!({
        "type": "object",
        "properties": {"title": {"type": "string"}, "words": {"type": "integer"}},
        "required": ["title", "words"],
    });
    let flow = Flow::new("f").task(
        Task::new("summary", |ctx| async move {
            Ok(if ctx.feedback.is_empty() {
                json!({"words": "many"})
            } else {
                json!({"title": "fixed", "words": 2})
            })
        })
        .schema(&schema)
        .unwrap()
        .on_reject(OnReject::Repair(1)),
    );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["summary"], TaskState::Verified);

    let verdicts = Store::open(&store.0)
        .unwrap()
        .verdicts(&report.run_id)
        .unwrap();
    assert_eq!(verdicts[0].verifier, "schema");
    let feedback = verdicts[0].feedback.as_deref().unwrap();
    let mut lines: Vec<&str> = feedback.lines().collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        [
            "\"title\" is a required property",
            "at /words: \"many\" is not of type \"integer\"",
        ],
        "{feedback}"
    );
    assert!(verdicts[1].passed);
}

#[cfg(feature = "schema")]
#[test]
fn an_invalid_schema_is_refused_when_the_task_is_declared() {
    let task = Task::new("summary", |_| async { Ok(json!(1)) });
    let Err(err) = task.schema(&json!({"type": 12})) else {
        panic!("an invalid schema was accepted")
    };
    assert!(
        err.to_string().contains("task `summary`: invalid schema"),
        "{err}"
    );
}

#[tokio::test]
async fn a_run_with_verdicts_can_be_pruned() {
    let store = TempStore::new();
    let task =
        Task::new("n", |_| async { Ok(json!(1)) }).verify("any", |_| async { Ok(Verdict::Pass) });
    let flow = Flow::new("f").task(task);
    let run = engine(&store).run(&flow, json!({})).await.unwrap().run_id;
    let mut s = Store::open(&store.0).unwrap();
    assert_eq!(s.prune(i64::MAX, false).unwrap().runs, 1);
    assert!(s.verdicts(&run).unwrap().is_empty());
}
