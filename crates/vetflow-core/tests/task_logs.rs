//! What task bodies write with `ctx.log` is kept per attempt.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{Engine, Flow, RunState, Store, Task, TaskError};

#[tokio::test]
async fn each_attempt_keeps_its_own_lines() {
    let store = TempStore::new();
    let calls = Arc::new(AtomicU32::new(0));
    let counter = calls.clone();
    let flow = Flow::new("f").task(
        Task::new("flaky", move |ctx| {
            let counter = counter.clone();
            async move {
                let call = counter.fetch_add(1, Ordering::SeqCst) + 1;
                ctx.log(format!("starting call {call}"));
                if call == 1 {
                    return Err::<Value, _>(TaskError::msg("boom"));
                }
                let logger = ctx.logger();
                ctx.blocking(move || logger.log("from a blocking thread"))
                    .await?;
                Ok(json!(call))
            }
        })
        .retries(1),
    );
    let report = Engine::new(&store.0)
        .poll_interval(Duration::from_millis(10))
        .run(&flow, json!({}))
        .await
        .unwrap();
    assert_eq!(report.state, RunState::Succeeded);

    let store = Store::open(&store.0).unwrap();
    let lines = |attempt| -> Vec<String> {
        store
            .logs(&report.run_id, "flaky", attempt, 0)
            .unwrap()
            .into_iter()
            .map(|entry| entry.line)
            .collect()
    };
    assert_eq!(lines(Some(1)), ["starting call 1"]);
    assert_eq!(
        lines(Some(2)),
        ["starting call 2", "from a blocking thread"]
    );
    assert_eq!(lines(None).len(), 3);

    let all = store.logs(&report.run_id, "flaky", None, 0).unwrap();
    let after_first = store
        .logs(&report.run_id, "flaky", None, all[0].seq)
        .unwrap();
    assert_eq!(after_first.len(), 2, "a reader can ask for what is new");
}
