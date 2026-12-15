//! Secrets reach the task body and nothing else: not the store file, not the
//! history, not the outputs passed to other tasks.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{Engine, Flow, RunState, SecretRef, Store, Task, TaskError, TaskState};

const VALUE: &str = "vf-test-secret-7f3a9c";

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// A file holding `VALUE`, removed on drop.
struct SecretFile(PathBuf);

impl SecretFile {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("vetflow-secret-{}", ulid::Ulid::generate()));
        std::fs::write(&path, format!("{VALUE}\n")).unwrap();
        Self(path)
    }
}

impl Drop for SecretFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[tokio::test]
async fn a_secret_value_never_reaches_the_store() {
    let store = TempStore::new();
    let file = SecretFile::new();
    let flow = Flow::new("f")
        .task(
            Task::new("leaky", |ctx| async move {
                let key = ctx.secret("key")?.expose().to_string();
                ctx.log(format!("calling with {key}"));
                Ok(json!({ "echo": format!("key is {key}"), key.clone(): 1 }))
            })
            .secret("key", SecretRef::file(&file.0)),
        )
        .task(
            Task::new("fails", |ctx| async move {
                let key = ctx.secret("key")?.expose();
                Err::<Value, _>(TaskError::msg(format!("rejected key {key}")))
            })
            .secret("key", SecretRef::file(&file.0)),
        )
        .task(
            Task::new("reader", |ctx| async move {
                let leaked: Value = ctx.input("leaky")?;
                Ok(leaked)
            })
            .after(["leaky"]),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let redacted = json!({ "echo": "key is [redacted]", "[redacted]": 1 });
    assert_eq!(report.outputs["leaky"], redacted);
    assert_eq!(
        report.outputs["reader"], redacted,
        "other tasks see the redacted output"
    );

    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let failure = history
        .iter()
        .find(|h| h.task.as_deref() == Some("fails") && h.state == "failed")
        .unwrap();
    assert_eq!(failure.reason.as_deref(), Some("rejected key [redacted]"));
    let logs = Store::open(&store.0)
        .unwrap()
        .logs(&report.run_id, "leaky", None, 0)
        .unwrap();
    assert_eq!(logs[0].line, "calling with [redacted]");

    for suffix in ["", "-wal", "-shm"] {
        let path = format!("{}{suffix}", store.0.display());
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        let found = bytes.windows(VALUE.len()).any(|w| w == VALUE.as_bytes());
        assert!(!found, "the secret value is in {path}");
    }
}

#[tokio::test]
async fn a_new_secret_version_runs_a_cached_task_again() {
    let store = TempStore::new();
    let file = SecretFile::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let flow = |version: &str| {
        let calls = Arc::clone(&calls);
        Flow::new("f").task(
            Task::new("call", move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                async { Ok(json!("answer")) }
            })
            .cache(true)
            .secret("key", SecretRef::file(&file.0).version(version)),
        )
    };
    let e = engine(&store);
    e.run(&flow("1"), json!({})).await.unwrap();
    e.run(&flow("1"), json!({})).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1, "same version, cache hit");
    e.run(&flow("2"), json!({})).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2, "new version, cache miss");
}

#[tokio::test]
async fn a_missing_secret_fails_the_task_and_says_which_one() {
    let store = TempStore::new();
    let flow = Flow::new("f")
        .task(
            Task::new("needs_key", |_| async { Ok(Value::Null) })
                .secret("key", SecretRef::env("VETFLOW_TEST_SURELY_NOT_SET")),
        )
        .task(
            // Cargo sets this variable for every test process.
            Task::new("has_key", |ctx| async move {
                Ok(json!(!ctx.secret("dir")?.expose().is_empty()))
            })
            .secret("dir", SecretRef::env("CARGO_MANIFEST_DIR")),
        );
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["needs_key"], TaskState::Failed);
    assert_eq!(report.outputs["has_key"], json!(true));
    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let failure = history
        .iter()
        .find(|h| h.task.as_deref() == Some("needs_key") && h.state == "failed")
        .unwrap();
    assert_eq!(
        failure.reason.as_deref(),
        Some("secret `key`: environment variable VETFLOW_TEST_SURELY_NOT_SET is not set")
    );
}
