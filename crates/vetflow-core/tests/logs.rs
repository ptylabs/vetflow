//! What the engine writes to the log. It lives in its own test binary because
//! a subscriber set for one test thread can miss events while other tests run
//! in the same process.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{Engine, Flow, SecretRef, Task, TaskError};

const KEY: &str = "sk-live-91c3e0";

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// Collects what the engine logs, so a test can read it back.
#[derive(Clone, Default)]
struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn failed_attempts_show_up_in_the_log() {
    let store = TempStore::new();
    let log = Captured::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let key_file = store.0.with_extension("key");
    std::fs::write(&key_file, KEY).unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let flow = Flow::new("f")
        .task(
            Task::new("flaky", move |_| {
                let counter = counter.clone();
                async move {
                    if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                        Err(TaskError::msg("429 Too Many Requests"))
                    } else {
                        Ok(Value::Null)
                    }
                }
            })
            .retries(1),
        )
        .task(Task::new("broken", |_| async {
            Err::<Value, _>(TaskError::msg("boom"))
        }))
        .task(
            Task::new("leaky", |ctx| {
                let key = ctx.secret("key").map(|key| key.expose().to_string());
                async move { Err::<Value, _>(TaskError::msg(format!("refused {}", key?))) }
            })
            .retries(1)
            .secret("key", SecretRef::file(&key_file)),
        );
    engine(&store).run(&flow, json!({})).await.unwrap();

    let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    let line_of = |task: &str| {
        log.lines()
            .find(|line| line.contains(task))
            .unwrap_or_default()
    };
    let flaky = line_of("task=flaky");
    assert!(
        flaky.contains("WARN") && flaky.contains("trying again"),
        "{log}"
    );
    assert!(flaky.contains("429 Too Many Requests"), "{log}");
    let broken = line_of("task=broken");
    assert!(broken.contains("ERROR") && broken.contains("boom"), "{log}");
    let leaky: Vec<_> = log.lines().filter(|l| l.contains("task=leaky")).collect();
    assert_eq!(leaky.len(), 2, "one retry and one failure: {log}");
    assert!(
        leaky.iter().all(|l| l.contains("refused [redacted]")),
        "{log}"
    );
    assert!(!log.contains(KEY), "the secret value is in the log: {log}");
    let _ = std::fs::remove_file(&key_file);
}
