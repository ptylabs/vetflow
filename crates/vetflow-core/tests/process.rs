//! `process` tasks that fail before or during the handshake. The full
//! exchange with a program is tested through `vetflow-shim`.
#![cfg(unix)]

use std::time::Duration;

use serde_json::json;
mod common;

use common::TempStore;
use vetflow_core::{Engine, Flow, Process, RunState, Store, Task, TaskState};

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

/// The reason the task failed, and how many attempts it had.
fn failure(store: &TempStore, run_id: &str, task: &str) -> (String, u32) {
    let history = Store::open(&store.0).unwrap().history(run_id).unwrap();
    let last = history
        .iter()
        .rfind(|h| h.task.as_deref() == Some(task))
        .unwrap();
    assert_eq!(last.state, "failed");
    (last.reason.clone().unwrap(), last.attempt)
}

fn log(store: &TempStore, run_id: &str, task: &str) -> Vec<String> {
    Store::open(&store.0)
        .unwrap()
        .logs(run_id, task, None, 0)
        .unwrap()
        .into_iter()
        .map(|entry| entry.line)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_program_that_never_answers_fails_the_handshake_once() {
    let store = TempStore::new();
    let flow =
        Flow::new("f").task(Task::process("silent", Process::new("sleep").arg("30")).retries(2));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let (reason, attempt) = failure(&store, &report.run_id, "silent");
    assert_eq!(reason, "handshake: no answer within 5s");
    assert_eq!(attempt, 1, "a failed handshake is not retried");
}

#[tokio::test]
async fn a_program_starts_empty_in_its_own_folder_and_its_output_is_logged() {
    let store = TempStore::new();
    let script =
        "echo to stderr >&2; echo to stdout; echo \"HOME=$HOME\"; echo \"GIVEN=$GIVEN\"; pwd";
    let flow = Flow::new("f").task(Task::process(
        "plain",
        Process::new("/bin/sh")
            .args(["-c", script])
            .env("GIVEN", "yes"),
    ));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.tasks["plain"], TaskState::Failed);
    let (reason, _) = failure(&store, &report.run_id, "plain");
    assert_eq!(
        reason,
        "handshake: the task closed the channel before saying hello"
    );

    let mut lines = log(&store, &report.run_id, "plain");
    lines.sort();
    let folder = lines.iter().find(|l| l.contains("vetflow-task-")).unwrap();
    assert!(
        !std::path::Path::new(folder).exists(),
        "the folder goes with the attempt"
    );
    for expected in ["to stderr", "to stdout", "HOME=", "GIVEN=yes"] {
        assert!(
            lines.iter().any(|l| l == expected),
            "{expected} in {lines:?}"
        );
    }
}

#[tokio::test]
async fn a_missing_program_fails_without_retries() {
    let store = TempStore::new();
    let flow =
        Flow::new("f").task(Task::process("ghost", Process::new("/no/such/program")).retries(3));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    let (reason, attempt) = failure(&store, &report.run_id, "ghost");
    assert!(
        reason.starts_with("cannot start /no/such/program"),
        "{reason}"
    );
    assert_eq!(attempt, 1);
}
