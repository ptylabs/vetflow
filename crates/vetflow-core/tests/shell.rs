//! Tasks that run a command of the shell.
#![cfg(unix)]

use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{Engine, Flow, RunReport, RunState, SecretRef, Shell, Store, Task};

async fn run(store: &TempStore, flow: &Flow, params: Value) -> RunReport {
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    engine.run(flow, params).await.unwrap()
}

/// The output of a flow with this task alone.
async fn output(task: Task, params: Value) -> Value {
    let store = TempStore::new();
    let report = run(&store, &Flow::new("f").task(task), params).await;
    assert_eq!(report.state, RunState::Succeeded, "{report:?}");
    report.outputs.values().next().unwrap().clone()
}

/// The reason why a flow with this task alone failed, and its attempts.
async fn failure(task: Task, params: Value) -> (String, u32) {
    let store = TempStore::new();
    let report = run(&store, &Flow::new("f").task(task), params).await;
    assert_eq!(report.state, RunState::Failed);
    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let last = history.iter().rfind(|h| h.task.is_some()).unwrap();
    (last.reason.clone().unwrap(), last.attempt)
}

#[tokio::test]
async fn what_a_command_prints_is_its_output_and_its_log() {
    let store = TempStore::new();
    let command = "echo one; echo; echo aside >&2; printf 'ol\\351 two\\n\\n'";
    let flow = Flow::new("f").task(Task::shell("say", command));
    let report = run(&store, &flow, json!({})).await;
    assert_eq!(report.outputs["say"], "one\n\nol\u{fffd} two");
    let log = Store::open(&store.0)
        .unwrap()
        .logs(&report.run_id, "say", None, 0)
        .unwrap();
    let lines: Vec<_> = log.iter().map(|entry| entry.line.as_str()).collect();
    let (os, arch) = (std::env::consts::OS, std::env::consts::ARCH);
    let here = std::env::current_dir().unwrap();
    assert_eq!(
        lines[0],
        format!("sh on {os} {arch}, in {}", here.display())
    );
    assert_eq!(lines[1], format!("$ {command}"));
    let mut lines = lines[2..].to_vec();
    lines.sort_unstable();
    assert_eq!(lines, ["", "", "aside", "ol\u{fffd} two", "one"]);
}

#[tokio::test]
async fn a_long_output_arrives_whole() {
    let printed = output(Task::shell("count", "seq 20000"), json!({})).await;
    let lines: Vec<_> = printed.as_str().unwrap().lines().collect();
    assert_eq!((lines.len(), lines[19_999]), (20_000, "20000"));
}

#[tokio::test]
async fn a_command_that_fails_says_why_and_is_retried() {
    let fails = "echo first >&2; echo 'no such table' >&2; echo >&2; exit 3";
    let task = Task::shell("load", fails).retries(1);
    let (reason, attempts) = failure(task.retry_delay(Duration::ZERO), json!({})).await;
    let ended = |status: u8| {
        let os = std::env::consts::OS;
        format!("the command ended with exit status {status} in sh on {os}")
    };
    assert_eq!(reason, format!("{}: no such table", ended(3)));
    assert_eq!(attempts, 2);

    let (reason, _) = failure(Task::shell("load", "false\necho went on"), json!({})).await;
    assert_eq!(reason, ended(1));
}

#[tokio::test]
async fn a_program_that_is_not_installed_fails_once_and_is_named() {
    let task = Task::shell("find", "no-such-program here").retries(3);
    let (reason, attempts) = failure(task, json!({})).await;
    assert!(reason.contains("no-such-program"), "{reason}");
    assert!(reason.contains("not installed on this machine"), "{reason}");
    assert_eq!(attempts, 1, "another attempt would not find it either");
}

#[tokio::test]
async fn values_reach_the_command_as_variables_and_never_as_code() {
    let hostile = "$(touch pwned); `touch pwned` \"'";
    let folder = tempfile::tempdir().unwrap();
    let show = Shell::new(r#"printf '%s|%s|%s|%s' "$rows" "$day" "$n" "${PATHLIKE-unset}""#)
        .reads(["rows", "day", "n", "PATHLIKE"])
        .env("PATHLIKE", "from outside")
        .dir(folder.path());
    let flow = Flow::new("f")
        .task(Task::new("rows", |_| async { Ok(json!([1, {"a": "b"}])) }))
        .task(Task::shell("show", show).after(["rows"]));
    let store = TempStore::new();
    let params = json!({"day": hostile, "n": 4, "PATHLIKE": null});
    let report = run(&store, &flow, params).await;
    assert_eq!(
        report.outputs["show"],
        format!(r#"[1,{{"a":"b"}}]|{hostile}|4|unset"#)
    );
    assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn a_command_has_the_environment_and_the_folder_of_the_flow() {
    let here = std::env::current_dir().unwrap();
    let place = output(Task::shell("where", "pwd -P; echo \"$PATH\""), json!({})).await;
    let path = std::env::var("PATH").unwrap();
    let here = here.canonicalize().unwrap();
    assert_eq!(place, format!("{}\n{path}", here.display()));

    let elsewhere = Shell::new("pwd; echo $GIVEN").dir("/").env("GIVEN", "yes");
    let place = output(Task::shell("where", elsewhere), json!({})).await;
    assert_eq!(place, "/\nyes");
}

#[tokio::test]
async fn what_cannot_work_fails_once_and_says_why() {
    let reads = |name: &str| Task::shell("t", Shell::new("true").reads([name])).retries(3);
    let (reason, attempts) = failure(reads("dya"), json!({"day": 1})).await;
    let neither = "neither a task it runs after nor a run parameter";
    assert_eq!(
        reason,
        format!("the command reads `dya`, which is {neither}")
    );
    assert_eq!(attempts, 1);

    let (reason, _) = failure(reads("max-rows"), json!({"max-rows": 1})).await;
    assert!(
        reason.contains("cannot be the name of a variable"),
        "{reason}"
    );

    let (reason, _) = failure(reads("big"), json!({"big": "x".repeat(3_000_000)})).await;
    assert!(reason.contains("does not fit"), "{reason}");

    let secret = Task::shell("t", "true").secret("PATH", SecretRef::env("PATH"));
    let (reason, _) = failure(secret, json!({})).await;
    assert!(reason.contains("cannot receive secrets"), "{reason}");

    let nowhere = Shell::new("true").dir("/no/such/folder");
    let (reason, _) = failure(Task::shell("t", nowhere), json!({})).await;
    assert!(reason.starts_with("cannot start the shell"), "{reason}");
}

#[tokio::test]
async fn a_timeout_stops_the_programs_that_the_shell_started() {
    let folder = tempfile::tempdir().unwrap();
    // The one that would write the file is a child of the shell.
    let command = Shell::new("sh -c 'touch started; sleep 2; touch late' | cat").dir(folder.path());
    let task = Task::shell("slow", command).timeout(Duration::from_secs(1));
    let began = Instant::now();
    let (reason, _) = failure(task, json!({})).await;
    assert!(reason.contains("timed out"), "{reason}");
    let left = Duration::from_millis(3500).saturating_sub(began.elapsed());
    tokio::time::sleep(left).await;
    assert!(folder.path().join("started").exists());
    assert!(!folder.path().join("late").exists(), "it was not stopped");
}

#[tokio::test]
async fn another_command_is_not_answered_from_the_cache() {
    let store = TempStore::new();
    let folder = tempfile::tempdir().unwrap();
    let flow = |text: &str, folder: &Path| {
        let command = Shell::new(format!("echo x >> runs; echo {text}")).dir(folder);
        Flow::new("f").task(Task::shell("say", command).cache(true))
    };
    for (text, runs) in [("one", 1), ("one", 1), ("two", 2)] {
        let report = run(&store, &flow(text, folder.path()), json!({})).await;
        assert_eq!(report.outputs["say"], text);
        let written = std::fs::read_to_string(folder.path().join("runs")).unwrap();
        assert_eq!(written.lines().count(), runs);
    }
}
