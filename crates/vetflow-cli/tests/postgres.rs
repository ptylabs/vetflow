//! The command line on a store in the server that `VETFLOW_TEST_POSTGRES` names. It
//! does nothing without it.

use std::process::{Command, Output};

use serde_json::{Value, json};
use vetflow_core::{Engine, Flow, Task, TaskError};

fn vetflow(store: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_vetflow"))
        .env("VETFLOW_STORE", store)
        .args(args)
        .output()
        .unwrap()
}

fn json_of(store: &str, args: &[&str]) -> Value {
    let out = vetflow(store, &[args, &["--json"]].concat());
    assert!(out.status.success(), "{args:?}: {out:?}");
    serde_json::from_slice(&out.stdout).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_in_a_server_are_inspected_and_controlled() {
    let Ok(server) = std::env::var("VETFLOW_TEST_POSTGRES") else {
        return;
    };
    let name = ulid::Ulid::generate().to_string().to_lowercase();
    let store = format!("{server}?schema=cli_{name}");
    let flow = Flow::new("report")
        .task(Task::new("load", |_| async { Ok(json!([1, 2])) }))
        .task(
            Task::new("send", |_| async { Err(TaskError::msg("no paper")) })
                .after(["load"])
                .retries(1),
        );
    let run = Engine::new(&store).run(&flow, json!({})).await.unwrap();
    let id = run.run_id.as_str();

    let runs = json_of(&store, &["runs"]);
    assert_eq!(runs[0]["id"], id);
    assert_eq!(runs[0]["state"], "failed");
    let shown = vetflow(&store, &["show", id]);
    let shown = String::from_utf8(shown.stdout).unwrap();
    assert!(shown.contains("no paper"), "{shown}");

    let task = format!("{id}/send");
    for command in [
        &["status"][..],
        &["flows"],
        &["schedules"],
        &["workers"],
        &["show", id],
        &["timeline", id],
        &["stats", "report"],
        &["task", &task],
        &["logs", &task],
        &["key"],
        &["key", "rotate"],
        &["event", "arrived", "--project", "default"],
        &["ps"],
        &["shred", id],
        &["verify", id],
    ] {
        let out = vetflow(&store, command);
        assert!(out.status.success(), "{command:?}: {out:?}");
    }
    let pruned = json_of(&store, &["prune", "--older-than", "1h"]);
    assert_eq!(pruned["runs"], 0);
}

#[test]
fn a_password_is_neither_shown_nor_written_to_a_file() {
    let store = "postgres://me:hunter2@127.0.0.1:9/db";
    for args in [
        &["runs"][..],
        &["supervise"],
        &["service", "install", "--dry-run"],
    ] {
        let out = vetflow(store, args);
        let said = format!("{out:?}");
        assert!(!out.status.success(), "{args:?}");
        assert!(!said.contains("hunter2"), "{args:?}: {said}");
    }
}
