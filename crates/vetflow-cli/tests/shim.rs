//! These also test the whole exchange on the runner channel.
#![cfg(unix)]

use std::path::PathBuf;
use std::time::Duration;

use serde_json::{Value, json};
use vetflow_core::{Engine, Flow, Process, RunState, SecretRef, Store, Task};

struct TempStore(PathBuf);

impl TempStore {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("vetflow-shim-{}.db", ulid::Ulid::generate())))
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm", ".key"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}

/// `vetflow shim -- <command>`, with this test's PATH so the shim finds
/// `node`, since a process task starts with an empty environment. Under
/// `cargo llvm-cov` the shim also gets where to write its coverage.
fn shimmed(command: &[&str]) -> Process {
    let mut process = Process::new(env!("CARGO_BIN_EXE_vetflow"))
        .args(["shim", "--"])
        .args(command.iter().copied())
        .env("PATH", std::env::var("PATH").unwrap());
    if let Ok(profile) = std::env::var("LLVM_PROFILE_FILE") {
        process = process.env("LLVM_PROFILE_FILE", profile);
    }
    process
}

const NODE: &str = r#"
let text = "";
process.stdin.on("data", (chunk) => (text += chunk));
process.stdin.on("end", () => {
  const input = JSON.parse(text);
  console.error(`attempt ${input.attempt} of ${input.task}`);
  console.log(JSON.stringify({
    city: input.params.city,
    next: input.inputs.count.length + 1,
    key_length: input.secrets.key.length,
  }));
});
"#;

#[tokio::test]
async fn a_shell_and_a_node_script_run_as_tasks() {
    let store = TempStore::new();
    let key = std::env::temp_dir().join(format!("vetflow-shim-key-{}", ulid::Ulid::generate()));
    std::fs::write(&key, "sk-test-123").unwrap();
    let flow = Flow::new("scripts")
        .task(Task::process(
            "count",
            shimmed(&[
                "/bin/sh",
                "-c",
                r#"input=$(cat); echo "read the input" >&2; printf '{"length": %d}' "${#input}""#,
            ]),
        ))
        .task(
            Task::process("node", shimmed(&["node", "-e", NODE]))
                .after(["count"])
                .secret("key", SecretRef::file(&key)),
        );
    let report = Engine::new(&store.0)
        .poll_interval(Duration::from_millis(10))
        .run(&flow, json!({ "city": "Madrid" }))
        .await
        .unwrap();
    std::fs::remove_file(&key).unwrap();
    assert_eq!(report.state, RunState::Succeeded, "{report:?}");
    let length = report.outputs["count"]["length"].as_u64().unwrap();
    assert!(length > 50, "the input reached the script: {length}");
    assert_eq!(
        report.outputs["node"],
        json!({ "city": "Madrid", "next": length + 1, "key_length": 11 })
    );

    let logs = Store::open(&store.0).unwrap();
    let lines = |task| -> Vec<String> {
        logs.logs(&report.run_id, task, None, 0)
            .unwrap()
            .into_iter()
            .map(|entry| entry.line)
            .collect()
    };
    assert_eq!(lines("count"), ["read the input"]);
    assert_eq!(lines("node"), ["attempt 1 of node"]);
}

#[tokio::test]
async fn a_failing_program_or_one_that_prints_no_json_fails_its_task() {
    let store = TempStore::new();
    let flow = Flow::new("bad")
        .task(Task::process("exits", shimmed(&["/bin/sh", "-c", "exit 3"])).retries(1))
        .task(Task::process("prose", shimmed(&["/bin/echo", "hello"])))
        .task(Task::process("quiet", shimmed(&["/bin/sh", "-c", ":"])));
    let report = Engine::new(&store.0)
        .poll_interval(Duration::from_millis(10))
        .run(&flow, json!({}))
        .await
        .unwrap();
    assert_eq!(report.outputs["quiet"], Value::Null, "no output is null");
    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let failed = |task: &str| {
        history
            .iter()
            .rfind(|h| h.task.as_deref() == Some(task) && h.state == "failed")
            .unwrap()
            .clone()
    };
    let exits = failed("exits");
    assert_eq!(
        exits.reason.as_deref(),
        Some("/bin/sh exited with exit status: 3")
    );
    assert_eq!(exits.attempt, 2, "an error after the handshake is retried");
    let prose = failed("prose").reason.unwrap();
    assert!(
        prose.starts_with("/bin/echo printed something that is not JSON"),
        "{prose}"
    );
}
