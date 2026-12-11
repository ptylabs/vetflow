//! Runs the `vetflow` binary against a store written by the engine.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{Value, json};
use vetflow_core::{Engine, Flow, Task, TaskError};

struct TempStore(PathBuf);

impl Drop for TempStore {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}

fn vetflow(store: &Path, args: &[&str]) -> (bool, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_vetflow"))
        .arg("--store")
        .arg(store)
        .args(args)
        .output()
        .expect("run vetflow");
    let text = |b: Vec<u8>| String::from_utf8(b).expect("utf-8 output");
    (out.status.success(), text(out.stdout), text(out.stderr))
}

fn json_of(store: &Path, args: &[&str]) -> Value {
    let (ok, stdout, stderr) = vetflow(store, &[args, &["--json"]].concat());
    assert!(ok, "{stderr}");
    serde_json::from_str(&stdout).expect("valid JSON")
}

#[tokio::test]
async fn inspects_a_run_with_a_retry_and_a_skip() {
    let store =
        TempStore(std::env::temp_dir().join(format!("vetflow-cli-{}.db", std::process::id())));
    let flow = Flow::new("demo")
        .task(
            Task::new("flaky", |ctx| async move {
                if ctx.attempt == 1 {
                    return Err(TaskError::msg("first try fails"));
                }
                Ok(json!({ "rows": 3 }))
            })
            .retries(1),
        )
        .task(Task::new("broken", |_| async {
            Err::<Value, _>(TaskError::msg("always"))
        }))
        .task(Task::new("after", |_| async { Ok(Value::Null) }).after(["broken"]));
    let run_id = Engine::new(&store.0)
        .run(&flow, json!({ "day": 1 }))
        .await
        .unwrap()
        .run_id;
    let prefix = &run_id[..20];

    let runs = json_of(&store.0, &["runs", "--flow", "demo"]);
    assert_eq!(runs[0]["id"], run_id);
    assert_eq!(runs[0]["state"], "failed");

    let show = json_of(&store.0, &["show", prefix]);
    assert_eq!(show["params"], json!({ "day": 1 }));
    let states: Vec<(&str, &str, u64)> = show["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            (
                t["task"].as_str().unwrap(),
                t["state"].as_str().unwrap(),
                t["attempt"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        states,
        [
            ("flaky", "done", 2),
            ("broken", "failed", 1),
            ("after", "skipped", 0)
        ]
    );

    let task = json_of(&store.0, &["task", &format!("{prefix}/flaky")]);
    assert_eq!(task["output"], json!({ "rows": 3 }));
    assert_eq!(task["task"]["previous"], "running");
    assert_eq!(task["history"].as_array().unwrap().len(), 5);

    let (ok, table, _) = vetflow(&store.0, &["show", prefix]);
    assert!(
        ok && table.contains("TASK") && table.contains("skipped"),
        "{table}"
    );
}

#[test]
fn reports_a_missing_store_without_creating_it() {
    let path = std::env::temp_dir().join(format!("vetflow-cli-missing-{}.db", std::process::id()));
    let (ok, _, stderr) = vetflow(&path, &["runs"]);
    assert!(!ok);
    assert!(stderr.contains("store not found"), "{stderr}");
    assert!(!path.exists());
}
