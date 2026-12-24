#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::json;
use vetflow_core::{RunFilter, RunState, RunSummary, Store};

struct TempFolder(PathBuf);

impl Drop for TempFolder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Serves the folder until a run succeeds, and gives that run.
fn first_run(manifests: &Path, store: &Path) -> RunSummary {
    let mut serve = Command::new(env!("CARGO_BIN_EXE_vetflow"))
        .arg("--store")
        .arg(store)
        .arg("serve")
        .arg(manifests)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let run = loop {
        assert!(Instant::now() < deadline, "no run succeeded in time");
        std::thread::sleep(Duration::from_millis(200));
        let Ok(store) = Store::open(store) else {
            continue;
        };
        let filter = RunFilter {
            state: Some(RunState::Succeeded),
            ..RunFilter::default()
        };
        // The first run, since under coverage each one leaves profiles in the
        // folder and the next would count them. They come newest first.
        if let Some(run) = store.runs(u32::MAX, filter).unwrap().pop() {
            break run;
        }
    };
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(serve.id() as i32).unwrap(),
        rustix::process::Signal::TERM,
    )
    .unwrap();
    assert!(serve.wait().unwrap().success(), "SIGTERM stops it cleanly");
    run
}

#[test]
fn serves_the_example_manifest_on_its_schedule() {
    let folder =
        TempFolder(std::env::temp_dir().join(format!("vetflow-serve-{}", ulid::Ulid::generate())));
    let manifests = folder.0.join("manifests");
    std::fs::create_dir_all(&manifests).unwrap();
    // The example runs every minute, here every second.
    let example = include_str!("../../../examples/manifests/files.toml");
    assert!(example.contains("cron = \"* * * * *\""));
    let fast = example.replace("cron = \"* * * * *\"", "cron = \"* * * * * *\"");
    std::fs::write(manifests.join("files.toml"), fast).unwrap();
    let store = folder.0.join("runs.db");

    let run = first_run(&manifests, &store);
    assert_eq!(
        (run.project.as_str(), run.flow.as_str()),
        ("manifests", "files")
    );
    let store = Store::open(&store).unwrap();
    let count = store
        .task_states(&run.id)
        .unwrap()
        .into_iter()
        .find(|t| t.task == "count")
        .unwrap();
    // The folder holds the manifest alone.
    assert_eq!(
        store.get_blob(&run.id, &count.output.unwrap()).unwrap(),
        json!(1)
    );
    let report: Vec<String> = store
        .logs(&run.id, "report", None, 0)
        .unwrap()
        .into_iter()
        .map(|entry| entry.line)
        .collect();
    assert_eq!(report, ["\"count\":1"]);
}

#[test]
fn an_invalid_manifest_stops_serve_with_its_file_and_line() {
    let folder =
        TempFolder(std::env::temp_dir().join(format!("vetflow-serve-{}", ulid::Ulid::generate())));
    std::fs::create_dir_all(&folder.0).unwrap();
    std::fs::write(
        folder.0.join("bad.toml"),
        "[[task]]\nname = \"a\"\ncmd = []\n",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_vetflow"))
        .arg("--store")
        .arg(folder.0.join("runs.db"))
        .arg("serve")
        .arg(&folder.0)
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("bad.toml:1: task `a` has an empty cmd"),
        "{stderr}"
    );
}

/// Runs a manifest of one task that tries to write in its folder.
#[cfg(target_os = "linux")]
#[test]
fn a_command_changes_only_what_its_manifest_allows() {
    let folder =
        TempFolder(std::env::temp_dir().join(format!("vetflow-serve-{}", ulid::Ulid::generate())));
    std::fs::create_dir_all(folder.0.join("out")).unwrap();
    std::fs::write(
        folder.0.join("limited.toml"),
        r#"
[[schedule]]
cron = "* * * * * *"

[[task]]
name = "write"
cmd = ["/bin/sh", "-c", "cat limited.toml; echo x > out/yes; echo x > no; echo tried"]
allow = { write = ["out"] }
"#,
    )
    .unwrap();
    let store = folder.0.join("runs.db");
    let run = first_run(&folder.0, &store);
    let lines: Vec<String> = Store::open(&store)
        .unwrap()
        .logs(&run.id, "write", None, 0)
        .unwrap()
        .into_iter()
        .map(|entry| entry.line)
        .collect();
    assert!(lines.contains(&"tried".into()), "{lines:?}");
    assert!(!lines.iter().any(|l| l.contains("[[task]]")), "{lines:?}");
    assert!(folder.0.join("out/yes").exists());
    assert!(!folder.0.join("no").exists());
}
