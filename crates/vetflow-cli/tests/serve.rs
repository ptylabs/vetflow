#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use vetflow_core::{Control, Event, RunFilter, RunState, RunSummary, Store};

struct TempFolder(PathBuf);

impl Drop for TempFolder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A `vetflow serve` that never outlives its test.
struct Serve(Child);

impl Drop for Serve {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn serve(manifests: &Path, store: &Path) -> Serve {
    let child = Command::new(env!("CARGO_BIN_EXE_vetflow"))
        .arg("--store")
        .arg(store)
        .arg("serve")
        .arg(manifests)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    Serve(child)
}

fn stop(mut serve: Serve) {
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(serve.0.id() as i32).unwrap(),
        rustix::process::Signal::TERM,
    )
    .unwrap();
    assert!(
        serve.0.wait().unwrap().success(),
        "SIGTERM stops it cleanly"
    );
}

/// Serves the folder until a run succeeds, and gives that run.
fn first_run(manifests: &Path, store: &Path) -> RunSummary {
    let serve = serve(manifests, store);
    let deadline = Instant::now() + Duration::from_secs(20);
    let run = loop {
        assert!(Instant::now() < deadline, "no run succeeded in time");
        std::thread::sleep(Duration::from_millis(200));
        let Ok(store) = Store::open(store) else {
            continue;
        };
        let filter = RunFilter::default().state(RunState::Succeeded);
        // The first run, since under coverage each one leaves profiles in the
        // folder and the next would count them. They come newest first.
        if let Some(run) = store.runs(u32::MAX, filter).unwrap().pop() {
            break run;
        }
    };
    stop(serve);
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

/// The JSON that a hook leaves in `file`, once it is whole.
fn told(file: &Path) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let written = std::fs::read_to_string(file).unwrap_or_default();
        if let Ok(news) = serde_json::from_str(&written) {
            return news;
        }
        assert!(Instant::now() < deadline, "no {}", file.display());
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_manifest_waits_for_people_and_events_and_tells_of_it() {
    let folder =
        TempFolder(std::env::temp_dir().join(format!("vetflow-serve-{}", ulid::Ulid::generate())));
    std::fs::create_dir_all(&folder.0).unwrap();
    std::fs::write(
        folder.0.join("order.toml"),
        r#"
project = "shop"
on_waiting = ["/bin/sh", "-c", "cat > asked.json"]
on_success = ["/bin/sh", "-c", "cat > done.json"]

[[schedule]]
cron = "* * * * * *"
max_runs = 1
params = { order = 7 }

[[task]]
name = "quote"
cmd = ["/bin/echo", "80.5"]
output = "json"
approve = "ana"

[[task]]
name = "paid"
wait_for = { event = "payment", key = "order", within = "1d" }
after = ["quote"]
"#,
    )
    .unwrap();
    let path = folder.0.join("runs.db");
    let serve = serve(&folder.0, &path);
    let asked = told(&folder.0.join("asked.json"));
    let run = asked["run"].as_str().unwrap();
    let expected = json!({
        "project": "shop", "flow": "order", "run": run, "state": "waiting",
        "failed": [], "asked": { "quote": "ana" },
    });
    assert_eq!(asked, expected);

    let mut store = Store::open(&path).unwrap();
    store
        .request(run, Control::Approve, Some("quote"), "ana", None)
        .unwrap();
    let paid = Event::new("payment")
        .key("7")
        .data(json!({ "total": 80.5 }));
    store.send_event("shop", &paid, "bank").unwrap();
    let done = told(&folder.0.join("done.json"));
    stop(serve);
    assert_eq!(
        (&done["run"], &done["state"]),
        (&json!(run), &json!("succeeded"))
    );
    assert_eq!(done["asked"], json!({}));
}

#[test]
fn a_manifest_tells_that_its_flow_is_late() {
    let folder =
        TempFolder(std::env::temp_dir().join(format!("vetflow-serve-{}", ulid::Ulid::generate())));
    std::fs::create_dir_all(&folder.0).unwrap();
    let manifest = r#"
project = "shop"
succeeds_every = "1s"
on_late = ["/bin/sh", "-c", "cat > late.json"]

[[task]]
name = "export"
cmd = ["/bin/true"]
"#;
    std::fs::write(folder.0.join("order.toml"), manifest).unwrap();
    let serve = serve(&folder.0, &folder.0.join("runs.db"));
    let late = told(&folder.0.join("late.json"));
    stop(serve);
    let message = "order has not succeeded for more than 1s";
    assert_eq!(
        late,
        json!({ "project": "shop", "flow": "order", "run": null, "late": true, "message": message })
    );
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
