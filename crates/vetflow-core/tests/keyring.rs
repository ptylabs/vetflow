//! Secrets read from a real OS keyring. The test starts a D-Bus session and a
//! keyring of its own in a temporary folder and runs itself again inside, so
//! the keyring of the machine is never touched.
#![cfg(all(target_os = "linux", feature = "keyring"))]

use std::process::Command;

use serde_json::json;
use vetflow_core::{Engine, Flow, RunState, SecretRef, Store, Task, TaskState};

const INSIDE: &str = "VETFLOW_TEST_INSIDE_KEYRING";
const VALUE: &str = "kr-7f3a9c";

fn installed(program: &str) -> bool {
    Command::new(program).arg("--version").output().is_ok()
}

#[test]
fn a_task_reads_its_secret_from_the_keyring() {
    if std::env::var_os(INSIDE).is_some() {
        return;
    }
    if !(installed("dbus-run-session") && installed("gnome-keyring-daemon")) {
        assert!(
            std::env::var_os("CI").is_none(),
            "CI has to install gnome-keyring and dbus"
        );
        eprintln!("skipped, it needs gnome-keyring and dbus-run-session");
        return;
    }
    let home = tempfile::tempdir().unwrap();
    let out = Command::new("dbus-run-session")
        .args(["--", "sh", "-c"])
        .arg("printf test | gnome-keyring-daemon --unlock --components=secrets >/dev/null && exec \"$0\" --exact inside --nocapture")
        .arg(std::env::current_exe().unwrap())
        .env(INSIDE, home.path())
        .env("HOME", home.path())
        .env("XDG_DATA_HOME", home.path())
        .env("XDG_RUNTIME_DIR", home.path())
        .env_remove("GNOME_KEYRING_CONTROL")
        .env_remove("DISPLAY")
        .env_remove("WAYLAND_DISPLAY")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The part that runs in the session of the test above, and does nothing
/// outside it.
#[tokio::test]
async fn inside() {
    let Some(home) = std::env::var_os(INSIDE) else {
        return;
    };
    tokio::task::spawn_blocking(|| {
        let entry = keyring::Entry::new("weather", "api_key").unwrap();
        entry.set_password(VALUE).unwrap();
    })
    .await
    .unwrap();

    let path = std::path::Path::new(&home).join("runs.db");
    let read = |name: &str, account: &str| {
        Task::new(name, |ctx| async move {
            let key = ctx.secret("key")?.expose();
            Ok(json!({ "right": key == VALUE, "echo": key }))
        })
        .secret("key", SecretRef::keyring("weather", account))
    };
    let flow = Flow::new("f")
        .task(read("found", "api_key"))
        .task(read("missing", "other"));
    let report = Engine::new(&path).run(&flow, json!({})).await.unwrap();

    assert_eq!(report.state, RunState::Failed);
    assert_eq!(
        report.outputs["found"],
        json!({ "right": true, "echo": "[redacted]" })
    );
    assert_eq!(report.tasks["missing"], TaskState::Failed);
    let history = Store::open(&path).unwrap().history(&report.run_id).unwrap();
    let why = history
        .iter()
        .rev()
        .find(|e| e.task.as_deref() == Some("missing"))
        .and_then(|e| e.reason.clone())
        .unwrap();
    assert_eq!(
        why,
        r#"secret `key`: cannot read keyring:"weather"/"other": the OS keyring has no such entry"#
    );
}
