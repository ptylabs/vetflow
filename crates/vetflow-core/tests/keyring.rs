//! Secrets read from a real OS keyring. The test starts a D-Bus session and a
//! keyring of its own in a temporary folder and runs itself again inside, so
//! the keyring of the machine is never touched.
#![cfg(all(target_os = "linux", feature = "keyring"))]

use std::ffi::OsString;
use std::path::Path;
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use serde_json::json;
use vetflow_core::{
    Engine, Flow, KeyLocation, RunFilter, RunState, SecretRef, Store, Task, TaskState,
};

const INSIDE: &str = "VETFLOW_TEST_INSIDE_KEYRING";
/// How `inside` ends when the keyring crashed under it.
const KEYRING_CRASHED: i32 = 75;
const VALUE: &str = "kr-7f3a9c";

fn installed(program: &str) -> bool {
    Command::new(program).arg("--version").output().is_ok()
}

/// Runs the test `inside` of this file again in a session with its own
/// unlocked keyring. About once in a hundred times gnome-keyring crashes on the
/// first request it gets, which says nothing about vetflow, so that session is
/// thrown away for a new one.
fn in_session(inside: &str) {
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
    let mut out = session(inside);
    for _ in 0..2 {
        if out.status.code() == Some(KEYRING_CRASHED) {
            out = session(inside);
        }
    }
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn session(inside: &str) -> Output {
    let home = tempfile::tempdir().unwrap();
    Command::new("dbus-run-session")
        .args(["--", "sh", "-c"])
        .arg("printf test | gnome-keyring-daemon --unlock --components=secrets >/dev/null && exec \"$0\" --exact \"$1\" --nocapture")
        .arg(std::env::current_exe().unwrap())
        .arg(inside)
        .env(INSIDE, home.path())
        .env("HOME", home.path())
        .env("XDG_DATA_HOME", home.path())
        .env("XDG_RUNTIME_DIR", home.path())
        // Cargo turns the keyring off for every test, to spare the one of the
        // machine.
        .env_remove("VETFLOW_KEYRING")
        .env_remove("GNOME_KEYRING_CONTROL")
        .env_remove("DISPLAY")
        .env_remove("WAYLAND_DISPLAY")
        .output()
        .unwrap()
}

#[test]
fn a_task_reads_its_secret_from_the_keyring() {
    in_session("inside_reading_a_secret");
}

#[test]
fn a_keyring_that_waits_for_its_password_does_not_lock_the_store() {
    in_session("inside_a_keyring_that_waits");
}

// The parts that run in the session of the tests above, and do nothing outside
// it.

#[tokio::test]
async fn inside_reading_a_secret() {
    let Some(home) = std::env::var_os(INSIDE) else {
        return;
    };
    tokio::task::spawn_blocking(|| {
        let entry = keyring::Entry::new("weather", "api_key").unwrap();
        entry.set_password(VALUE).unwrap();
    })
    .await
    .unwrap();

    let path = Path::new(&home).join("runs.db");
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

/// The process ids of the keyring of the session in `home`.
fn keyring_processes(home: &Path) -> Vec<OsString> {
    let home = home.to_str().unwrap();
    let mut found = Vec::new();
    for process in std::fs::read_dir("/proc").unwrap().flatten() {
        let folder = process.path();
        let read = |file: &str| std::fs::read(folder.join(file)).unwrap_or_default();
        let ours = String::from_utf8_lossy(&read("environ")).contains(home);
        // The kernel keeps 15 characters of the name.
        if ours && read("comm").starts_with(b"gnome-keyring-d") {
            found.push(process.file_name());
        }
    }
    found
}

fn signal(processes: &[OsString], signal: &str) {
    let sent = Command::new("kill").arg(signal).args(processes).status();
    assert!(sent.unwrap().success());
}

/// How many keys vetflow keeps in the keyring of this session. A keyring that
/// has just started may refuse the question, so it is asked again.
fn keys_in_keyring() -> usize {
    let mut ask = Command::new("dbus-send");
    ask.args(["--session", "--print-reply"]).args([
        "--dest=org.freedesktop.secrets",
        "/org/freedesktop/secrets",
        "org.freedesktop.Secret.Service.SearchItems",
        "dict:string:string:service,vetflow",
    ]);
    let mut out = ask.output().unwrap();
    for _ in 0..20 {
        if out.status.success() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
        out = ask.output().unwrap();
    }
    assert!(out.status.success(), "{out:?}");
    String::from_utf8_lossy(&out.stdout)
        .matches("object path")
        .count()
}

/// A stopped keyring answers nobody, like one whose password prompt is open.
/// Two processes meet it with the first run of the same store.
#[test]
fn inside_a_keyring_that_waits() {
    let Some(home) = std::env::var_os(INSIDE) else {
        return;
    };
    let home = Path::new(&home);
    let path = home.join("runs.db");
    // An answer means that it is already on the bus. Stopped before that, it
    // would look like a machine with no keyring.
    assert_eq!(keys_in_keyring(), 0);
    let keyring = keyring_processes(home);
    assert!(!keyring.is_empty(), "the session has no keyring");
    signal(&keyring, "-STOP");
    let runs: Vec<_> = (0..2)
        .map(|_| {
            let path = path.clone();
            std::thread::spawn(move || {
                let flow = Flow::new("f").task(Task::new("a", |_| async { Ok(json!(1)) }));
                tokio::runtime::Runtime::new()
                    .unwrap()
                    .block_on(Engine::new(path).run(&flow, json!({})))
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs(1));
    let store = Store::open(&path).unwrap();
    assert!(store.runs(1, RunFilter::default()).unwrap().is_empty());
    let asked = Instant::now();
    let written = store.claim_supervisor("someone", Duration::from_secs(1));
    let took = asked.elapsed();
    signal(&keyring, "-CONT");
    assert!(written.unwrap(), "the store was locked");
    assert!(took < Duration::from_secs(1), "it took {took:?}");

    for run in runs {
        let report = run.join().unwrap().unwrap();
        assert_eq!(report.state, RunState::Succeeded);
    }
    let location = store.key_location().unwrap();
    if keyring_processes(home) != keyring {
        eprintln!("the keyring crashed");
        std::process::exit(KEYRING_CRASHED);
    }
    assert!(
        matches!(location, Some(KeyLocation::Keyring(_))),
        "{location:?}"
    );
    assert_eq!(keys_in_keyring(), 1, "the key that lost was left behind");
}
