//! `process` tasks that fail before or during the handshake, and programs that
//! speak the channel themselves. The exchange with any other program is tested
//! through `vetflow shim`.

use std::path::Path;
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::channel::{Message, connect_inherited};
use vetflow_core::{Engine, Flow, Process, RunState, Store, Task, TaskError, Usage};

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

#[cfg(unix)]
fn log(store: &TempStore, run_id: &str, task: &str) -> Vec<String> {
    Store::open(&store.0)
        .unwrap()
        .logs(run_id, task, None, 0)
        .unwrap()
        .into_iter()
        .map(|entry| entry.line)
        .collect()
}

#[tokio::test]
async fn a_program_that_never_answers_fails_the_handshake_once() {
    // A paused clock jumps over the 5 seconds. On Windows it would stand still, because
    // the output of a program is read there in a thread that blocks.
    if cfg!(unix) {
        tokio::time::pause();
    }
    let store = TempStore::new();
    let flow = Flow::new("f").task(own_program("silent", Path::new("unused")).retries(2));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let (reason, attempt) = failure(&store, &report.run_id, "agent");
    assert_eq!(reason, "handshake: no answer within 5s");
    assert_eq!(attempt, 1, "a failed handshake is not retried");
}

#[cfg(unix)]
#[tokio::test]
async fn a_program_starts_empty_in_its_own_folder_and_its_output_is_logged() {
    let store = TempStore::new();
    let script = "echo to stderr >&2; printf 'caf\\351\\n'; echo to stdout; echo \"HOME=$HOME\"; echo \"GIVEN=$GIVEN\"; pwd";
    let flow = Flow::new("f").task(Task::process(
        "plain",
        Process::new("/bin/sh")
            .args(["-c", script])
            .env("GIVEN", "yes"),
    ));
    let report = engine(&store).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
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
    for expected in [
        "to stderr",
        "caf\u{fffd}",
        "to stdout",
        "HOME=",
        "GIVEN=yes",
    ] {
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

const MODE: &str = "VETFLOW_TEST_PROGRAM";
const CALLS: &str = "VETFLOW_TEST_CALLS";

/// A task that runs this test binary again as [`program`].
fn own_program(mode: &str, calls: &Path) -> Task {
    let test = std::env::current_exe().unwrap();
    let process = Process::new(test.to_str().unwrap())
        .args(["--exact", "program", "--nocapture"])
        .env(MODE, mode)
        .env(CALLS, calls.to_str().unwrap());
    // Should one side wait for the other for ever, the test fails instead.
    Task::process("agent", process).timeout(Duration::from_secs(20))
}

/// Not a test of its own: the program of the tests below, which speaks the
/// channel. It does nothing unless one of them set `VETFLOW_TEST_PROGRAM`.
#[tokio::test]
async fn program() {
    let Ok(mode) = std::env::var(MODE) else {
        return;
    };
    if mode == "silent" {
        std::thread::sleep(Duration::from_secs(30));
    }
    let calls = std::env::var(CALLS).unwrap();
    let call = |name: &str| {
        let before = std::fs::read_to_string(&calls).unwrap_or_default();
        std::fs::write(&calls, format!("{before}{name}\n")).unwrap();
        format!("{name} #{}", before.lines().count() + 1)
    };
    let mut channel = connect_inherited("test").await.unwrap();
    let Some(Message::Start {
        attempt, secrets, ..
    }) = channel.recv().await.unwrap()
    else {
        panic!("expected start");
    };
    let step = |name: &str| Message::Step {
        name: name.into(),
        request: Value::Null,
    };
    match mode.as_str() {
        "steps" => {
            let plan: String = channel
                .step("plan", "a trip", |step| async move {
                    step.record_usage(Usage::tokens(7, 1));
                    Ok(call("plan") + " " + &secrets["key"])
                })
                .await
                .unwrap();
            if attempt == 1 {
                assert!(plan.ends_with("[redacted]"), "{plan}");
                std::process::exit(9);
            }
            let booked = channel
                .step("book", &plan, |_| async move {
                    match attempt {
                        2 => Err(TaskError::msg("no seats")),
                        _ => Ok(call("book")),
                    }
                })
                .await;
            let end = match booked {
                Ok(booked) => Message::Output {
                    value: json!([plan, booked]),
                },
                Err(err) => err.into(),
            };
            channel.send(&end).await.unwrap();
        }
        "nested" => {
            channel.send(&step("outer")).await.unwrap();
            channel.send(&step("inner")).await.unwrap();
        }
        "uncalled" => {
            let answer = json!(1);
            let called = Message::Called {
                answer,
                usage: None,
            };
            channel.send(&called).await.unwrap();
        }
        // The first attempt asks for some time and the second one gives up.
        "gives up" => {
            let err = match attempt {
                1 => TaskError::retry_after("too many requests", Duration::from_millis(300)),
                _ => TaskError::fatal("no such model"),
            };
            channel.send(&err.into()).await.unwrap();
        }
        "unnamed" => channel.send(&step("")).await.unwrap(),
        "engine" => channel.send(&Message::Call).await.unwrap(),
        other => panic!("unknown mode {other}"),
    }
    // The engine ends the exchange, so that the program is still there to
    // hear what it says.
    while let Ok(Some(_)) = channel.recv().await {}
}

#[tokio::test]
async fn a_program_takes_the_answers_of_the_attempts_before() {
    let store = TempStore::new();
    let folder = tempfile::tempdir().unwrap();
    let calls = folder.path().join("calls");
    let key = folder.path().join("key");
    std::fs::write(&key, "hunter2-hunter2").unwrap();
    let task = own_program("steps", &calls)
        .secret("key", vetflow_core::SecretRef::file(&key))
        .retries(2);
    let report = engine(&store)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert_eq!(
        report.outputs["agent"],
        json!(["plan #1 [redacted]", "book #2"])
    );
    assert_eq!(std::fs::read_to_string(&calls).unwrap(), "plan\nbook\n");

    let store = Store::open(&store.0).unwrap();
    let history = store.history(&report.run_id).unwrap();
    let first = history.iter().find_map(|h| h.reason.clone()).unwrap();
    assert!(first.ends_with(": 9"), "{first}");
    let steps = store.steps(&report.run_id, "agent").unwrap();
    let seen: Vec<_> = steps
        .iter()
        .map(|s| (s.attempt, s.step.as_str(), s.error.as_deref()))
        .collect();
    assert_eq!(
        seen,
        [
            (1, "plan", None),
            (2, "book", Some("no seats")),
            (3, "book", None)
        ]
    );
    assert_eq!(steps[0].request, Some(json!("a trip")));
    assert_eq!(steps[0].usage.unwrap().input_tokens, 7);
}

#[tokio::test]
async fn a_program_says_when_to_try_again_and_when_not_to() {
    let store = TempStore::new();
    let task = own_program("gives up", Path::new("unused"))
        .retries(5)
        .retry_delay(Duration::from_secs(3600));
    let started = std::time::Instant::now();
    let report = engine(&store)
        .run(&Flow::new("f").task(task), json!({}))
        .await
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(300));
    let (reason, attempt) = failure(&store, &report.run_id, "agent");
    assert_eq!((reason.as_str(), attempt), ("no such model", 2));
}

#[tokio::test]
async fn a_program_that_breaks_the_order_of_a_step_fails() {
    for (mode, why) in [
        ("nested", "began step `inner` inside another"),
        ("uncalled", "answered a call it did not begin"),
        ("unnamed", "a step needs a name"),
        ("engine", "sent Message(call), which only the engine sends"),
    ] {
        let store = TempStore::new();
        let flow = Flow::new("f").task(own_program(mode, Path::new("unused")));
        let report = engine(&store).run(&flow, json!({})).await.unwrap();
        let (reason, _) = failure(&store, &report.run_id, "agent");
        assert!(reason.contains(why), "{mode}: {reason}");
    }
}
