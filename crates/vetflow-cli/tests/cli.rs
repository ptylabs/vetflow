use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use vetflow_core::{
    Budget, CancellationToken, Daemon, Engine, Flow, Map, OnReject, RunFilter, RunState, Schedule,
    Spawned, StepCtx, Store, Task, TaskError, TaskState, Usage, Verdict, WaitFor,
};

struct TempStore(PathBuf);

impl Drop for TempStore {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm", ".key"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}

/// How long one `vetflow` command may take before the test fails, so that a
/// command that never returns, such as a `watch` that misses the end of a
/// run, fails the test instead of hanging it.
const COMMAND_LIMIT: Duration = Duration::from_secs(60);

fn vetflow(store: &Path, args: &[&str]) -> (bool, String, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_vetflow"));
    command
        .arg("--store")
        .arg(store)
        .args(args)
        .env("USER", "tester");
    finish_within(command, COMMAND_LIMIT)
}

/// Runs `command` and returns whether it succeeded with its stdout and
/// stderr, or kills it and panics once `limit` has passed.
fn finish_within(mut command: Command, limit: Duration) -> (bool, String, String) {
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run vetflow");
    // Read both pipes while it runs, or a full pipe would block it.
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let out = std::thread::spawn(move || {
        let mut text = String::new();
        stdout.read_to_string(&mut text).expect("utf-8 output");
        text
    });
    let err = std::thread::spawn(move || {
        let mut text = String::new();
        stderr.read_to_string(&mut text).expect("utf-8 output");
        text
    });
    let deadline = Instant::now() + limit;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("{command:?} did not finish within {limit:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    (status.success(), out.join().unwrap(), err.join().unwrap())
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
    let total = task["task"]["duration_ms"].as_i64().unwrap();
    let last = task["task"]["attempt_ms"].as_i64().unwrap();
    assert!(
        total >= 200 && last < total,
        "the total includes the 200 ms wait before the retry, the last attempt does not: {total} {last}"
    );

    let (ok, table, _) = vetflow(&store.0, &["show", prefix]);
    assert!(
        ok && table.contains("TASK") && table.contains("skipped"),
        "{table}"
    );
    assert!(table.contains("broken failed: always"), "{table}");
    let skipped = "after skipped: needs `broken`, which is failed";
    assert!(table.contains(skipped), "{table}");
    assert_eq!(show["tasks"][1]["reason"], "always");

    let (ok, _, stderr) = vetflow(&store.0, &["resume", prefix]);
    assert!(!ok && stderr.contains("vetflow retry"), "{stderr}");
}

#[tokio::test]
async fn watch_follows_a_run_until_it_ends() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-watch-{}.db", ulid::Ulid::generate())),
    );
    let flow = Flow::new("watched")
        .task(Task::new("slow", |_| async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(json!(1))
        }))
        .task(
            Task::new("broken", |_| async {
                Err::<Value, _>(TaskError::msg("always"))
            })
            .after(["slow"]),
        );
    let engine = Engine::new(&store.0);
    let running = tokio::spawn(async move { engine.run(&flow, json!({})).await });
    let run_id = wait_for(&store.0, "the run to start", |_, _| true).await;

    // Not a terminal here, so it prints one line per change of state.
    let path = store.0.clone();
    let (ok, stdout, stderr) =
        tokio::task::spawn_blocking(move || vetflow(&path, &["watch", &run_id[..10]]))
            .await
            .unwrap();
    running.await.unwrap().unwrap();
    assert!(!ok, "a failed run is an error");
    assert!(stderr.contains("failed"), "{stderr}");
    assert!(stdout.contains("slow  done  attempt 1"), "{stdout}");
    assert!(
        stdout.contains("broken  failed  attempt 1  always"),
        "{stdout}"
    );
    assert!(stdout.trim_end().ends_with("run  failed"), "{stdout}");

    // Without a run it follows the newest, and `--json` gives one entry per line.
    let (_, stdout, _) = vetflow(&store.0, &["watch", "--json"]);
    let entries: Vec<Value> = stdout
        .lines()
        .map(|line| serde_json::from_str(line).expect("one JSON entry per line"))
        .collect();
    let last = entries.last().unwrap();
    assert_eq!(
        (&last["task"], &last["state"]),
        (&Value::Null, &json!("failed"))
    );
}

#[test]
fn reports_a_missing_store_without_creating_it() {
    let path = std::env::temp_dir().join(format!("vetflow-cli-missing-{}.db", std::process::id()));
    let (ok, _, stderr) = vetflow(&path, &["runs"]);
    assert!(!ok);
    assert!(stderr.contains("store not found"), "{stderr}");
    assert!(!path.exists());

    let folder = std::env::temp_dir();
    let (ok, _, stderr) = vetflow(&folder, &["runs"]);
    assert!(!ok && stderr.contains("is a folder"), "{stderr}");
}

/// Polls the store until `check` holds. It fails after a time that is long enough for the
/// slow disks of a continuous integration service.
async fn wait_for(path: &Path, what: &str, check: impl Fn(&Store, &str) -> bool) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(store) = Store::open(path)
            && let Some(run) = store.runs(1, RunFilter::default()).unwrap().pop()
            && check(&store, &run.id)
        {
            return run.id;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn task_state(store: &Store, run: &str, task: &str) -> Option<TaskState> {
    store
        .task_states(run)
        .unwrap()
        .into_iter()
        .find(|t| t.task == task)
        .map(|t| t.state)
}

#[tokio::test]
async fn controls_a_running_run() {
    let store =
        TempStore(std::env::temp_dir().join(format!("vetflow-cli-ctl-{}.db", std::process::id())));
    let flow = Flow::new("long")
        .task(Task::new("long", |_| async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(Value::Null)
        }))
        .task(Task::new("after", |_| async { Ok(Value::Null) }).after(["long"]))
        .task(Task::new("quick", |_| async { Ok(Value::Null) }));
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    let running = tokio::spawn(async move { engine.run(&flow, json!({})).await });

    let run = wait_for(&store.0, "long to start", |s, r| {
        task_state(s, r, "long") == Some(TaskState::Running)
    })
    .await;
    let (ok, stdout, stderr) = vetflow(&store.0, &["pause", &run]);
    assert!(ok && stdout.contains("requested pause"), "{stderr}");
    wait_for(&store.0, "the pause", |s, r| {
        s.run_state(r).unwrap() == Some(RunState::Paused)
    })
    .await;

    assert!(vetflow(&store.0, &["resume", &run]).0);
    wait_for(&store.0, "the resume", |s, r| {
        s.run_state(r).unwrap() == Some(RunState::Running)
    })
    .await;

    let (ok, _, stderr) = vetflow(
        &store.0,
        &["cancel", &format!("{run}/long"), "--downstream"],
    );
    assert!(ok, "{stderr}");
    let report = tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(report.state, RunState::Cancelled);
    assert_eq!(report.tasks["long"], TaskState::Cancelled);
    assert_eq!(report.tasks["after"], TaskState::Cancelled);
    assert_eq!(report.tasks["quick"], TaskState::Done);

    let history = Store::open(&store.0).unwrap().history(&run).unwrap();
    let cancel = history
        .iter()
        .find(|e| e.task.as_deref() == Some("long") && e.state == "cancelled")
        .unwrap();
    assert_eq!(cancel.actor, "user:tester");

    let (ok, _, stderr) = vetflow(&store.0, &["cancel", &run]);
    assert!(!ok && stderr.contains("already finished"), "{stderr}");
}

#[tokio::test]
async fn retries_a_failed_task_and_the_daemon_finishes_the_run() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-retry-{}.db", std::process::id())),
    );
    let flow = || {
        Flow::new("retry")
            .task(Task::new("flaky", |ctx| async move {
                if ctx.attempt == 1 {
                    return Err(TaskError::msg("first try fails"));
                }
                Ok(json!(ctx.attempt))
            }))
            .task(Task::new("after", |_| async { Ok(Value::Null) }).after(["flaky"]))
            .task(Task::new("ok", |_| async { Ok(Value::Null) }))
    };
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    let run = engine.run(&flow(), json!({})).await.unwrap();
    assert_eq!(run.state, RunState::Failed);
    let target = format!("{}/flaky", &run.run_id[..20]);

    let (ok, _, stderr) = vetflow(&store.0, &["retry", &format!("{}/ok", run.run_id)]);
    assert!(
        !ok && stderr.contains("only failed or cancelled"),
        "{stderr}"
    );

    let shutdown = CancellationToken::new();
    let daemon = tokio::spawn(
        Daemon::new(engine)
            .tick(Duration::from_millis(20))
            .flow(flow(), [])
            .run(shutdown.clone()),
    );
    let (ok, stdout, stderr) = vetflow(&store.0, &["retry", &target]);
    assert!(ok && stdout.contains("requested retry"), "{stderr}");
    wait_for(&store.0, "the daemon to finish the run", |s, r| {
        s.run_state(r).unwrap() == Some(RunState::Succeeded)
    })
    .await;
    shutdown.cancel();
    daemon.await.unwrap().unwrap();

    let s = Store::open(&store.0).unwrap();
    assert_eq!(task_state(&s, &run.run_id, "after"), Some(TaskState::Done));
    let history = s.history(&run.run_id).unwrap();
    let retried = history
        .iter()
        .find(|e| e.reason.as_deref() == Some("retried"))
        .expect("the retry is in the history");
    assert_eq!(retried.task.as_deref(), Some("flaky"));
    assert_eq!(retried.actor, "user:tester");
    let flaky = history
        .iter()
        .rfind(|e| e.task.as_deref() == Some("flaky"))
        .unwrap();
    assert_eq!((flaky.state.as_str(), flaky.attempt), ("done", 2));
}

#[tokio::test]
async fn show_tells_which_outputs_came_from_the_cache() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-cache-{}.db", std::process::id())),
    );
    let flow = Flow::new("etl")
        .task(Task::new("extract", |_| async { Ok(json!([4, 8, 15])) }).cache(true))
        .task(
            Task::new("clean", |ctx| async move { ctx.input::<Value>("extract") })
                .after(["extract"])
                .cache(true)
                .verify("not_empty", |_| async { Ok(Verdict::Pass) }),
        )
        .task(Task::new("load", |_| async { Ok(json!(3)) }).after(["clean"]));
    let engine = Engine::new(&store.0);
    let first = engine.run(&flow, json!({})).await.unwrap().run_id;
    let second = engine.run(&flow, json!({})).await.unwrap().run_id;

    let cached = |run: &str| -> Vec<(String, bool)> {
        let show = json_of(&store.0, &["show", run]);
        let tasks = show["tasks"].as_array().unwrap();
        tasks
            .iter()
            .map(|t| {
                (
                    t["task"].as_str().unwrap().to_owned(),
                    t["cached"].as_bool().unwrap(),
                )
            })
            .collect()
    };
    let expect = |hits: bool| {
        [("extract", hits), ("clean", hits), ("load", false)]
            .map(|(task, hit)| (task.to_owned(), hit))
    };
    assert_eq!(cached(&first), expect(false));
    assert_eq!(cached(&second), expect(true));

    let (_, table, _) = vetflow(&store.0, &["show", &first]);
    assert!(!table.contains("CACHE"), "{table}");
    let (_, table, _) = vetflow(&store.0, &["show", &second]);
    assert!(table.contains("CACHE"), "{table}");
    assert_eq!(table.matches("hit").count(), 2, "{table}");
}

#[tokio::test]
async fn show_and_task_tell_the_labels_even_without_the_key() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-labels-{}.db", std::process::id())),
    );
    let give = |name: &str| Task::new(name, |_| async { Ok(json!("Ana")) });
    let plain = Flow::new("crm").task(give("public"));
    let labelled = plain
        .clone()
        .task(give("customers").labels(["pii", "eu"]))
        .task(give("report").after(["customers"]));
    let engine = Engine::new(&store.0);
    let plain = engine.run(&plain, json!({})).await.unwrap().run_id;
    let run = engine.run(&labelled, json!({})).await.unwrap().run_id;

    let (_, table, _) = vetflow(&store.0, &["show", &plain]);
    assert!(!table.contains("LABELS"), "{table}");
    let (_, task, _) = vetflow(&store.0, &["task", &format!("{plain}/public")]);
    assert!(!task.contains("labelled"), "{task}");

    Store::open(&store.0).unwrap().shred(&run).unwrap();
    let (_, table, _) = vetflow(&store.0, &["show", &run]);
    assert!(table.contains("LABELS"), "{table}");
    assert_eq!(table.matches("eu, pii").count(), 2, "{table}");
    let (_, task, _) = vetflow(&store.0, &["task", &format!("{run}/report")]);
    assert!(task.contains("labelled eu, pii"), "{task}");
    let show = json_of(&store.0, &["show", &run]);
    assert_eq!(show["tasks"][0]["labels"], json!([]));
    assert_eq!(show["tasks"][1]["labels"], json!(["eu", "pii"]));
}

#[tokio::test]
async fn show_tells_what_was_rejected_and_what_the_verifiers_cost() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-usage-{}.db", std::process::id())),
    );
    let flow = Flow::new("summaries")
        .task(Task::new("source", |_| async { Ok(json!("text")) }))
        .task(
            Task::new(
                "summary",
                |ctx| async move { Ok(json!(ctx.feedback.len())) },
            )
            .after(["source"])
            .verify("judge", |check| async move {
                let ask = |_, step: StepCtx| async move {
                    step.record_usage(Usage::tokens(100, 20).with_cost(0.0015));
                    Ok(())
                };
                check.step("ask", &*check.output, ask).await?;
                Ok(if *check.output == json!(0) {
                    Verdict::Reject("the date is wrong".into())
                } else {
                    Verdict::Pass
                })
            })
            .on_reject(OnReject::Repair(2)),
        );
    let run = Engine::new(&store.0)
        .run(&flow, json!({}))
        .await
        .unwrap()
        .run_id;

    let (ok, stdout, stderr) = vetflow(&store.0, &["show", &run]);
    assert!(ok, "{stderr}");
    let row = |task: &str| {
        let line = stdout.lines().find(|l| l.starts_with(task)).unwrap();
        line.split_whitespace().rev().take(2).collect::<Vec<_>>()
    };
    // Both attempts count, the rejected one too.
    assert_eq!(row("summary "), ["0.0030", "240"], "{stdout}");
    assert_eq!(row("source "), ["-", "-"], "{stdout}");
    assert!(
        stdout.contains("the calls to models used 240 tokens and cost 0.0030"),
        "{stdout}"
    );
    assert!(
        stdout.contains("summary attempt 1 rejected by judge: the date is wrong"),
        "{stdout}"
    );

    let show = json_of(&store.0, &["show", &run]);
    assert_eq!(show["verdicts"].as_array().unwrap().len(), 2);
    assert_eq!(show["step_usage"]["summary"]["input_tokens"], 200);
    let task = json_of(&store.0, &["task", &format!("{run}/summary")]);
    assert_eq!(task["steps"][0]["step"], "judge/ask");
}

#[tokio::test]
async fn task_lists_the_steps_with_their_time_and_cost() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-steps-{}.db", std::process::id())),
    );
    let agent = Task::new("agent", |ctx| async move {
        let plan: String = ctx
            .step("plan", "a trip", |_, step| async move {
                step.record_usage(Usage::tokens(100, 20).with_cost(0.0015));
                Ok("by train".to_owned())
            })
            .await?;
        let attempt = ctx.attempt;
        ctx.step("book", &plan, |_, _| async move {
            match attempt {
                1 => Err(TaskError::msg("no seats")),
                _ => Ok(json!("booked")),
            }
        })
        .await
    });
    let run = Engine::new(&store.0)
        .run(&Flow::new("f").task(agent.retries(1)), json!({}))
        .await
        .unwrap()
        .run_id;
    let target = format!("{run}/agent");

    let (ok, stdout, stderr) = vetflow(&store.0, &["task", &target]);
    assert!(ok, "{stderr}");
    let steps = stdout.split("\nsteps\n").nth(1).unwrap();
    // Without the date and the time, and without how long each one took.
    let rows: Vec<String> = steps
        .lines()
        .skip(1)
        .take(3)
        .map(|line| {
            let mut words: Vec<&str> = line.split_whitespace().skip(2).collect();
            words.remove(2);
            words.join(" ")
        })
        .collect();
    assert_eq!(
        rows,
        [
            "1 plan 120 0.0015 stored",
            "1 book - - failed, no seats",
            "2 book - - stored"
        ],
        "{stdout}"
    );

    let task = json_of(&store.0, &["task", &target]);
    assert_eq!(task["steps"][0]["request"], "a trip");
    assert_eq!(task["steps"][0]["answer"], "by train");
    let show = json_of(&store.0, &["show", &run]);
    assert_eq!(show["step_usage"]["agent"]["input_tokens"], 100);
    let (_, stdout, _) = vetflow(&store.0, &["show", &run]);
    assert!(
        stdout.contains("the calls to models used 120 tokens and cost 0.0015"),
        "{stdout}"
    );
}

#[tokio::test]
async fn show_tells_what_is_left_of_each_budget() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-budget-{}.db", std::process::id())),
    );
    let agent = |name: &str| {
        Task::new(name, |ctx| async move {
            ctx.step("ask", (), |_, step| async move {
                step.record_usage(Usage::tokens(100, 20).with_cost(0.0015));
                Ok(json!("by train"))
            })
            .await
        })
    };
    let flow = Flow::new("f")
        .budget(Budget::new().cost(0.05).time(Duration::from_secs(90)))
        .task(agent("agent").budget(Budget::new().tokens(100).steps(20)))
        .task(Task::new("list", |_| async { Ok(json!(vec![0; 21])) }))
        .task(
            agent("each")
                .map(Map::over("list", "n"))
                .after(["list"])
                .budget(Budget::new().steps(5)),
        );
    let run = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
    let show = |args: &[&str]| {
        let (ok, stdout, stderr) = vetflow(&store.0, args);
        assert!(ok, "{stderr}");
        let table = stdout.split("BUDGET ").nth(1).unwrap().lines().skip(1);
        table
            .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<String>>()
    };
    let rows = show(&["show", &run.run_id]);
    assert_eq!(rows[0], "the whole run 0.0500 in cost 0.0330 0.0170");
    assert!(rows[1].starts_with("the whole run 1m30s "), "{rows:?}");
    assert_eq!(
        rows[2..],
        ["agent 100 tokens 120 0", "agent 20 steps 1 19"],
        "the instances that went well are not listed"
    );
    let all = show(&["show", &run.run_id, "--all"]);
    assert_eq!(all.len(), 4 + 21);
    assert!(all.contains(&"each[20] 5 steps 1 4".to_owned()), "{all:?}");

    let json = json_of(&store.0, &["show", &run.run_id]);
    assert_eq!(json["budgets"][0]["task"], Value::Null);
    assert_eq!(json["budgets"][0]["limits"]["time_ms"], 90_000);
    assert_eq!(json["budgets"][1]["used"]["tokens"], 120);
}

#[tokio::test]
async fn status_has_a_line_for_each_flow_and_says_what_is_wrong_first() {
    let folder = tempfile::tempdir().unwrap();
    let store = folder.path().join("store.db");
    let engine = Engine::new(&store);
    let flow = |name: &str| {
        let load = Task::new("load", |ctx| async move {
            match ctx.params["bad"] == json!(true) {
                true => Err(TaskError::msg("no data\nand much more")),
                false => Ok(json!(1)),
            }
        });
        Flow::new(name).in_project("p").task(load)
    };
    engine.run(&flow("a"), json!({})).await.unwrap();
    engine.run(&flow("b"), json!({})).await.unwrap();
    let failed = engine
        .run(&flow("b"), json!({ "bad": true }))
        .await
        .unwrap();
    let asks = Task::new("draft", |_| async { Ok(json!(1)) }).approve("ana");
    let asks = Flow::new("c").in_project("p").task(asks);
    let waits = engine.run(&asks, json!({})).await.unwrap();
    engine.run(&asks, json!({})).await.unwrap();

    let (ok, out, err) = vetflow(&store, &["status", "--since", "1h"]);
    assert!(ok, "{err}");
    let lines: Vec<&str> = out.lines().collect();
    assert!(lines[0].starts_with("since 20"), "{out}");
    let counts = "  5 runs, 2 succeeded, 1 failed, 2 not finished";
    assert!(lines[0].ends_with(counts), "{out}");
    let header: Vec<&str> = lines[2]
        .split("  ")
        .filter(|cell| !cell.is_empty())
        .collect();
    let names = ["FLOW", "LAST RUN", "STARTED", "RUNS", "NEXT", "ATTENTION"];
    assert_eq!(
        header.iter().map(|cell| cell.trim()).collect::<Vec<_>>(),
        names
    );
    assert!(lines[3].starts_with("p/b   failed"), "{out}");
    assert!(lines[3].contains("  1 ok, 1 failed  -     "), "{out}");
    let said = format!("  {} load failed: no data", &failed.run_id[..12]);
    assert!(lines[3].ends_with(&said), "{out}");
    let said = "draft waits for approval by ana, like another run";
    let said = format!("  {} {said}", &waits.run_id[..12]);
    assert!(
        lines[4].starts_with("p/c ") && lines[4].ends_with(&said),
        "{out}"
    );
    assert!(lines[5].starts_with("p/a   succeeded"), "{out}");
    assert!(lines[5].ends_with("1 ok            -"), "{out}");
    assert_eq!(lines.len(), 6, "{out}");

    let report = json_of(&store, &["status"]);
    assert_eq!(
        report["flows"][0]["attention"][0]["reason"],
        "load failed: no data"
    );
    assert_eq!(report["flows"][1]["attention"][1]["what"], "waiting");

    // Without the key it lacks only the reasons.
    std::fs::rename(
        folder.path().join("store.db.key"),
        folder.path().join("away"),
    )
    .unwrap();
    let (ok, out, err) = vetflow(&store, &["status"]);
    assert!(ok, "{err}");
    assert!(
        out.contains(&format!("{} failed\n", &failed.run_id[..12])),
        "{out}"
    );
    assert!(
        out.contains(&format!("{} waits, like another run", &waits.run_id[..12])),
        "{out}"
    );
}

#[tokio::test]
async fn stats_sum_up_the_runs_of_a_flow() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-stats-{}.db", ulid::Ulid::generate())),
    );
    let engine = Engine::new(&store.0);
    let flow = Flow::new("report")
        .in_project("p")
        .task(Task::new("fetch", |ctx| async move {
            match ctx.params["bad"] == json!(true) {
                true => Err(TaskError::msg("no data")),
                false => Ok(json!(1)),
            }
        }))
        .task(Task::new("write", |_| async { Ok(json!(2)) }).after(["fetch"]));
    for bad in [false, false, true] {
        engine.run(&flow, json!({ "bad": bad })).await.unwrap();
    }

    let (ok, out, err) = vetflow(&store.0, &["stats", "report", "--since", "1h"]);
    assert!(ok, "{err}");
    assert!(
        out.starts_with("p/report  3 runs, 2 succeeded, 1 failed\n"),
        "{out}"
    );
    let lines: Vec<Vec<&str>> = out
        .lines()
        .map(|l| l.split_whitespace().collect())
        .collect();
    let header = ["TASK", "OK", "FAILED", "SKIPPED", "P50", "P95", "CRITICAL"];
    assert_eq!(lines[3], header, "{out}");
    assert_eq!(lines[4][..4], ["fetch", "2", "1", "-"], "{out}");
    assert_eq!(lines[5][..4], ["write", "2", "-", "1"], "{out}");

    let stats = json_of(&store.0, &["stats", "report"]);
    assert_eq!(stats["tasks"][1]["skipped"], json!(1));
    let (ok, _, err) = vetflow(&store.0, &["stats", "other"]);
    assert!(!ok && err.contains("no runs of the flow other"), "{err}");
}

#[tokio::test]
async fn a_person_rejects_then_approves_a_waiting_task() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-approve-{}.db", std::process::id())),
    );
    let flow = Flow::new("review")
        .task(
            Task::new("draft", |ctx| async move { Ok(json!(ctx.feedback)) })
                .approve("editors")
                .on_reject(OnReject::Repair(1)),
        )
        .task(Task::new("other", |_| async { Ok(Value::Null) }));
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    let run = engine.run(&flow, json!({})).await.unwrap().run_id;
    let target = format!("{}/draft", &run[..20]);

    // Watching stops at the wait instead of following the run for days.
    let (ok, stdout, stderr) = vetflow(&store.0, &["watch", &run]);
    assert!(!ok && stderr.contains("waiting"), "{stderr}");
    assert!(stdout.contains("draft  waiting"), "{stdout}");

    let (ok, _, stderr) = vetflow(&store.0, &["approve", &format!("{run}/nope")]);
    assert!(!ok && stderr.contains("has no task `nope`"), "{stderr}");
    let (ok, _, stderr) = vetflow(&store.0, &["approve", &format!("{run}/other")]);
    assert!(!ok && stderr.contains("only waiting tasks"), "{stderr}");
    let (ok, _, stderr) = vetflow(&store.0, &["reject", &target]);
    assert!(
        !ok && stderr.contains("--reason"),
        "a rejection needs a reason: {stderr}"
    );

    let rejected = json_of(&store.0, &["reject", &target, "--reason", "too long"]);
    assert_eq!(rejected["requested"], "reject");
    assert_eq!(rejected["reason"], "too long");
    let second = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(second.state, RunState::Waiting);
    assert_eq!(second.outputs["draft"], json!(["user:tester: too long"]));

    let (ok, stdout, stderr) = vetflow(&store.0, &["approve", &target]);
    assert!(ok && stdout.contains("requested approve"), "{stderr}");
    let last = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(last.state, RunState::Succeeded);

    // The task shows who decided each attempt and why.
    let task = json_of(&store.0, &["task", &target]);
    let verdicts: Vec<(u64, &str, bool, Option<&str>)> = task["verdicts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            (
                v["attempt"].as_u64().unwrap(),
                v["verifier"].as_str().unwrap(),
                v["passed"].as_bool().unwrap(),
                v["feedback"].as_str(),
            )
        })
        .collect();
    assert_eq!(
        verdicts,
        [
            (1, "user:tester", false, Some("too long")),
            (2, "user:tester", true, None)
        ]
    );
    let (ok, stdout, _) = vetflow(&store.0, &["task", &target]);
    assert!(ok && stdout.contains("verdicts"), "{stdout}");
    assert!(stdout.contains("rejected  too long"), "{stdout}");

    let (ok, _, stderr) = vetflow(&store.0, &["approve", &target]);
    assert!(!ok && stderr.contains("already finished"), "{stderr}");
}

#[tokio::test]
async fn without_the_key_or_after_a_shred_the_metadata_still_shows() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-shred-{}.db", ulid::Ulid::generate())),
    );
    let flow = Flow::new("secret").task(Task::new("t", |ctx| {
        ctx.log("a log line");
        async move {
            ctx.step("ask", "the request", |_, _| async {
                Ok(json!("the answer"))
            })
            .await?;
            Ok(json!("the output"))
        }
    }));
    let engine = Engine::new(&store.0);
    let run = engine
        .run(&flow, json!({ "city": "Madrid" }))
        .await
        .unwrap()
        .run_id;
    let target = format!("{run}/t");

    let key = format!("{}.key", store.0.display());
    let saved = format!("{key}.saved");
    std::fs::rename(&key, &saved).unwrap();
    let (ok, stdout, stderr) = vetflow(&store.0, &["show", &run]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("t     done"), "{stdout}");
    assert!(
        stdout.contains("encrypted and cannot be read here"),
        "{stdout}"
    );
    let show = json_of(&store.0, &["show", &run]);
    assert_eq!(show["params"], Value::Null);
    assert_eq!(show["content"]["state"], "no_key");
    let (ok, stdout, _) = vetflow(&store.0, &["task", &target]);
    assert!(ok && !stdout.contains("the output"), "{stdout}");
    assert!(stdout.contains("  ask   "), "{stdout}");
    let task = json_of(&store.0, &["task", &target]);
    assert_eq!(task["steps"][0]["request"], Value::Null);
    assert_eq!(task["steps"][0]["answer"], Value::Null);
    let (ok, stdout, _) = vetflow(&store.0, &["verify", &run]);
    assert!(ok && stdout.contains("outputs not checked"), "{stdout}");
    let (ok, _, stderr) = vetflow(&store.0, &["logs", &target]);
    assert!(!ok && stderr.contains("vetflow key restore"), "{stderr}");
    std::fs::rename(&saved, &key).unwrap();

    let (ok, _, stderr) = vetflow(&store.0, &["shred", &run[..20]]);
    assert!(!ok && stderr.contains("full run id"), "{stderr}");
    let (ok, stdout, stderr) = vetflow(&store.0, &["shred", &run]);
    assert!(ok && stdout.contains("shredded run"), "{stderr}");
    let (ok, stdout, _) = vetflow(&store.0, &["shred", &run]);
    assert!(ok && stdout.contains("shredded already"), "{stdout}");

    let (ok, stdout, _) = vetflow(&store.0, &["show", &run]);
    assert!(ok && stdout.contains("was shredded"), "{stdout}");
    let task = json_of(&store.0, &["task", &target]);
    assert_eq!(task["output"], Value::Null);
    assert_eq!(task["steps"][0]["answer"], Value::Null);
    assert_eq!(task["content"]["state"], "shredded");
    let (ok, _, stderr) = vetflow(&store.0, &["logs", &target]);
    assert!(!ok && stderr.contains("shredded"), "{stderr}");
    let (ok, _, _) = vetflow(&store.0, &["verify", &run]);
    assert!(ok, "a shredded run still verifies");
}

#[cfg(target_os = "linux")]
/// `vetflow` run with no `--store`, with `env` and nothing else that could
/// point it to a store.
fn vetflow_default(env: &[(&str, &Path)], args: &[&str]) -> (bool, String, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_vetflow"));
    command
        .args(args)
        .env_remove("VETFLOW_STORE")
        .env_remove("XDG_DATA_HOME");
    for (name, value) in env {
        command.env(name, value);
    }
    finish_within(command, COMMAND_LIMIT)
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn without_a_store_it_reads_the_one_in_the_user_data_folder() {
    use std::os::unix::fs::PermissionsExt;

    let home = std::env::temp_dir().join(format!("vetflow-home-{}", ulid::Ulid::generate()));
    let env = [("HOME", home.as_path())];
    let format = vetflow_core::STORE_FORMAT;
    let expected = home.join(format!(".local/share/vetflow/store-v{format}.db"));

    let (ok, _, stderr) = vetflow_default(&env, &["runs"]);
    assert!(!ok);
    assert!(stderr.contains(&expected.display().to_string()), "{stderr}");
    let folder = std::fs::metadata(expected.parent().unwrap()).unwrap();
    assert_eq!(folder.permissions().mode() & 0o777, 0o700);

    let flow = Flow::new("demo")
        .in_project("home")
        .task(Task::new("one", |_| async { Ok(json!(1)) }));
    Engine::new(&expected).run(&flow, json!({})).await.unwrap();
    let (ok, stdout, stderr) = vetflow_default(&env, &["runs"]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("home"), "{stdout}");

    // A store of an earlier format is mentioned, not read.
    let older = expected.with_file_name("store-v0.db");
    std::fs::write(&older, b"").unwrap();
    let (ok, stdout, stderr) = vetflow_default(&env, &["runs"]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("home"), "{stdout}");
    assert!(stderr.contains(&older.display().to_string()), "{stderr}");

    let elsewhere = home.join("elsewhere.db");
    let (_, _, stderr) =
        vetflow_default(&[("HOME", &home), ("VETFLOW_STORE", &elsewhere)], &["runs"]);
    assert!(
        stderr.contains("elsewhere.db"),
        "VETFLOW_STORE wins: {stderr}"
    );

    std::fs::remove_dir_all(&home).ok();
}

#[cfg(unix)]
#[test]
fn registers_lists_and_unregisters_projects() {
    let root = std::env::temp_dir().join(format!("vetflow-register-{}", ulid::Ulid::generate()));
    let weather = root.join("weather");
    let sales = root.join("sales-repo");
    std::fs::create_dir_all(&weather).unwrap();
    std::fs::create_dir_all(&sales).unwrap();
    std::fs::write(
        weather.join("pyproject.toml"),
        "[project]\nname = \"weather\"\n",
    )
    .unwrap();
    std::fs::write(sales.join("Cargo.toml"), "[package]\nname = \"sales\"\n").unwrap();
    let store = TempStore(root.join("store.db"));
    let folder = |path: &Path| path.to_str().unwrap().to_string();

    // Registering creates the store, unlike every other command.
    let (ok, _, stderr) = vetflow(
        &store.0,
        &[
            "register",
            "--folder",
            &folder(&weather),
            "--",
            "sh",
            "-c",
            "sleep 1",
        ],
    );
    assert!(ok, "{stderr}");
    let (ok, _, stderr) = vetflow(
        &store.0,
        &[
            "register",
            "--folder",
            &folder(&sales),
            "--",
            "sh",
            "serve.sh",
        ],
    );
    assert!(ok, "{stderr}");

    let listed = json_of(&store.0, &["ps"]);
    let names: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        ["sales", "weather"],
        "named from Cargo.toml and pyproject.toml"
    );
    let command = listed[1]["command"].as_array().unwrap();
    assert!(
        Path::new(command[0].as_str().unwrap()).is_absolute(),
        "the program is looked up in PATH when registering"
    );
    assert_eq!(command[1..], [json!("-c"), json!("sleep 1")]);

    let (ok, stdout, _) = vetflow(&store.0, &["ps"]);
    assert!(ok);
    assert!(stdout.starts_with("PROJECT"), "{stdout}");

    let (ok, _, stderr) = vetflow(
        &store.0,
        &["register", "--name", "other", "--", "no-such-program-here"],
    );
    assert!(!ok);
    assert!(stderr.contains("no-such-program-here"), "{stderr}");

    assert!(vetflow(&store.0, &["unregister", "weather"]).0);
    let (ok, _, stderr) = vetflow(&store.0, &["unregister", "weather"]);
    assert!(!ok);
    assert!(stderr.contains("not registered"), "{stderr}");
    assert_eq!(json_of(&store.0, &["ps"]).as_array().unwrap().len(), 1);

    std::fs::remove_dir_all(&root).ok();
}

/// Polls `vetflow ps --json` until `done` holds for it, failing after 20s.
#[cfg(target_os = "linux")]
fn wait_for_ps(store: &Path, what: &str, done: impl Fn(&[Value]) -> bool) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let listed = json_of(store, &["ps"]);
        let projects = listed.as_array().unwrap().clone();
        if done(&projects) {
            return projects;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}: {projects:?}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[cfg(target_os = "linux")]
fn project<'a>(projects: &'a [Value], name: &str) -> Option<&'a Value> {
    projects.iter().find(|p| p["name"] == name)
}

#[cfg(target_os = "linux")]
fn alive(pid: u64) -> bool {
    Path::new(&format!("/proc/{pid}")).exists()
}

#[cfg(target_os = "linux")]
#[test]
fn the_supervisor_starts_restarts_and_stops_projects() {
    let root = std::env::temp_dir().join(format!("vetflow-supervise-{}", ulid::Ulid::generate()));
    std::fs::create_dir_all(&root).unwrap();
    let store = TempStore(root.join("store.db"));
    let folder = root.to_str().unwrap();
    let register = |name: &str, script: &str| {
        let (ok, _, stderr) = vetflow(
            &store.0,
            &[
                "register", "--name", name, "--folder", folder, "--", "sh", "-c", script,
            ],
        );
        assert!(ok, "{stderr}");
    };
    register(
        "steady",
        "echo \"$VETFLOW_STORE\" >> steady.log; \
         trap 'echo stopped >> steady.log; exit 0' TERM; \
         while true; do sleep 0.1; done",
    );
    register("crashing", "exit 3");

    let (_, stdout, _) = vetflow(&store.0, &["ps"]);
    assert!(stdout.contains("not supervised"), "{stdout}");

    let mut supervisor = Command::new(env!("CARGO_BIN_EXE_vetflow"))
        .arg("--store")
        .arg(&store.0)
        .arg("supervise")
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let projects = wait_for_ps(&store.0, "both projects seen", |ps| {
        project(ps, "steady").is_some_and(|p| p["state"] == "running")
            && project(ps, "crashing").is_some_and(|p| p["state"] == "restarting")
    });
    let crashing = project(&projects, "crashing").unwrap();
    assert!(
        crashing["detail"]
            .as_str()
            .unwrap()
            .contains("exit status: 3"),
        "{crashing}"
    );
    let steady_pid = project(&projects, "steady").unwrap()["pid"]
        .as_u64()
        .unwrap();
    assert!(alive(steady_pid));
    let log = std::fs::read_to_string(root.join("steady.log")).unwrap();
    assert_eq!(
        log.trim(),
        store.0.to_str().unwrap(),
        "the project gets the supervisor's store"
    );

    // A second supervisor waits instead of starting the projects again.
    let mut second = Command::new(env!("CARGO_BIN_EXE_vetflow"))
        .arg("--store")
        .arg(&store.0)
        .arg("supervise")
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_secs(2));
    let log = std::fs::read_to_string(root.join("steady.log")).unwrap();
    assert_eq!(log.lines().count(), 1, "steady was started once");
    second.kill().unwrap();
    second.wait().unwrap();

    assert!(vetflow(&store.0, &["unregister", "steady"]).0);
    wait_for_ps(&store.0, "steady gone", |ps| {
        project(ps, "steady").is_none()
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while alive(steady_pid) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(!alive(steady_pid), "an unregistered project is stopped");
    let log = std::fs::read_to_string(root.join("steady.log")).unwrap();
    assert!(
        log.ends_with("stopped\n"),
        "it is asked to stop with SIGTERM before being killed"
    );

    supervisor.kill().unwrap();
    supervisor.wait().unwrap();
    std::fs::remove_dir_all(&root).ok();
}

#[cfg(target_os = "linux")]
#[test]
fn the_service_dry_run_shows_a_unit_for_this_store() {
    let config = std::env::temp_dir().join(format!("vetflow-config-{}", ulid::Ulid::generate()));
    let store = config.join("my store.db");
    let out = Command::new(env!("CARGO_BIN_EXE_vetflow"))
        .args(["service", "install", "--dry-run"])
        .env("XDG_CONFIG_HOME", &config)
        .env("VETFLOW_STORE", &store)
        .env_remove("VETFLOW_PYTHON")
        .output()
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.starts_with(&format!(
        "# {}\n",
        config.join("systemd/user/vetflow.service").display()
    )));
    assert!(stdout.contains(&format!(
        "ExecStart=\"{}\" \"supervise\"\n",
        env!("CARGO_BIN_EXE_vetflow")
    )));
    assert!(stdout.contains(&format!(
        "Environment=\"VETFLOW_STORE={}\"\n",
        store.display()
    )));
    assert!(stdout.ends_with("systemctl --user enable --now vetflow.service\n"));
    assert!(!config.exists(), "a dry run writes nothing");
}

#[tokio::test]
async fn export_says_what_is_missing_to_send_a_run() {
    let store =
        TempStore(std::env::temp_dir().join(format!("vetflow-cli-otel-{}.db", std::process::id())));
    let flow = Flow::new("etl").task(Task::new("a", |_| async { Ok(Value::Null) }));
    let engine = Engine::new(&store.0);
    let run = engine.run(&flow, json!({})).await.unwrap().run_id;
    let (ok, _, stderr) = vetflow(&store.0, &["export", &run]);
    assert!(
        !ok && stderr.contains("set OTEL_EXPORTER_OTLP_ENDPOINT"),
        "{stderr}"
    );
}

#[test]
fn completions_need_no_store() {
    let missing = std::env::temp_dir().join(format!("vetflow-none-{}.db", std::process::id()));
    for shell in ["bash", "zsh", "fish", "powershell", "elvish"] {
        let (ok, stdout, stderr) = vetflow(&missing, &["completions", shell]);
        assert!(ok, "{shell}: {stderr}");
        assert!(stdout.contains("retry"), "{shell} lists the subcommands");
    }
    assert!(!missing.exists(), "printing completions created a store");
}

#[tokio::test]
async fn runs_filter_by_state_and_age() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-filters-{}.db", std::process::id())),
    );
    let engine = Engine::new(&store.0);
    let good = Flow::new("good").task(Task::new("t", |_| async { Ok(json!(1)) }));
    let bad = Flow::new("bad").task(Task::new("t", |_| async {
        Err::<Value, _>(TaskError::msg("no"))
    }));
    engine.run(&good, json!({})).await.unwrap();
    let failed = engine.run(&bad, json!({})).await.unwrap().run_id;

    let ids = |args: &[&str]| -> Vec<String> {
        let runs = json_of(&store.0, &[&["runs"], args].concat());
        runs.as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_str().unwrap().into())
            .collect()
    };
    assert_eq!(ids(&[]).len(), 2);
    assert_eq!(ids(&["--state", "failed"]), std::slice::from_ref(&failed));
    assert_eq!(ids(&["--since", "1h"]).len(), 2);
    assert_eq!(ids(&["--state", "failed", "--since", "2d"]), [failed]);
    assert!(ids(&["--state", "failed", "--flow", "good"]).is_empty());

    let (ok, _, stderr) = vetflow(&store.0, &["runs", "--state", "broken"]);
    assert!(!ok && stderr.contains("unknown state `broken`"), "{stderr}");
    let (ok, _, stderr) = vetflow(&store.0, &["runs", "--since", "2days"]);
    assert!(!ok && stderr.contains("is not an age"), "{stderr}");
}

#[tokio::test]
async fn prune_deletes_old_runs_and_dry_run_only_counts() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-prune-{}.db", std::process::id())),
    );
    let engine = Engine::new(&store.0);
    let flow = Flow::new("f").task(Task::new("t", |_| async { Ok(json!(1)) }));
    engine.run(&flow, json!({})).await.unwrap();
    engine.run(&flow, json!({})).await.unwrap();
    let count = || json_of(&store.0, &["runs"]).as_array().unwrap().len();

    let would = json_of(&store.0, &["prune", "--older-than", "0s", "--dry-run"]);
    assert_eq!(
        would,
        json!({ "runs": 2, "outputs": 2, "events": 0, "dry_run": true })
    );
    assert_eq!(count(), 2);

    let (ok, stdout, stderr) = vetflow(&store.0, &["prune", "--older-than", "1d"]);
    assert!(ok, "{stderr}");
    assert_eq!(
        stdout.trim(),
        "deleted 0 runs, 0 stored outputs and 0 events"
    );
    assert_eq!(count(), 2);

    let (ok, stdout, stderr) = vetflow(&store.0, &["prune", "--older-than", "0s"]);
    assert!(ok, "{stderr}");
    assert_eq!(
        stdout.trim(),
        "deleted 2 runs, 2 stored outputs and 0 events"
    );
    assert_eq!(count(), 0);

    let (ok, _, stderr) = vetflow(&store.0, &["prune"]);
    assert!(!ok && stderr.contains("--older-than"), "{stderr}");
}

#[tokio::test]
async fn logs_show_each_attempt_and_follow_a_running_task() {
    let store =
        TempStore(std::env::temp_dir().join(format!("vetflow-logs-{}.db", ulid::Ulid::generate())));
    let flow = Flow::new("talky")
        .task(
            Task::new("talky", |ctx| async move {
                ctx.log(format!("try {}", ctx.attempt));
                if ctx.attempt == 1 {
                    return Err(TaskError::msg("first try fails"));
                }
                tokio::time::sleep(Duration::from_millis(600)).await;
                ctx.log("last line");
                Ok(json!(1))
            })
            .retries(1),
        )
        .task(
            Task::new("later", |_| async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                Ok(Value::Null)
            })
            .after(["talky"]),
        );
    let engine = Engine::new(&store.0);
    let running = tokio::spawn(async move { engine.run(&flow, json!({})).await });
    let run_id = wait_for(&store.0, "the second attempt", |store, run| {
        let store_logs = store.logs(run, "talky", Some(2), 0).unwrap();
        !store_logs.is_empty()
    })
    .await;

    // It follows the task until it ends, not until the run does.
    let path = store.0.clone();
    let target = format!("{}/talky", &run_id[..12]);
    let (ok, stdout, stderr) =
        tokio::task::spawn_blocking(move || vetflow(&path, &["logs", &target, "--follow"]))
            .await
            .unwrap();
    assert!(ok, "{stderr}");
    assert!(!running.is_finished(), "it waited for the whole run");
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 5, "{stdout}");
    assert_eq!(lines[0], "attempt 1");
    assert!(lines[1].ends_with("  try 1"), "{stdout}");
    assert_eq!(lines[2], "attempt 2");
    assert!(lines[3].ends_with("  try 2"), "{stdout}");
    assert!(lines[4].ends_with("  last line"), "{stdout}");
    running.await.unwrap().unwrap();

    let target = format!("{run_id}/talky");
    let (_, stdout, _) = vetflow(&store.0, &["logs", &target, "--attempt", "1", "--json"]);
    let entries: Vec<Value> = stdout
        .lines()
        .map(|line| serde_json::from_str(line).expect("one JSON entry per line"))
        .collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        (&entries[0]["attempt"], &entries[0]["line"]),
        (&json!(1), &json!("try 1"))
    );

    let (ok, _, stderr) = vetflow(&store.0, &["logs", &format!("{run_id}/nope")]);
    assert!(!ok && stderr.contains("no task `nope`"), "{stderr}");

    for attempt in ["3", "0"] {
        let (ok, _, stderr) = vetflow(&store.0, &["logs", &target, "--attempt", attempt]);
        assert!(!ok && stderr.contains("it ran 2 attempts"), "{stderr}");
    }
}

#[tokio::test]
async fn verify_passes_untouched_runs_and_names_an_edited_transition() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-verify-{}.db", std::process::id())),
    );
    let engine = Engine::new(&store.0);
    let flow = Flow::new("f").task(Task::new("t", |_| async { Ok(json!(1)) }));
    let first = engine.run(&flow, json!({})).await.unwrap().run_id;
    let second = engine.run(&flow, json!({})).await.unwrap().run_id;

    let (ok, stdout, stderr) = vetflow(&store.0, &["verify", &first[..20]]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains(&format!("{first}  intact")), "{stdout}");
    let all = json_of(&store.0, &["verify", "--all"]);
    assert_eq!(all.as_array().unwrap().len(), 2);
    assert!(all.as_array().unwrap().iter().all(|r| r["intact"] == true));

    let history = Store::open(&store.0).unwrap().history(&second).unwrap();
    let edited = history.iter().find(|h| h.state == "done").unwrap().seq;
    let conn = rusqlite::Connection::open(&store.0).unwrap();
    conn.execute(
        "UPDATE transitions SET state = 'failed' WHERE seq = ?1",
        [edited],
    )
    .unwrap();
    drop(conn);

    let (ok, stdout, stderr) = vetflow(&store.0, &["verify", "--all", "--json"]);
    assert!(!ok);
    assert!(stderr.contains("1 run has a history"), "{stderr}");
    let all: Value = serde_json::from_str(&stdout).unwrap();
    let broken: Vec<&Value> = all
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["intact"] == false)
        .collect();
    assert_eq!(broken.len(), 1);
    assert_eq!(broken[0]["run"], second.as_str());
    assert_eq!(
        broken[0]["break"],
        json!({ "at": "transition", "seq": edited })
    );

    let (ok, stdout, _) = vetflow(&store.0, &["verify", &second]);
    assert!(!ok);
    assert!(
        stdout.contains(&format!("transition {edited} does not match")),
        "{stdout}"
    );
    let (ok, stdout, _) = vetflow(&store.0, &["verify", &first]);
    assert!(ok, "{stdout}");

    let (ok, _, stderr) = vetflow(&store.0, &["verify"]);
    assert!(!ok && stderr.contains("<RUN>"), "{stderr}");
}

#[tokio::test]
async fn the_master_key_is_backed_up_restored_and_rotated_without_being_printed() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-key-{}.db", ulid::Ulid::generate())),
    );
    let key_file = PathBuf::from(format!("{}.key", store.0.display()));
    let backup = PathBuf::from(format!("{}.backup", store.0.display()));
    let rotated = PathBuf::from(format!("{}.rotated", store.0.display()));

    Store::open(&store.0).unwrap();
    let (ok, stdout, stderr) = vetflow(&store.0, &["key"]);
    assert!(ok && stdout.contains("no master key yet"), "{stderr}");

    let flow = Flow::new("f").task(Task::new("t", |_| async { Ok(json!(1)) }));
    Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
    let status = json_of(&store.0, &["key"]);
    assert_eq!(
        status["location"],
        format!("the file {}", key_file.display())
    );
    let original = std::fs::read_to_string(&key_file).unwrap();
    let hex = original.lines().nth(2).unwrap().to_owned();

    let (ok, stdout, stderr) = vetflow(&store.0, &["key", "backup", backup.to_str().unwrap()]);
    assert!(ok, "{stderr}");
    assert!(!stdout.contains(&hex) && !stderr.contains(&hex));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&backup).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    let (ok, _, stderr) = vetflow(&store.0, &["key", "backup", backup.to_str().unwrap()]);
    assert!(!ok && stderr.contains("already exists"), "{stderr}");

    std::fs::remove_file(&key_file).unwrap();
    let restored = json_of(&store.0, &["key", "restore", backup.to_str().unwrap()]);
    assert_eq!(restored["done"], "restore");
    assert_eq!(std::fs::read_to_string(&key_file).unwrap(), original);

    let (ok, stdout, stderr) = vetflow(&store.0, &["key", "rotate"]);
    assert!(ok && stdout.contains("vetflow key backup"), "{stderr}");
    assert!(!stdout.contains(&hex));
    assert_ne!(std::fs::read_to_string(&key_file).unwrap(), original);
    let (ok, _, stderr) = vetflow(&store.0, &["key", "restore", backup.to_str().unwrap()]);
    assert!(
        !ok && stderr.contains("does not open this store"),
        "{stderr}"
    );
    let (ok, _, stderr) = vetflow(&store.0, &["key", "backup", rotated.to_str().unwrap()]);
    assert!(ok, "{stderr}");

    for file in [backup, rotated] {
        std::fs::remove_file(file).unwrap();
    }
}

/// A run over `n` numbers where the instance for 1 fails, and how many
/// failures the task tolerates.
async fn mapped_run(store: &Path, n: u32, tolerate: u32) -> String {
    let numbers: Vec<u32> = (0..n).collect();
    let flow = Flow::new("mapped")
        .task(Task::new("numbers", move |_| {
            let numbers = numbers.clone();
            async move { Ok(json!(numbers)) }
        }))
        .task(
            Task::new("check", |ctx| async move {
                match ctx.input::<u32>("n")? {
                    1 => Err(TaskError::msg("one is refused")),
                    n => Ok(json!(n)),
                }
            })
            .map(Map::over("numbers", "n").tolerate(tolerate)),
        )
        .task(Task::new("after", |_| async { Ok(json!(1)) }).after(["check"]));
    Engine::new(store)
        .run(&flow, json!({}))
        .await
        .unwrap()
        .run_id
}

#[tokio::test]
async fn show_lists_instances_under_their_task_and_folds_many() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-mapped-{}.db", std::process::id())),
    );
    let few = mapped_run(&store.0, 3, 0).await;
    let (ok, table, _) = vetflow(&store.0, &["show", &few]);
    assert!(ok);
    let first_words: Vec<&str> = table
        .lines()
        .skip(3)
        .take(6)
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    assert_eq!(
        first_words,
        [
            "numbers", "check", "check[0]", "check[1]", "check[2]", "after"
        ]
    );
    assert!(
        table.contains("check has 3 instances, 2 succeeded"),
        "{table}"
    );
    assert!(table.contains("check[1] failed: one is refused"), "{table}");
    assert!(!table.contains("--all"), "{table}");

    assert!(table.contains("  failed  started"), "{table}");

    let tolerant = mapped_run(&store.0, 3, 1).await;
    let (_, table, _) = vetflow(&store.0, &["show", &tolerant]);
    assert!(table.contains("  succeeded (1 failed)  started"), "{table}");
    let shown = json_of(&store.0, &["show", &tolerant]);
    assert_eq!(shown["run"]["state"], "succeeded");
    assert_eq!(shown["run"]["tolerated_failures"], 1);
    let (_, table, _) = vetflow(&store.0, &["runs"]);
    assert!(table.contains("  succeeded (1 failed)  "), "{table}");
    let runs = json_of(&store.0, &["runs"]);
    assert_eq!(runs[0]["tolerated_failures"], 1);
    assert_eq!(runs[1]["tolerated_failures"], 0, "that run failed");

    let many = mapped_run(&store.0, 30, 0).await;
    let (_, folded, _) = vetflow(&store.0, &["show", &many]);
    assert!(folded.contains("check[1]"), "{folded}");
    assert!(!folded.contains("check[2]"), "{folded}");
    assert!(folded.contains("29 that succeeded"), "{folded}");
    let (_, whole, _) = vetflow(&store.0, &["show", &many, "--all"]);
    assert!(whole.contains("check[29]"), "{whole}");
    let (_, text, _) = vetflow(&store.0, &["show", &many, "--json"]);
    let shown: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(shown["tasks"].as_array().unwrap().len(), 33);
    assert_eq!(shown["tasks"][2]["instance_of"], "check");
}

/// Whoever has to approve a plan sees what it is going to do.
#[tokio::test]
async fn show_and_task_tell_what_a_waiting_task_spawned() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-spawned-{}.db", std::process::id())),
    );
    let flow = Flow::new("agent")
        .task(
            Task::new("plan", |ctx| async move {
                ctx.spawn("step", json!({"delete": "old logs"}))?;
                Ok(Value::Null)
            })
            .approve("ops"),
        )
        .task(Task::new("step", |_| async { Ok(json!(1)) }).spawned(Spawned::by(["plan"], "what")));
    let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
    let run = report.run_id;
    let (_, table, _) = vetflow(&store.0, &["show", &run]);
    assert!(table.contains("step[0]  pending"), "{table}");
    assert!(
        table.contains("step has 1 instance, 0 succeeded"),
        "{table}"
    );
    let instance = format!("{run}/step[0]");
    let (_, text, _) = vetflow(&store.0, &["task", &instance]);
    assert!(text.contains("spawned with"), "{text}");
    assert!(text.contains("old logs"), "{text}");
    assert!(!text.contains("\noutput"), "{text}");
    let (_, text, _) = vetflow(&store.0, &["task", &instance, "--json"]);
    let shown: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(shown["input"], json!({"delete": "old logs"}));
    assert_eq!(shown["output"], Value::Null);
}

#[tokio::test]
async fn a_tolerated_failure_cannot_be_retried_once_the_task_succeeded() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-tolerated-{}.db", std::process::id())),
    );
    let failed = mapped_run(&store.0, 3, 0).await;
    let (ok, _, err) = vetflow(&store.0, &["retry", &format!("{failed}/check[1]")]);
    assert!(ok, "{err}");

    let tolerated = mapped_run(&store.0, 3, 1).await;
    let (ok, _, err) = vetflow(&store.0, &["retry", &format!("{tolerated}/check[1]")]);
    assert!(!ok);
    assert!(err.contains("check tolerated that failure"), "{err}");
    let state = Store::open(&store.0)
        .unwrap()
        .run_state(&tolerated)
        .unwrap();
    assert_eq!(state, Some(RunState::Succeeded), "the run was reopened");
}

#[tokio::test]
async fn replay_creates_a_run_that_says_which_one_it_replays() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-replay-{}.db", std::process::id())),
    );
    let one = |name: &str| Task::new(name, |_| async { Ok(json!(1)) });
    let flow = Flow::new("f")
        .task(one("list"))
        .task(one("load").after(["list"]));
    let engine = Engine::new(&store.0);
    let first = engine.run(&flow, json!({})).await.unwrap().run_id;

    let made = json_of(&store.0, &["replay", &first, "--from", "load"]);
    let id = made["id"].as_str().unwrap();
    assert_eq!(made["replay"]["run"], json!(first));
    engine.resume(&flow, id).await.unwrap();
    let (ok, stdout, stderr) = vetflow(&store.0, &["show", id]);
    assert!(ok, "{stderr}");
    let note = format!("replays run {first} from `load`\n");
    assert!(stdout.contains(&note), "{stdout}");

    let (ok, stdout, _) = vetflow(&store.0, &["replay", &first, "--live"]);
    assert!(ok);
    assert!(stdout.contains(&format!("replays {first}")), "{stdout}");
    let (ok, _, stderr) = vetflow(&store.0, &["replay", &first, "--from", "nothing"]);
    assert!(!ok);
    assert!(
        stderr.contains("no task `nothing` to replay from"),
        "{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn run_starts_a_served_flow_and_waits_for_it() {
    let store =
        TempStore(std::env::temp_dir().join(format!("vetflow-cli-run-{}.db", std::process::id())));
    drop(Store::open(&store.0).unwrap());
    let flow = |project: &str, name: &str| {
        Flow::new(name)
            .in_project(project)
            .task(Task::new("load", |ctx| async move {
                match ctx.params["day"].as_str() {
                    Some("never") => Err(TaskError::msg("there is no such day")),
                    _ => Ok((*ctx.params).clone()),
                }
            }))
    };
    let run = |args: &[&str]| vetflow(&store.0, &[&["run"], args].concat());
    let (ok, _, stderr) = run(&["etl"]);
    assert!(!ok && stderr.contains("no running process"), "{stderr}");

    let shutdown = CancellationToken::new();
    let daemon = tokio::spawn(
        Daemon::new(Engine::new(&store.0).poll_interval(Duration::from_millis(10)))
            .tick(Duration::from_millis(20))
            .flow(flow("shop", "etl"), [])
            .flow(flow("shop", "report"), [])
            .flow(flow("lab", "report"), [])
            .run(shutdown.clone()),
    );
    let deadline = Instant::now() + COMMAND_LIMIT;
    let served = loop {
        let served = json_of(&store.0, &["flows"]);
        if served.as_array().unwrap().len() == 3 {
            break served;
        }
        assert!(Instant::now() < deadline, "the daemon serves nothing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(
        served[0],
        json!({ "project": "lab", "flow": "report", "next_run": null })
    );

    let given = ["--param", "day=2026-12-01", "--param", "note=a=b"];
    let more = ["--params", r#"{"day": "replaced", "top": 3}"#, "--wait"];
    let (ok, stdout, stderr) = run(&[&["etl"], &given[..], &more[..]].concat());
    assert!(ok && stdout.contains("load  done"), "{stdout}{stderr}");
    let s = Store::open(&store.0).unwrap();
    let newest = s.runs(1, RunFilter::default()).unwrap().remove(0);
    assert_eq!(
        s.params(&newest.id).unwrap(),
        json!({ "day": "2026-12-01", "note": "a=b", "top": 3 })
    );
    let started = s.history(&newest.id).unwrap().remove(0);
    assert_eq!(started.actor, "user:tester");

    let (ok, _, stderr) = run(&["etl", "--param", "day=never", "--wait"]);
    assert!(!ok && stderr.contains("failed"), "{stderr}");
    let (ok, _, stderr) = run(&["report"]);
    assert!(!ok && stderr.contains("--project: lab, shop"), "{stderr}");
    let asked = json_of(&store.0, &["run", "report", "--project", "lab"]);
    let id = asked["id"].as_str().unwrap();
    assert_eq!(s.run_info(id).unwrap().project, "lab");
    let (ok, _, stderr) = run(&["etl", "--params", "[1]"]);
    assert!(
        !ok && stderr.contains("has to be a JSON object"),
        "{stderr}"
    );
    let (ok, _, stderr) = run(&["etl", "--param", "day"]);
    assert!(!ok && stderr.contains("name=text"), "{stderr}");
    shutdown.cancel();
    daemon.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn backfill_asks_for_the_intervals_that_are_missing() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-backfill-{}.db", std::process::id())),
    );
    drop(Store::open(&store.0).unwrap());
    let flow = Flow::new("etl").task(Task::new("load", |ctx| async move {
        let start = ctx.params["interval_start"].as_str().unwrap();
        if start.starts_with("2026-11-02") && ctx.params.get("shop").is_none() {
            return Err(TaskError::msg("the source has no such day"));
        }
        Ok(Value::Null)
    }));
    let shutdown = CancellationToken::new();
    let daemon = tokio::spawn(
        Daemon::new(Engine::new(&store.0).poll_interval(Duration::from_millis(10)))
            .tick(Duration::from_millis(20))
            .flow(flow, [])
            .run(shutdown.clone()),
    );
    let deadline = Instant::now() + COMMAND_LIMIT;
    while json_of(&store.0, &["flows"]) == json!([]) {
        assert!(Instant::now() < deadline, "the daemon serves nothing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let backfill = |more: &[&str]| {
        let days = ["backfill", "etl", "--from", "2026-11-01", "--to"];
        vetflow(&store.0, &[&days[..], more].concat())
    };
    let (ok, stdout, stderr) = backfill(&["2026-11-03", "--parallel", "2"]);
    assert!(!ok && stderr.contains("1 interval did not"), "{stderr}");
    assert_eq!(stdout.lines().count(), 3, "{stdout}");
    assert!(
        stdout.contains("2026-11-02T00:00:00+00:00  failed"),
        "{stdout}"
    );

    let (_, stdout, _) = backfill(&["2026-11-03"]);
    assert!(stdout.contains("2 intervals were already done"), "{stdout}");
    assert_eq!(stdout.lines().count(), 2, "{stdout}");

    let shop = ["2026-11-02", "--every", "12h", "--param", "shop=north"];
    let (ok, stdout, stderr) = backfill(&[&shop[..], &["--json"]].concat());
    assert!(ok, "{stderr}");
    let rows: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 4);
    assert_eq!(rows[3]["interval_end"], "2026-11-03T00:00:00+00:00");
    assert_eq!(rows[3]["state"], "succeeded");

    let (ok, _, stderr) = backfill(&["2026-10-01"]);
    assert!(!ok && stderr.contains("before 2026-11-01"), "{stderr}");
    shutdown.cancel();
    daemon.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn schedules_shows_the_ones_that_ended_and_begins_them_again() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-schedules-{}.db", std::process::id())),
    );
    drop(Store::open(&store.0).unwrap());
    let flow = Flow::new("etl")
        .in_project("shop")
        .task(Task::new("load", |_| async { Ok(Value::Null) }));
    let once = Schedule::cron("* * * * * *", "UTC").unwrap().max_runs(1);
    let shutdown = CancellationToken::new();
    let daemon = tokio::spawn(
        Daemon::new(Engine::new(&store.0).poll_interval(Duration::from_millis(10)))
            .tick(Duration::from_millis(20))
            .flow(flow, [once])
            .run(shutdown.clone()),
    );
    let runs_and_end = async |runs: usize| {
        let deadline = Instant::now() + COMMAND_LIMIT;
        loop {
            let listed = json_of(&store.0, &["schedules"]);
            let all_runs = json_of(&store.0, &["runs"]);
            let ended = listed[0]["ended_why"] == "it has started 1 run";
            if ended && all_runs.as_array().unwrap().len() == runs {
                break;
            }
            assert!(Instant::now() < deadline, "{listed}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    runs_and_end(1).await;
    let (ok, stdout, _) = vetflow(&store.0, &["schedules"]);
    assert!(ok && stdout.contains("cron * * * * * * UTC"), "{stdout}");
    let (ok, _, stderr) = vetflow(&store.0, &["schedules", "--restart", "other"]);
    assert!(!ok && stderr.contains("has no schedules"), "{stderr}");
    let (ok, _, stderr) = vetflow(&store.0, &["schedules", "--restart", "etl"]);
    assert!(ok, "{stderr}");
    runs_and_end(2).await;
    shutdown.cancel();
    daemon.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn event_starts_the_flows_that_wait_for_it() {
    let store = TempStore(
        std::env::temp_dir().join(format!("vetflow-cli-event-{}.db", std::process::id())),
    );
    drop(Store::open(&store.0).unwrap());
    let event = |args: &[&str]| vetflow(&store.0, &[&["event", "order"], args].concat());
    let (ok, _, stderr) = event(&[]);
    assert!(!ok && stderr.contains("no running process"), "{stderr}");
    let waits = Flow::new("wait")
        .in_project("shop")
        .task(Task::wait_for("paid", WaitFor::event("order").key("id")));
    let engine = Engine::new(&store.0);
    let report = engine.run(&waits, json!({ "id": "7" })).await.unwrap();
    let (_, stdout, _) = vetflow(&store.0, &["show", &report.run_id]);
    assert!(
        stdout.contains("paid waits for the event `order`"),
        "{stdout}"
    );
    let target = format!("{}/paid", report.run_id);
    let (ok, _, stderr) = vetflow(&store.0, &["approve", &target]);
    assert!(!ok && stderr.contains("not for a person"), "{stderr}");
    assert!(event(&["--key", "7", "--project", "shop"]).0);
    let report = engine.resume(&waits, &report.run_id).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);

    let (ok, _, stderr) = event(&["--project", "shop", "--data", "{oops"]);
    assert!(!ok && stderr.contains("--data has to be JSON"), "{stderr}");

    let flow = |project: &str| {
        Flow::new("orders")
            .in_project(project)
            .task(Task::new("take", |ctx| async move {
                Ok(ctx.params["event"].clone())
            }))
    };
    let order = || [Schedule::on_event("order")];
    let shutdown = CancellationToken::new();
    let daemon = tokio::spawn(
        Daemon::new(Engine::new(&store.0).poll_interval(Duration::from_millis(10)))
            .tick(Duration::from_millis(20))
            .flow(flow("shop"), order())
            .flow(flow("lab"), order())
            .run(shutdown.clone()),
    );
    let deadline = Instant::now() + COMMAND_LIMIT;
    while json_of(&store.0, &["flows"]).as_array().unwrap().len() < 2 {
        assert!(Instant::now() < deadline, "the daemon serves nothing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (ok, _, stderr) = event(&[]);
    assert!(!ok && stderr.contains("--project: lab, shop"), "{stderr}");
    let (ok, stdout, stderr) = event(&["--project", "shop", "--data", r#"{"id": 7}"#]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout.trim(), "sent order to the flows of project shop");
    let s = Store::open(&store.0).unwrap();
    let run = loop {
        let filter = RunFilter::default().flow("orders");
        let runs = s.runs(5, filter).unwrap();
        if let [run] = &runs[..]
            && run.state == Some(RunState::Succeeded)
        {
            break run.clone();
        }
        assert!(Instant::now() < deadline, "{runs:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(run.project, "shop");
    let output = s.output(&run.id, "take").unwrap();
    assert_eq!(output, Some(json!({ "id": 7 })));
    shutdown.cancel();
    daemon.await.unwrap().unwrap();
}

/// Such as the main thread on Windows, which has 1 MB.
#[cfg(target_os = "linux")]
#[test]
fn starts_with_little_stack() {
    let out = Command::new("sh")
        .args(["-c", "ulimit -s 512 && exec \"$0\" --help"])
        .arg(env!("CARGO_BIN_EXE_vetflow"))
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
}
