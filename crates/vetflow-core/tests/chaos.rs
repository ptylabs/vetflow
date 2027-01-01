//! A run killed with SIGKILL at random moments, again and again, as a crash or
//! an out-of-memory kill would. The test binary starts itself as the child
//! process that runs the flow. Set `VETFLOW_CHAOS_SEED` to replay a failure.
#![cfg(unix)]

mod common;

use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use vetflow_core::{
    Daemon, Engine, Error, Flow, RunFilter, RunState, Store, Task, TaskError, is_server,
};

const CHILD_FOLDER: &str = "VETFLOW_CHAOS_FOLDER";
const COMMAND_FOLDER: &str = "VETFLOW_CHAOS_COMMAND";
const CHILD_RUN: &str = "VETFLOW_CHAOS_RUN";
/// Longer than the tests, so a run goes on only because its process is known to be dead.
const LEASE: Duration = Duration::from_secs(600);
const KILLS: usize = 10;
const BUSY_EXIT: i32 = 3;

fn now_ms() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    i64::try_from(since.as_millis()).unwrap()
}

/// Appends `<event> <run> <task> <attempt> <unix ms>` to the journal of task bodies,
/// in one write so a kill cannot leave half a line.
fn note(journal: &Path, event: &str, run_id: &str, task: &str, attempt: u32) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(journal)
        .unwrap();
    let line = format!("{event} {run_id} {task} {attempt} {}\n", now_ms());
    file.write_all(line.as_bytes()).unwrap();
}

/// A task that notes its start and end, works for `ms` in four steps, and fails
/// its first attempt when `fails_once` is set. It notes `call-1` when it makes
/// the call of the first step, and `kept-1` once it has the answer.
fn task(journal: &Path, name: &str, ms: u64, fails_once: bool, body: fn(&[i64]) -> Value) -> Task {
    let journal = journal.to_owned();
    let task = name.to_owned();
    Task::new(name, move |ctx| {
        let journal = journal.clone();
        let task = task.clone();
        async move {
            note(&journal, "start", &ctx.run_id, &task, ctx.attempt);
            for part in 1..=4 {
                let note = |event| note(&journal, event, &ctx.run_id, &task, ctx.attempt);
                let (call, kept) = (format!("call-{part}"), format!("kept-{part}"));
                ctx.step("work", part, |_, _| async {
                    note(&call);
                    tokio::time::sleep(Duration::from_millis(ms / 4)).await;
                    Ok(())
                })
                .await?;
                note(&kept);
            }
            if fails_once && ctx.attempt == 1 {
                return Err(TaskError::msg("first attempt fails"));
            }
            let rows: Vec<i64> = if task == "extract" {
                (1..=20).collect()
            } else if task == "load" {
                ["even", "odd", "squares"]
                    .iter()
                    .map(|dep| ctx.input::<i64>(dep))
                    .collect::<Result<_, _>>()?
            } else {
                ctx.input("extract")?
            };
            note(&journal, "end", &ctx.run_id, &task, ctx.attempt);
            Ok(body(&rows))
        }
    })
}

fn rows(rows: &[i64]) -> Value {
    json!(rows)
}

fn even(rows: &[i64]) -> Value {
    json!(rows.iter().filter(|r| *r % 2 == 0).sum::<i64>())
}

fn odd(rows: &[i64]) -> Value {
    json!(rows.iter().filter(|r| *r % 2 == 1).sum::<i64>())
}

fn squares(rows: &[i64]) -> Value {
    json!(rows.iter().map(|r| r * r).sum::<i64>())
}

fn total(parts: &[i64]) -> Value {
    json!(parts.iter().sum::<i64>())
}

fn flow(journal: &Path) -> Flow {
    Flow::new("chaos")
        .task(task(journal, "extract", 300, false, rows).cache(true))
        .task(task(journal, "even", 400, false, even).after(["extract"]))
        .task(
            task(journal, "odd", 500, true, odd)
                .after(["extract"])
                .retries(2),
        )
        .task(task(journal, "squares", 600, false, squares).after(["extract"]))
        .task(task(journal, "load", 400, false, total).after(["even", "odd", "squares"]))
}

/// Not a test of its own: the process the chaos tests start and kill. It
/// does nothing unless a test set `VETFLOW_CHAOS_FOLDER`, and it exits with
/// `BUSY_EXIT` when another process holds the run.
#[test]
fn chaos_child() {
    let Some(folder) = std::env::var_os(CHILD_FOLDER).map(PathBuf::from) else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let engine = Engine::new(store_of(&folder))
        .lease(LEASE)
        .poll_interval(Duration::from_millis(10));
    let flow = flow(&folder.join("journal"));
    let result = runtime.block_on(async {
        match std::env::var(CHILD_RUN) {
            Ok(run_id) => engine.resume(&flow, &run_id).await,
            Err(_) => engine.run(&flow, json!({})).await,
        }
    });
    match result {
        Ok(report) => assert_eq!(report.state, RunState::Succeeded),
        // The kill can land after the run was closed but before the process
        // exited, so the next resume finds it already done.
        Err(Error::RunFinished(_, RunState::Succeeded)) => {}
        Err(Error::RunBusy(_)) => std::process::exit(BUSY_EXIT),
        Err(err) => panic!("{err}"),
    }
}

/// A small xorshift generator, so a seed replays the same kill times.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

fn start_child(folder: &Path, run_id: Option<&str>) -> Child {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "chaos_child", "--nocapture", "--test-threads=1"])
        .env(CHILD_FOLDER, folder)
        .stdout(Stdio::null());
    match run_id {
        Some(run_id) => command.env(CHILD_RUN, run_id),
        None => command.env_remove(CHILD_RUN),
    };
    command.spawn().unwrap()
}

/// The store of the processes that share a folder.
fn store_of(folder: &Path) -> PathBuf {
    common::location(folder.file_name().unwrap().to_str().unwrap())
}

fn integrity(store: &Path) -> String {
    let conn = rusqlite::Connection::open(store).unwrap();
    conn.query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap()
}

/// Runs one flow to the end, killing its process at random moments until
/// `kills` reaches `KILLS` and resuming it after each kill. Returns its id.
fn kill_until_done(folder: &Path, finished: &[String], rng: &mut Rng, kills: &mut usize) -> String {
    let store = store_of(folder);
    let mut run_id: Option<String> = None;
    loop {
        let mut child = start_child(folder, run_id.as_deref());
        if *kills < KILLS {
            std::thread::sleep(Duration::from_millis(20 + rng.below(1500)));
            if child.try_wait().unwrap().is_none() {
                child.kill().unwrap();
                *kills += 1;
            }
        }
        let status = wait(&mut child);
        // Opening it would create it.
        let is_there = is_server(&store) || store.exists();
        if run_id.is_none() && is_there {
            let s = Store::open(&store).unwrap();
            run_id = s
                .runs(1, RunFilter::default())
                .unwrap()
                .into_iter()
                .map(|r| r.id)
                .find(|id| !finished.contains(id));
        }
        if status.success() {
            return run_id.expect("a finished run is in the store");
        }
        assert!(
            status.code().is_none(),
            "the child failed on its own with {status}"
        );
        if store.exists() {
            assert_eq!(integrity(&store), "ok");
        }
    }
}

fn wait(child: &mut Child) -> std::process::ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        assert!(Instant::now() < deadline, "the run did not finish");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Every task of the run is done exactly once, none started again after it
/// was done, no step called again after its answer was kept, the final output
/// is right and the hash chain holds.
fn check_run(store: &Store, run_id: &str, journal: &str) {
    assert_eq!(store.run_state(run_id).unwrap(), Some(RunState::Succeeded));
    assert_eq!(store.verify(run_id).unwrap(), None, "the hash chain broke");
    let history = store.history(run_id).unwrap();
    let mut done_at: HashMap<String, i64> = HashMap::new();
    for entry in history.iter().filter(|e| e.state == "done") {
        let task = entry.task.clone().unwrap();
        assert!(
            done_at.insert(task.clone(), entry.at).is_none(),
            "{task} done twice"
        );
    }
    assert_eq!(done_at.len(), 5);

    let mut kept: HashSet<(&str, &str)> = HashSet::new();
    for line in journal.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        let (event, run, task, at) = (fields[0], fields[1], fields[2], fields[4]);
        if run == run_id && event == "start" {
            assert!(
                at.parse::<i64>().unwrap() <= done_at[task],
                "{task} started again after it was done in {run_id}\n{journal}"
            );
        }
        if run != run_id {
            continue;
        }
        if let Some(part) = event.strip_prefix("kept-") {
            kept.insert((task, part));
        } else if let Some(part) = event.strip_prefix("call-") {
            assert!(
                !kept.contains(&(task, part)),
                "{task} called step {part} again in {run_id}\n{journal}"
            );
        }
    }

    let load = history
        .iter()
        .find(|e| e.task.as_deref() == Some("load") && e.state == "done")
        .unwrap();
    let expected: i64 = (1..=20).sum::<i64>() + (1..=20).map(|r: i64| r * r).sum::<i64>();
    assert_eq!(
        store
            .get_blob(run_id, load.output.as_ref().unwrap())
            .unwrap(),
        Value::from(expected)
    );
}

#[test]
fn runs_killed_again_and_again_finish_with_every_task_done_once() {
    let seed = std::env::var("VETFLOW_CHAOS_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
                | 1
        });
    eprintln!("VETFLOW_CHAOS_SEED={seed}");
    let mut rng = Rng(seed);

    let folder = new_folder();
    let mut finished: Vec<String> = Vec::new();
    let mut kills = 0;
    while kills < KILLS {
        let run_id = kill_until_done(&folder, &finished, &mut rng, &mut kills);
        finished.push(run_id);
    }

    let s = Store::open(store_of(&folder)).unwrap();
    let journal = std::fs::read_to_string(folder.join("journal")).unwrap();
    for run_id in &finished {
        check_run(&s, run_id, &journal);
    }
    eprintln!("{} runs finished after {kills} kills", finished.len());
    std::fs::remove_dir_all(&folder).unwrap();
}

fn new_folder() -> PathBuf {
    let folder = std::env::temp_dir().join(format!("chaos_{}", ulid::Ulid::generate()));
    std::fs::create_dir_all(&folder).unwrap();
    // Kept after a failure, so the store and journal can be looked at.
    eprintln!("chaos folder {}", folder.display());
    folder
}

#[test]
fn processes_running_flows_on_one_store_at_once_all_finish() {
    let folder = new_folder();
    let mut children: Vec<Child> = (0..6).map(|_| start_child(&folder, None)).collect();
    for child in &mut children {
        assert!(wait(child).success());
    }

    let store = Store::open(store_of(&folder)).unwrap();
    let journal = std::fs::read_to_string(folder.join("journal")).unwrap();
    let runs = store.runs(100, RunFilter::default()).unwrap();
    assert_eq!(runs.len(), 6);
    for run in &runs {
        check_run(&store, &run.id, &journal);
    }
    std::fs::remove_dir_all(&folder).unwrap();
}

/// Starts a run and kills its process halfway through the first tasks. Gives the run.
fn crash(folder: &Path) -> (Store, String) {
    let mut crashed = start_child(folder, None);
    while !folder.join("journal").exists() {
        assert!(crashed.try_wait().unwrap().is_none(), "it ended too soon");
        std::thread::sleep(Duration::from_millis(10));
    }
    // Halfway through its first tasks.
    std::thread::sleep(Duration::from_millis(500));
    crashed.kill().unwrap();
    crashed.wait().unwrap();

    let store = Store::open(store_of(folder)).unwrap();
    let run_id = store.runs(1, RunFilter::default()).unwrap().remove(0).id;
    (store, run_id)
}

#[test]
fn a_daemon_goes_on_at_once_with_the_run_of_a_dead_process() {
    let folder = new_folder();
    let (store, run_id) = crash(&folder);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let daemon = Daemon::new(Engine::new(store_of(&folder)).lease(LEASE))
        .tick(Duration::from_millis(20))
        .flow(flow(&folder.join("journal")), []);
    let is_done = async {
        while store.run_state(&run_id).unwrap() != Some(RunState::Succeeded) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    runtime.block_on(async {
        tokio::select! {
            ended = daemon.run(CancellationToken::new()) => panic!("the daemon ended: {ended:?}"),
            done = tokio::time::timeout(Duration::from_secs(30), is_done) => done.unwrap(),
        }
    });
    check_run(
        &store,
        &run_id,
        &std::fs::read_to_string(folder.join("journal")).unwrap(),
    );
    std::fs::remove_dir_all(&folder).unwrap();
}

#[test]
fn two_processes_resuming_one_crashed_run_never_both_drive_it() {
    let folder = new_folder();
    let (store, run_id) = crash(&folder);
    let mut first = start_child(&folder, Some(&run_id));
    let mut second = start_child(&folder, Some(&run_id));
    let codes = [wait(&mut first).code(), wait(&mut second).code()];
    assert!(
        codes == [Some(0), Some(BUSY_EXIT)] || codes == [Some(BUSY_EXIT), Some(0)],
        "one resume finishes and the other finds the run busy, got {codes:?}"
    );

    let journal = std::fs::read_to_string(folder.join("journal")).unwrap();
    check_run(&store, &run_id, &journal);
    std::fs::remove_dir_all(&folder).unwrap();
}

/// Not a test of its own either. It runs a command until it is killed.
#[test]
fn command_child() {
    let Some(folder) = std::env::var_os(COMMAND_FOLDER).map(PathBuf::from) else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let engine = Engine::new(store_of(&folder)).lease(LEASE);
    let _ = runtime.block_on(engine.run(&command_flow(&folder), json!({})));
}

fn command_flow(folder: &Path) -> Flow {
    let started = folder.join("started");
    let command = format!("echo x >> '{}'; sleep 2", started.display());
    Flow::new("commands").task(Task::shell("dump", command))
}

/// The process is dead and its command is not, so another one next to it would do the
/// same work at the same time.
#[test]
fn a_run_waits_for_the_command_that_outlived_its_process() {
    let folder = new_folder();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "command_child", "--test-threads=1"])
        .env(COMMAND_FOLDER, &folder)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    while !folder.join("started").exists() {
        assert!(child.try_wait().unwrap().is_none(), "it ended too soon");
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    child.wait().unwrap();

    let store = Store::open(store_of(&folder)).unwrap();
    let run_id = store.runs(1, RunFilter::default()).unwrap().remove(0).id;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (engine, flow) = (Engine::new(store_of(&folder)), command_flow(&folder));
    let resume = || runtime.block_on(engine.resume(&flow, &run_id));
    assert!(matches!(resume(), Err(Error::RunBusy(_))));
    let deadline = Instant::now() + Duration::from_secs(30);
    let report = loop {
        match resume() {
            Err(Error::RunBusy(_)) => assert!(Instant::now() < deadline, "it is never free"),
            other => break other.unwrap(),
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(report.state, RunState::Succeeded);
    let started = std::fs::read_to_string(folder.join("started")).unwrap();
    assert_eq!(started.lines().count(), 2);
    std::fs::remove_dir_all(&folder).unwrap();
}
