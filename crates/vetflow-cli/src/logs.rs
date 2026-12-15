//! `vetflow logs`: the lines a task wrote with its log, attempt by attempt.
//!
//! Each line is printed with its local time, and a line such as `attempt 2`
//! comes before the lines of every attempt. With `--json` each log line is a
//! JSON object on a line of its own, which also suits following. With
//! `--follow` it keeps reading the store every 250 ms and exits when the
//! attempt it shows has ended.

use std::thread::sleep;
use std::time::Duration;

use vetflow_core::{LogEntry, Store, TaskState};

use crate::{Result, output};

/// How often the store is read while following.
const POLL: Duration = Duration::from_millis(250);

pub fn logs(store: &Store, target: &str, attempt: Option<u32>, follow: bool, json: bool) -> Result {
    let (run, task) = target
        .split_once('/')
        .ok_or("expected <run>/<task>, for example 01JF3K8Q/summarize")?;
    let run_id = store.resolve_run(run)?;
    let mut printer = Printer {
        json,
        attempt: None,
    };
    let mut last_seq = 0;
    loop {
        // Whether the attempt has ended is read before the lines. The engine
        // saves an attempt's lines before recording its end, so once the end
        // is seen, the lines read next are all there is. It also checks that
        // the task exists, which is why it runs without `--follow` too.
        let ended = attempt_ended(store, &run_id, task, attempt)? || !follow;
        for entry in store.logs(&run_id, task, attempt, last_seq)? {
            printer.print(&entry)?;
            last_seq = entry.seq;
        }
        if ended {
            return Ok(());
        }
        sleep(POLL);
    }
}

/// Whether the attempt being followed is over: the given one, or else the
/// task as a whole. A task the run never reaches ends with the run.
fn attempt_ended(store: &Store, run_id: &str, task: &str, attempt: Option<u32>) -> Result<bool> {
    let snapshot = store
        .task_states(run_id)?
        .into_iter()
        .find(|s| s.task == task)
        .ok_or_else(|| format!("run {run_id} has no task `{task}`"))?;
    if store.run_state(run_id)?.is_some_and(|s| s.is_terminal()) {
        return Ok(true);
    }
    let active = matches!(snapshot.state, TaskState::Pending | TaskState::Running);
    Ok(match attempt {
        None => !active,
        // A later attempt has begun, or this one stopped and the task waits.
        Some(n) => {
            snapshot.attempt > n || (snapshot.attempt == n && snapshot.state != TaskState::Running)
        }
    })
}

struct Printer {
    json: bool,
    /// The attempt of the last line printed, to tell when the next begins.
    attempt: Option<u32>,
}

impl Printer {
    fn print(&mut self, entry: &LogEntry) -> Result {
        if self.json {
            println!("{}", serde_json::to_string(entry)?);
            return Ok(());
        }
        if self.attempt != Some(entry.attempt) {
            println!("attempt {}", entry.attempt);
            self.attempt = Some(entry.attempt);
        }
        println!("{}  {}", output::time(entry.at), entry.line);
        Ok(())
    }
}
