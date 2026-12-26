//! `vetflow logs`: the lines a task wrote, attempt by attempt.

use std::thread::sleep;
use std::time::Duration;

use vetflow_core::{LogEntry, Store, TaskState};

use crate::{Result, output};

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
        // Read before the lines. The engine saves an attempt's lines before its end,
        // so once the end is seen the lines read next are complete. It also checks
        // that the task exists.
        let ended = attempt_ended(store, &run_id, task, attempt, follow)? || !follow;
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
/// task as a whole. A task the run never reaches ends with the run. An
/// attempt that has not started is an error, unless it may still start
/// while following.
fn attempt_ended(
    store: &Store,
    run_id: &str,
    task: &str,
    attempt: Option<u32>,
    follow: bool,
) -> Result<bool> {
    let snapshot = store
        .task_states(run_id)?
        .into_iter()
        .find(|s| s.task == task)
        .ok_or_else(|| format!("run {run_id} has no task `{task}`"))?;
    let finished = store.run_state(run_id)?.is_some_and(|s| s.is_terminal());
    if let Some(n) = attempt
        && (n == 0 || (n > snapshot.attempt && (finished || !follow)))
    {
        return Err(format!(
            "task `{task}` has no attempt {n}, it ran {} so far",
            crate::plural(snapshot.attempt as usize, "attempt", "attempts")
        )
        .into());
    }
    if finished {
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

/// Every line a task wrote so far.
pub fn text(store: &Store, run_id: &str, task: &str) -> Result<String> {
    let mut attempt = None;
    let entries = store.logs(run_id, task, None, 0)?;
    let lines: Vec<String> = entries.iter().map(|e| line(e, &mut attempt)).collect();
    Ok(lines.join("\n"))
}

/// A line with its time, below the number of its attempt when `last`, the attempt
/// of the line before, was another one.
fn line(entry: &LogEntry, last: &mut Option<u32>) -> String {
    let line = format!("{}  {}", output::time(entry.at), entry.line);
    if last.replace(entry.attempt) == Some(entry.attempt) {
        return line;
    }
    format!("attempt {}\n{line}", entry.attempt)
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
        println!("{}", line(entry, &mut self.attempt));
        Ok(())
    }
}
