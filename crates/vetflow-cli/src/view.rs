//! Turns the history of a run into current and previous states and timings.

use std::collections::{BTreeMap, HashMap};

use serde::Serialize;
use vetflow_core::{HistoryEntry, RunState, TaskState, VerdictEntry};

/// One task of a run, summarised from its transitions.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TaskRow {
    pub task: String,
    pub state: String,
    /// State before the last transition, `None` if it only has one.
    pub previous: Option<String>,
    /// Highest attempt started, 0 if it never ran.
    pub attempt: u32,
    /// First time it started running (unix ms).
    pub started_at: Option<i64>,
    /// When it reached a terminal state (unix ms).
    pub finished_at: Option<i64>,
    /// From first start to finish, or to `now` while unfinished, with retries
    /// and their waits.
    pub duration_ms: Option<i64>,
    /// The last attempt alone, until the transition that ended it or `now`.
    pub attempt_ms: Option<i64>,
    /// Whether its output came from the cache instead of running the task.
    pub cached: bool,
    /// Why the last transition happened, such as the error that failed it.
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RunRow {
    pub state: Option<String>,
    pub previous: Option<String>,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub duration_ms: Option<i64>,
}

/// Task rows in order of first appearance, which is topological order since
/// the engine records every task as pending when a run starts.
pub fn tasks(history: &[HistoryEntry], now: i64) -> Vec<TaskRow> {
    let mut rows: Vec<TaskRow> = Vec::new();
    let mut index: HashMap<&str, usize> = HashMap::new();
    // Start of each task's last attempt, and the transition that ended it.
    let mut attempts: Vec<(Option<i64>, Option<i64>)> = Vec::new();
    for entry in history {
        let Some(task) = entry.task.as_deref() else {
            continue;
        };
        let i = *index.entry(task).or_insert_with(|| {
            rows.push(TaskRow {
                task: task.to_owned(),
                state: String::new(),
                previous: None,
                attempt: 0,
                started_at: None,
                finished_at: None,
                duration_ms: None,
                attempt_ms: None,
                cached: false,
                reason: None,
            });
            attempts.push((None, None));
            rows.len() - 1
        });
        let row = &mut rows[i];
        if !row.state.is_empty() {
            row.previous = Some(std::mem::take(&mut row.state));
        }
        row.state = entry.state.clone();
        row.reason = entry.reason.clone();
        row.attempt = row.attempt.max(entry.attempt);
        let state = entry.state.parse::<TaskState>().ok();
        if state == Some(TaskState::Running) {
            row.started_at.get_or_insert(entry.at);
            attempts[i] = (Some(entry.at), None);
        } else if attempts[i].1.is_none() {
            attempts[i].1 = Some(entry.at);
        }
        row.finished_at = state.filter(|s| is_terminal(*s)).map(|_| entry.at);
        // A task that runs is `running` before it is done. One that finds its
        // output in the cache goes straight from `pending`.
        row.cached = state.is_some_and(TaskState::succeeded)
            && row.previous.as_deref() == Some(TaskState::Pending.as_str());
    }
    for (row, (start, end)) in rows.iter_mut().zip(attempts) {
        row.duration_ms = row
            .started_at
            .map(|first| row.finished_at.unwrap_or(now) - first);
        row.attempt_ms = start.map(|start| end.unwrap_or(now) - start);
    }
    rows
}

pub fn run(history: &[HistoryEntry], now: i64) -> RunRow {
    let mut row = RunRow {
        state: None,
        previous: None,
        started_at: None,
        finished_at: None,
        duration_ms: None,
    };
    for entry in history.iter().filter(|e| e.task.is_none()) {
        row.previous = row.state.replace(entry.state.clone());
        row.started_at.get_or_insert(entry.at);
        let terminal = entry
            .state
            .parse::<RunState>()
            .is_ok_and(RunState::is_terminal);
        row.finished_at = terminal.then_some(entry.at);
    }
    row.duration_ms = row
        .started_at
        .map(|start| row.finished_at.unwrap_or(now) - start);
    row
}

/// What the model calls of a task's verifiers used, over all its attempts.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct TaskUsage {
    /// Input and output together.
    pub tokens: u64,
    /// `None` when no verifier was given prices.
    pub cost: Option<f64>,
}

/// The usage of each task whose verifiers recorded any.
pub fn usage(verdicts: &[VerdictEntry]) -> BTreeMap<&str, TaskUsage> {
    let mut by_task: BTreeMap<&str, TaskUsage> = BTreeMap::new();
    for verdict in verdicts {
        let Some(used) = verdict.usage else { continue };
        let total = by_task.entry(&verdict.task).or_default();
        total.tokens += u64::from(used.input_tokens) + u64::from(used.output_tokens);
        if let Some(cost) = used.cost {
            total.cost = Some(total.cost.unwrap_or(0.0) + cost);
        }
    }
    by_task
}

/// Whether the attempt is over. A waiting one is, its output is only waiting
/// for a person.
fn is_terminal(state: TaskState) -> bool {
    matches!(
        state,
        TaskState::Done
            | TaskState::Verified
            | TaskState::Waiting
            | TaskState::Failed
            | TaskState::Skipped
            | TaskState::Cancelled
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(seq: i64, task: Option<&str>, attempt: u32, state: &str, at: i64) -> HistoryEntry {
        HistoryEntry {
            seq,
            task: task.map(Into::into),
            attempt,
            state: state.into(),
            reason: None,
            actor: "scheduler".into(),
            output: None,
            at,
        }
    }

    #[test]
    fn summarises_retries_skips_and_unfinished_tasks() {
        let history = [
            entry(1, None, 0, "running", 1_000),
            entry(2, Some("a"), 0, "pending", 1_000),
            entry(3, Some("b"), 0, "pending", 1_000),
            entry(4, Some("c"), 0, "pending", 1_000),
            entry(5, Some("a"), 1, "running", 1_100),
            entry(6, Some("a"), 1, "pending", 1_300),
            entry(7, Some("a"), 2, "running", 1_500),
            entry(8, Some("a"), 2, "done", 2_000),
            entry(9, Some("b"), 1, "running", 2_100),
            entry(10, Some("c"), 0, "skipped", 2_200),
        ];
        let rows = tasks(&history, 5_000);
        assert_eq!(
            rows.iter().map(|r| r.task.as_str()).collect::<Vec<_>>(),
            ["a", "b", "c"]
        );

        let a = &rows[0];
        assert_eq!(
            (a.state.as_str(), a.previous.as_deref(), a.attempt),
            ("done", Some("running"), 2)
        );
        assert_eq!(
            (a.started_at, a.finished_at, a.duration_ms, a.attempt_ms),
            (Some(1_100), Some(2_000), Some(900), Some(500))
        );

        let b = &rows[1];
        assert_eq!(
            (b.state.as_str(), b.finished_at, b.duration_ms, b.attempt_ms),
            ("running", None, Some(2_900), Some(2_900))
        );

        let c = &rows[2];
        assert_eq!(
            (
                c.state.as_str(),
                c.previous.as_deref(),
                c.duration_ms,
                c.attempt_ms
            ),
            ("skipped", Some("pending"), None, None)
        );
    }

    #[test]
    fn times_the_last_attempt_apart_from_the_retries_before_it() {
        let history = [
            entry(1, Some("t"), 0, "pending", 0),
            entry(2, Some("t"), 1, "running", 1_000),
            entry(3, Some("t"), 1, "pending", 1_200),
            entry(4, Some("t"), 2, "running", 3_000),
            entry(5, Some("t"), 2, "pending", 3_300),
            entry(6, Some("t"), 3, "running", 7_000),
            entry(7, Some("t"), 3, "done", 8_000),
        ];
        let t = &tasks(&history, 9_000)[0];
        assert_eq!((t.duration_ms, t.attempt_ms), (Some(7_000), Some(1_000)));

        let waiting = &tasks(&history[..5], 9_000)[0];
        assert_eq!(
            (waiting.duration_ms, waiting.attempt_ms),
            (Some(8_000), Some(300)),
            "a task waiting for its retry shows how long the failed attempt took"
        );
    }

    #[test]
    fn tells_a_cached_output_from_one_the_task_produced() {
        let history = [
            entry(1, Some("ran"), 0, "pending", 0),
            entry(2, Some("ran"), 1, "running", 1),
            entry(3, Some("ran"), 1, "done", 2),
            entry(4, Some("ran"), 1, "verified", 3),
            entry(5, Some("hit"), 0, "pending", 4),
            entry(6, Some("hit"), 0, "verified", 5),
            entry(7, Some("hit after a failure"), 1, "running", 6),
            entry(8, Some("hit after a failure"), 1, "pending", 7),
            entry(9, Some("hit after a failure"), 1, "done", 8),
            entry(10, Some("skipped"), 0, "pending", 9),
            entry(11, Some("skipped"), 0, "skipped", 10),
        ];
        let cached =
            |history| -> Vec<bool> { tasks(history, 20).iter().map(|t| t.cached).collect() };
        assert_eq!(cached(&history), [false, true, true, false]);

        let retried = [
            entry(1, Some("t"), 0, "pending", 0),
            entry(2, Some("t"), 0, "done", 1),
            entry(3, Some("t"), 0, "pending", 2),
            entry(4, Some("t"), 1, "running", 3),
            entry(5, Some("t"), 1, "done", 4),
        ];
        assert_eq!(cached(&retried[..2]), [true]);
        assert_eq!(cached(&retried[..3]), [false]);
        assert_eq!(cached(&retried), [false]);
    }

    #[test]
    fn summarises_a_paused_then_finished_run() {
        let history = [
            entry(1, None, 0, "running", 1_000),
            entry(2, None, 0, "paused", 2_000),
            entry(3, None, 0, "running", 3_000),
            entry(4, None, 0, "succeeded", 4_500),
        ];
        let row = run(&history, 9_000);
        assert_eq!(row.state.as_deref(), Some("succeeded"));
        assert_eq!(row.previous.as_deref(), Some("running"));
        assert_eq!(
            (row.started_at, row.finished_at, row.duration_ms),
            (Some(1_000), Some(4_500), Some(3_500))
        );
        assert_eq!(run(&history[..2], 9_000).duration_ms, Some(8_000));
    }
}
