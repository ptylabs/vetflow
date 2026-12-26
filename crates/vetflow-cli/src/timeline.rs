//! `vetflow timeline`, the tasks of a run as bars over time.

use std::collections::BTreeMap;

use serde::Serialize;
use vetflow_core::{HistoryEntry, Store, TaskState};

use crate::{Result, now_ms, output, view};

/// The columns of the bars when the output is not a terminal.
const WIDTH: usize = 60;

/// One attempt of a task, in Unix milliseconds.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Attempt {
    pub started_at: i64,
    /// `None` while it runs.
    pub ended_at: Option<i64>,
    /// The state that ended it, such as `done`, `failed` or, when it is tried
    /// again, `pending`.
    ended_as: Option<String>,
}

impl Attempt {
    /// Whether it neither failed nor had its output rejected.
    pub fn went_well(&self) -> bool {
        !matches!(
            self.ended_as.as_deref(),
            Some("failed" | "pending" | "cancelled")
        )
    }
}

pub fn timeline(store: &Store, run: &str, all: bool, json: bool) -> Result {
    let run_id = store.resolve_run(run)?;
    let info = store.run_info(&run_id)?;
    let history = store.history(&run_id)?;
    let now = now_ms();
    let run = view::run(&history, now);
    let (rows, hidden) = rows(&history, all, now);
    let (start, end) = span(&history, now);
    if json {
        let tasks: Vec<_> = rows
            .iter()
            .map(|(task, attempts)| serde_json::json!({ "task": task, "attempts": attempts }))
            .collect();
        let out = serde_json::json!({ "id": run_id, "run": run, "tasks": tasks });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!(
        "{run_id}  {}  {}  {}  duration {}\n",
        info.project,
        info.flow,
        view::run_state(run.state, run.tolerated_failures),
        output::or_dash(run.duration_ms.map(output::duration)),
    );
    let columns = console::Term::stdout().size_checked().map(|size| size.1);
    let width = columns.map_or(WIDTH, |columns| bar_width(&rows, columns.into()));
    print!("{}", draw(&rows, start, end, width));
    if hidden > 0 {
        println!("\n{hidden} that succeeded or have not started are not drawn, `--all` draws them");
    }
    Ok(())
}

/// The bars of a run in `columns` columns, without most of the instances of its
/// large mapped tasks.
pub fn text(history: &[HistoryEntry], now: i64, columns: usize) -> String {
    let (rows, _) = rows(history, false, now);
    let (start, end) = span(history, now);
    draw(&rows, start, end, bar_width(&rows, columns))
}

/// When the scale of the bars starts and ends. A run that waits or is paused adds
/// nothing to draw, so its scale ends with the last thing that happened.
pub fn span(history: &[HistoryEntry], now: i64) -> (i64, i64) {
    let run = view::run(history, now);
    let mut attempts = attempts(history).into_values().flatten();
    let running = attempts.any(|attempt| attempt.ended_at.is_none());
    let last = history.last().map_or(now, |entry| entry.at);
    let end = if running { now } else { last };
    (run.started_at.unwrap_or(now), end)
}

/// The tasks to draw with their attempts, and how many are left out.
fn rows(history: &[HistoryEntry], all: bool, now: i64) -> (Vec<(String, Vec<Attempt>)>, usize) {
    let tasks = view::tasks(history, now);
    let every_task = tasks.len();
    let tasks = if all { tasks } else { view::fold(tasks) };
    let hidden = every_task - tasks.len();
    let mut attempts = attempts(history);
    let rows = tasks
        .into_iter()
        .map(|row| {
            let attempts = attempts.remove(row.task.as_str()).unwrap_or_default();
            (row.task, attempts)
        })
        .collect();
    (rows, hidden)
}

/// The attempts of each task, oldest first.
pub fn attempts(history: &[HistoryEntry]) -> BTreeMap<&str, Vec<Attempt>> {
    let mut tasks: BTreeMap<&str, Vec<Attempt>> = BTreeMap::new();
    for entry in history {
        let Some(task) = entry.task.as_deref() else {
            continue;
        };
        let attempts = tasks.entry(task).or_default();
        if let Some(open) = attempts.last_mut().filter(|last| last.ended_at.is_none()) {
            open.ended_at = Some(entry.at);
            open.ended_as = Some(entry.state.clone());
        }
        if entry.state == TaskState::Running.as_str() {
            attempts.push(Attempt {
                started_at: entry.at,
                ended_at: None,
                ended_as: None,
            });
        }
    }
    tasks
}

/// The columns left for the bars next to the names and the times.
fn bar_width(rows: &[(String, Vec<Attempt>)], columns: usize) -> usize {
    let times = "  1h00m".len();
    columns.saturating_sub(name_width(rows) + 2 + times).max(20)
}

fn name_width(rows: &[(String, Vec<Attempt>)]) -> usize {
    let names = rows.iter().map(|(task, _)| task.chars().count());
    names.max().unwrap_or(0)
}

/// One line per task with its attempts between `start` and `end`, solid for the
/// ones that went well or still run and light for the rest, and how long they took
/// together. The last line is the scale.
fn draw(rows: &[(String, Vec<Attempt>)], start: i64, end: i64, width: usize) -> String {
    let names = name_width(rows);
    let total = (end - start).max(1);
    let column = |at: i64| {
        let part = (at - start).clamp(0, total) as f64 / total as f64;
        (part * width as f64) as usize
    };
    let mut out = String::new();
    for (task, attempts) in rows {
        let mut bar = vec![' '; width];
        let mut took = 0;
        for attempt in attempts {
            let ended_at = attempt.ended_at.unwrap_or(end);
            took += ended_at - attempt.started_at;
            let mark = if attempt.went_well() { '█' } else { '░' };
            // An attempt too short to see still gets a column.
            let first = column(attempt.started_at).min(width - 1);
            let last = column(ended_at).max(first + 1);
            bar[first..last].fill(mark);
        }
        let bar: String = bar.into_iter().collect();
        let took = match attempts.is_empty() {
            true => "-".to_owned(),
            false => output::duration(took),
        };
        out += &format!("{task:<names$}  {bar}  {took}\n");
    }
    let total = output::duration(end - start);
    let space = width.saturating_sub("0s".len());
    out += &format!("{:<names$}  0s{total:>space$}\n", "");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(task: &str, state: &str, at: i64) -> HistoryEntry {
        HistoryEntry {
            seq: at,
            task: Some(task.into()),
            attempt: 1,
            state: state.into(),
            reason: None,
            actor: "scheduler".into(),
            output: None,
            labels: Vec::new(),
            at,
        }
    }

    #[test]
    fn each_attempt_is_a_bar_where_it_ran() {
        let history = [
            entry("fetch", "pending", 1_000),
            entry("write", "pending", 1_000),
            entry("fetch", "running", 1_000),
            entry("fetch", "pending", 3_000),
            entry("fetch", "running", 4_000),
            entry("fetch", "done", 6_000),
            entry("write", "running", 6_000),
            entry("write", "done", 6_001),
            entry("send", "running", 9_000),
            entry("late", "pending", 9_000),
        ];
        let mut found = attempts(&history);
        let rows: Vec<_> = ["fetch", "write", "send", "late"]
            .map(|task| (task.to_owned(), found.remove(task).unwrap()))
            .into();
        let drawn = draw(&rows, 1_000, 11_000, 10);
        let expected = [
            "fetch  ░░ ██       4.0s",
            "write       █      1ms",
            "send           ██  2.0s",
            "late               -",
            "       0s   10.0s",
            "",
        ];
        assert_eq!(drawn, expected.join("\n"));
    }

    #[test]
    fn the_scale_only_grows_while_something_runs() {
        let mut history = vec![entry("a", "running", 1_000), entry("a", "waiting", 3_000)];
        assert_eq!(span(&history, 90_000).1, 3_000);
        history.push(entry("b", "running", 4_000));
        assert_eq!(span(&history, 90_000).1, 90_000);
    }

    #[test]
    fn a_run_without_time_still_draws() {
        let history = [entry("a", "running", 5), entry("a", "done", 5)];
        let rows = [("a".to_owned(), attempts(&history).remove("a").unwrap())];
        assert_eq!(draw(&rows, 5, 5, 8), "a  █         0ms\n   0s   0ms\n");
    }
}
