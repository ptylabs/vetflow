//! Turns the history of a run into current and previous states and timings.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Serialize;
use vetflow_core::{BudgetEntry, HistoryEntry, RunState, TaskState, Usage};

use crate::output;

/// One task of a run, summarised from its transitions.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TaskRow {
    pub task: String,
    pub state: String,
    /// State before the last transition, `None` if it only has one.
    pub previous: Option<String>,
    /// The other machine that ran its last attempt, if one did.
    pub worker: Option<String>,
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
    /// For an instance of a mapped or spawned task, the name of that task.
    pub instance_of: Option<String>,
    /// For a mapped task whose list is known, or a spawned one, its instances.
    pub instances: Option<Instances>,
    /// Whether the attempt that spawned it did not succeed, so that it never
    /// runs.
    pub withdrawn: bool,
    /// The labels of the data it handles, or of its output once it succeeded.
    pub labels: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize)]
pub struct Instances {
    pub total: usize,
    pub succeeded: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RunRow {
    pub state: Option<String>,
    pub previous: Option<String>,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub duration_ms: Option<i64>,
    /// Why nobody can go on with it, when it is stuck.
    pub stuck_because: Option<String>,
    /// How many instances failed in a run that succeeded.
    pub tolerated_failures: u32,
}

/// A run state for people, such as `succeeded (2 failed)`.
pub fn run_state(state: Option<String>, tolerated_failures: u32) -> String {
    let state = output::or_dash(state);
    match tolerated_failures {
        0 => state,
        n => format!("{state} ({n} failed)"),
    }
}

/// Task rows in order of first appearance, which is topological order since
/// the engine records every task as pending when a run starts. The instances
/// of a mapped or spawned task, which appear later, come right after it.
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
                worker: None,
                attempt: 0,
                started_at: None,
                finished_at: None,
                duration_ms: None,
                attempt_ms: None,
                cached: false,
                reason: None,
                instance_of: None,
                instances: None,
                withdrawn: false,
                labels: Vec::new(),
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
        row.labels.clone_from(&entry.labels);
        row.attempt = row.attempt.max(entry.attempt);
        let state = entry.state.parse::<TaskState>().ok();
        // Only a mapped task has an output while it runs, the list it maps,
        // and only a spawned one is set running by another task.
        let by_task = entry.actor.starts_with("task:");
        if state == Some(TaskState::Running) && (entry.output.is_some() || by_task) {
            row.instances = Some(Instances::default());
        }
        row.withdrawn = by_task && state == Some(TaskState::Skipped);
        if state == Some(TaskState::Running) {
            row.started_at.get_or_insert(entry.at);
            attempts[i] = (Some(entry.at), None);
            row.worker = entry.actor.strip_prefix("worker:").map(Into::into);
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
    group_instances(rows, &index)
}

/// Links each instance with its mapped task and places it after it.
fn group_instances(mut rows: Vec<TaskRow>, index: &HashMap<&str, usize>) -> Vec<TaskRow> {
    // A flow has an output while it runs too, its params, and no instances.
    let is_flow = |task: &str| {
        let inside = |other: &TaskRow| {
            let rest = other.task.strip_prefix(task);
            rest.is_some_and(|rest| rest.starts_with('/'))
        };
        rows.iter().any(inside)
    };
    let flows: Vec<bool> = rows
        .iter()
        .map(|row| row.instances.is_some() && is_flow(&row.task))
        .collect();
    for (row, is_flow) in rows.iter_mut().zip(flows) {
        if is_flow {
            row.instances = None;
        }
    }
    let mut places: Vec<usize> = (0..rows.len()).collect();
    for i in 0..rows.len() {
        let Some(mapped) = mapped_task(&rows, index, &rows[i].task) else {
            continue;
        };
        places[i] = mapped;
        rows[i].instance_of = Some(rows[mapped].task.clone());
        let succeeded = rows[i]
            .state
            .parse::<TaskState>()
            .is_ok_and(TaskState::succeeded);
        let counts = !rows[i].withdrawn;
        if let Some(instances) = &mut rows[mapped].instances
            && counts
        {
            instances.total += 1;
            instances.succeeded += usize::from(succeeded);
        }
    }
    let mut placed: Vec<(usize, TaskRow)> = places.into_iter().zip(rows).collect();
    // The sort is stable and a mapped task is recorded before its instances.
    placed.sort_by_key(|(place, _)| *place);
    placed.into_iter().map(|(_, row)| row).collect()
}

/// The position of the mapped task that `name`, such as `fetch[3]`, is an
/// instance of.
fn mapped_task(rows: &[TaskRow], index: &HashMap<&str, usize>, name: &str) -> Option<usize> {
    let name = name.strip_suffix(']')?;
    name.match_indices('[').find_map(|(at, _)| {
        let mapped = *index.get(&name[..at])?;
        rows[mapped].instances.is_some().then_some(mapped)
    })
}

/// The columns and rows of a table of tasks. A column that no task needs, such as
/// the cache, is left out.
pub fn task_table(
    tasks: Vec<TaskRow>,
    step_usage: &BTreeMap<String, Usage>,
) -> (Vec<&'static str>, Vec<Vec<String>>) {
    let any_cached = tasks.iter().any(|t| t.cached);
    let mut headers = vec!["TASK", "STATE", "PREV", "ATTEMPT", "STARTED", "DURATION"];
    if any_cached {
        headers.push("CACHE");
    }
    let any_worker = tasks.iter().any(|t| t.worker.is_some());
    if any_worker {
        headers.push("WORKER");
    }
    let any_labels = tasks.iter().any(|t| !t.labels.is_empty());
    if any_labels {
        headers.push("LABELS");
    }
    if !step_usage.is_empty() {
        headers.extend(["TOKENS", "COST"]);
    }
    let rows: Vec<Vec<String>> = tasks
        .into_iter()
        .map(|t| {
            let used = step_usage.get(t.task.as_str());
            let mut row = vec![
                t.task,
                t.state,
                output::or_dash(t.previous),
                t.attempt.to_string(),
                output::or_dash(t.started_at.map(output::time)),
                output::or_dash(t.attempt_ms.map(output::duration)),
            ];
            if any_cached {
                row.push(output::or_dash(t.cached.then(|| "hit".to_owned())));
            }
            if any_worker {
                row.push(output::or_dash(t.worker));
            }
            if any_labels {
                let labels = t.labels.join(", ");
                row.push(output::or_dash((!labels.is_empty()).then_some(labels)));
            }
            if !step_usage.is_empty() {
                row.push(output::or_dash(used.map(|u| tokens(u).to_string())));
                row.push(output::or_dash(used.and_then(|u| u.cost).map(output::cost)));
            }
            row
        })
        .collect();
    (headers, rows)
}

/// How many instances of a mapped task are listed one by one.
const LISTED_INSTANCES: usize = 20;

/// Leaves out the instances with nothing to tell, those that succeeded or
/// have not started, of the mapped tasks with more than twenty.
pub fn fold(rows: Vec<TaskRow>) -> Vec<TaskRow> {
    let large: HashSet<String> = rows
        .iter()
        .filter(|row| row.instances.is_some_and(|i| i.total > LISTED_INSTANCES))
        .map(|row| row.task.clone())
        .collect();
    rows.into_iter()
        .filter(|row| {
            let of_large = row
                .instance_of
                .as_ref()
                .is_some_and(|mapped| large.contains(mapped));
            !(of_large && matches!(row.state.as_str(), "done" | "verified" | "pending"))
        })
        .collect()
}

pub fn run(history: &[HistoryEntry], now: i64) -> RunRow {
    let mut row = RunRow {
        state: None,
        previous: None,
        started_at: None,
        finished_at: None,
        duration_ms: None,
        stuck_because: None,
        tolerated_failures: 0,
    };
    for entry in history.iter().filter(|e| e.task.is_none()) {
        row.previous = row.state.replace(entry.state.clone());
        row.started_at.get_or_insert(entry.at);
        let terminal = entry
            .state
            .parse::<RunState>()
            .is_ok_and(RunState::is_terminal);
        row.finished_at = terminal.then_some(entry.at);
        let is_stuck = entry.state == RunState::Stuck.as_str();
        row.stuck_because = entry.reason.clone().filter(|_| is_stuck);
    }
    row.duration_ms = row
        .started_at
        .map(|start| row.finished_at.unwrap_or(now) - start);
    if row.state.as_deref() == Some(RunState::Succeeded.as_str()) {
        let last: HashMap<&str, &str> = history
            .iter()
            .filter_map(|e| Some((e.task.as_deref()?, e.state.as_str())))
            .collect();
        let failed = last.values().filter(|state| **state == "failed");
        row.tolerated_failures = failed.count() as u32;
    }
    row
}

/// The tokens of a call, in and out.
pub fn tokens(used: &Usage) -> u64 {
    u64::from(used.input_tokens) + u64::from(used.output_tokens)
}

/// The rows that tell how much of a budget was used and is left, one per limit.
pub fn budget(budget: &BudgetEntry) -> Vec<Vec<String>> {
    let (limits, used) = (budget.limits, budget.used);
    let whole = |limit: Option<u64>, used: u64, name: &str| {
        limit.map(|limit| {
            let left = limit.saturating_sub(used);
            [
                format!("{limit} {name}"),
                used.to_string(),
                left.to_string(),
            ]
        })
    };
    let cost = limits.max_cost().map(|limit| {
        let left = (limit - used.cost).max(0.0);
        let limit = format!("{} in cost", output::cost(limit));
        [limit, output::cost(used.cost), output::cost(left)]
    });
    let time = limits.max_time().map(|limit| {
        let limit = i64::try_from(limit.as_millis()).unwrap_or(i64::MAX);
        [limit, used.time_ms, limit - used.time_ms].map(output::duration)
    });
    let rows = [
        whole(limits.max_tokens(), used.tokens, "tokens"),
        cost,
        time,
        whole(limits.max_steps(), used.steps, "steps"),
    ];
    let owner = budget.task.as_deref().unwrap_or("the whole run");
    rows.into_iter()
        .flatten()
        .map(|[limit, used, left]| vec![owner.to_owned(), limit, used, left])
        .collect()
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
        let entry = serde_json::json!({
            "seq": seq, "task": task, "attempt": attempt, "state": state,
            "actor": "scheduler", "labels": [], "at": at,
        });
        serde_json::from_value(entry).unwrap()
    }

    /// `load` over a list, with `instances` of them, before `report`.
    fn mapped_history(instances: usize) -> Vec<HistoryEntry> {
        let mut history = vec![
            entry(1, Some("load"), 0, "pending", 0),
            entry(2, Some("report"), 0, "pending", 0),
            // A task that only looks like an instance.
            entry(3, Some("report[x]"), 0, "pending", 0),
            entry(4, Some("load"), 1, "running", 0),
        ];
        history[3].output = Some("list".into());
        for i in 0..instances {
            let name = format!("load[{i}]");
            history.push(entry(5, Some(&name), 0, "pending", 0));
        }
        history
    }

    #[test]
    fn places_instances_after_their_mapped_task() {
        let mut history = mapped_history(2);
        history.push(entry(6, Some("load[1]"), 1, "running", 0));
        history.push(entry(7, Some("load[1]"), 1, "done", 0));
        let rows = tasks(&history, 0);
        let names: Vec<_> = rows.iter().map(|r| r.task.as_str()).collect();
        assert_eq!(names, ["load", "load[0]", "load[1]", "report", "report[x]"]);
        assert_eq!(
            rows[0].instances,
            Some(Instances {
                total: 2,
                succeeded: 1
            })
        );
        assert_eq!(rows[1].instance_of.as_deref(), Some("load"));
        assert_eq!(rows[4].instance_of, None);
        assert_eq!(fold(rows.clone()), rows, "two instances are few enough");
    }

    #[test]
    fn a_flow_among_the_tasks_has_no_instances_and_those_inside_do() {
        let mut history = vec![
            entry(1, Some("part"), 0, "pending", 0),
            entry(2, Some("part/load"), 0, "pending", 0),
            entry(3, Some("after"), 0, "pending", 0),
            entry(4, Some("part"), 1, "running", 0),
            entry(5, Some("part/load"), 1, "running", 0),
            entry(6, Some("part/load[0]"), 0, "pending", 0),
        ];
        history[3].output = Some("params".into());
        history[4].output = Some("list".into());
        let rows = tasks(&history, 0);
        let names: Vec<_> = rows.iter().map(|r| r.task.as_str()).collect();
        assert_eq!(names, ["part", "part/load", "part/load[0]", "after"]);
        assert_eq!(rows[0].instances, None);
        assert_eq!(rows[1].instances.map(|i| i.total), Some(1));
    }

    #[test]
    fn folds_many_instances_down_to_those_with_something_to_tell() {
        let mut history = mapped_history(21);
        history.push(entry(6, Some("load[3]"), 1, "running", 0));
        history.push(entry(7, Some("load[4]"), 1, "failed", 0));
        history.push(entry(8, Some("load[5]"), 1, "done", 0));
        let names: Vec<_> = fold(tasks(&history, 0))
            .into_iter()
            .map(|r| r.task)
            .collect();
        assert_eq!(names, ["load", "load[3]", "load[4]", "report", "report[x]"]);
    }

    #[test]
    fn counts_the_instances_that_a_task_spawned_and_not_the_withdrawn_ones() {
        let by_plan = |task: &str, attempt, state: &str| {
            let mut entry = entry(9, Some(task), attempt, state, 0);
            entry.actor = "task:plan".into();
            entry
        };
        let history = [
            entry(1, Some("plan"), 0, "pending", 0),
            entry(2, Some("step"), 0, "pending", 0),
            entry(3, Some("report"), 0, "pending", 0),
            by_plan("step", 1, "running"),
            by_plan("step[0]", 0, "pending"),
            by_plan("step[0]", 0, "skipped"),
            by_plan("step[1]", 0, "pending"),
            entry(8, Some("step[1]"), 1, "done", 0),
        ];
        let rows = tasks(&history, 0);
        let names: Vec<_> = rows.iter().map(|r| r.task.as_str()).collect();
        assert_eq!(names, ["plan", "step", "step[0]", "step[1]", "report"]);
        let one = Instances {
            total: 1,
            succeeded: 1,
        };
        assert_eq!(rows[1].instances, Some(one));
        assert!(rows[2].withdrawn && !rows[3].withdrawn);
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

    #[test]
    fn says_why_a_run_is_stuck_only_while_it_is() {
        let mut stuck = entry(2, None, 0, "stuck", 2_000);
        stuck.reason = Some("the disk is full".into());
        let history = [
            entry(1, None, 0, "running", 1_000),
            stuck,
            entry(3, None, 0, "running", 3_000),
        ];
        let why = run(&history[..2], 9_000).stuck_because;
        assert_eq!(why.as_deref(), Some("the disk is full"));
        assert_eq!(run(&history, 9_000).stuck_because, None);
    }
}
