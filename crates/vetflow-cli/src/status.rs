//! `vetflow status`, one line for each flow with those that need attention first.

use jiff::ZonedDateTime;
use serde::Serialize;
use vetflow_core::{Attention, FlowStatus, RunState, Status, Store, Trouble};

use crate::{Result, now_ms, output, plural, told, view};

/// What `--json` prints.
#[derive(Serialize)]
struct Report<'a> {
    since: i64,
    flows: Vec<FlowReport<'a>>,
    idle_flows: u32,
}

#[derive(Serialize)]
struct FlowReport<'a> {
    #[serde(flatten)]
    flow: &'a FlowStatus,
    /// Takes the place of the one of `flow`, with the reasons.
    attention: Vec<Reasoned<'a>>,
}

#[derive(Serialize)]
struct Reasoned<'a> {
    #[serde(flatten)]
    attention: &'a Attention,
    reason: Option<String>,
}

/// Everything of one kind that is wrong with a flow.
pub struct Problem {
    /// The oldest run it is about.
    pub run: Option<String>,
    pub text: String,
}

/// When the day began here.
pub fn today() -> Result<i64> {
    let day = ZonedDateTime::now().start_of_day()?;
    Ok(day.timestamp().as_millisecond())
}

/// Counts the runs of today, or those created from `since` on.
pub fn status(store: &Store, since: Option<i64>, json: bool) -> Result {
    let from = since.map_or_else(today, Ok)?;
    let status = store.status(from)?;
    if json {
        let report = Report {
            since: from,
            flows: reports(store, &status)?,
            idle_flows: status.idle_flows,
        };
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    let when = match since {
        None => "today".to_owned(),
        Some(since) => format!("since {}", output::time(since)),
    };
    println!("{when}  {}", summary(&status));
    if !status.flows.is_empty() {
        print!("\n{}", output::table(&HEADERS, &rows(store, &status)?));
    }
    if let Some(note) = idle_note(&status) {
        println!("\n{note}");
    }
    Ok(())
}

fn reports<'a>(store: &Store, status: &'a Status) -> Result<Vec<FlowReport<'a>>> {
    let flows = status.flows.iter().map(|flow| {
        let attention = flow.attention.iter().map(|attention| {
            let reason = reason(store, attention)?;
            Ok(Reasoned { attention, reason })
        });
        let attention = attention.collect::<Result<_>>()?;
        Ok(FlowReport { flow, attention })
    });
    flows.collect()
}

/// The runs of all the flows together.
pub fn summary(status: &Status) -> String {
    let sum = |count: fn(&FlowStatus) -> u32| status.flows.iter().map(count).sum();
    let counts = [
        (sum(|flow| flow.succeeded), "succeeded"),
        (sum(|flow| flow.failed), "failed"),
        (sum(|flow| flow.cancelled), "cancelled"),
        (sum(|flow| flow.unfinished), "not finished"),
    ];
    let all: u32 = counts.iter().map(|(count, _)| count).sum();
    let all = plural(all as usize, "run", "runs");
    match counted(&counts) {
        Some(each) => format!("{all}, {each}"),
        None => all,
    }
}

/// `2 ok, 1 failed`, or `None` without any.
pub fn runs_of(flow: &FlowStatus) -> Option<String> {
    counted(&[
        (flow.succeeded, "ok"),
        (flow.failed, "failed"),
        (flow.cancelled, "cancelled"),
        (flow.unfinished, "not finished"),
    ])
}

fn counted(counts: &[(u32, &str)]) -> Option<String> {
    let some = counts.iter().filter(|(count, _)| *count > 0);
    let some: Vec<String> = some
        .map(|(count, what)| format!("{count} {what}"))
        .collect();
    (!some.is_empty()).then(|| some.join(", "))
}

/// The state of the newest run, for people.
pub fn last_state(flow: &FlowStatus) -> Option<String> {
    let last = flow.last_run.as_ref()?;
    let state = last.state.map(|state| state.to_string());
    Some(view::run_state(state, last.tolerated_failures))
}

/// When a schedule starts the next run, which needs a process that has the flow.
pub fn next_run(flow: &FlowStatus) -> Option<i64> {
    flow.next_run.filter(|_| flow.is_served)
}

pub fn idle_note(status: &Status) -> Option<String> {
    let idle = status.idle_flows as usize;
    let flows = plural(idle, "more flow has", "more flows have");
    (idle > 0).then(|| {
        format!("{flows} not run in that time, `vetflow status --since 30d` goes further back")
    })
}

const HEADERS: [&str; 6] = ["FLOW", "LAST RUN", "STARTED", "RUNS", "NEXT", "ATTENTION"];

/// A row for each flow, and one more for each other problem it has.
fn rows(store: &Store, status: &Status) -> Result<Vec<Vec<String>>> {
    let now = now_ms();
    let mut rows = Vec::new();
    for flow in &status.flows {
        let mut problems = problems(store, flow)?.into_iter().map(|problem| {
            let run = problem.run.as_deref().map(output::short);
            run.map_or(problem.text.clone(), |run| {
                format!("{run} {}", problem.text)
            })
        });
        let started = flow.last_run.as_ref().map(|run| run.created_at);
        rows.push(vec![
            format!("{}/{}", flow.project, flow.flow),
            output::or_dash(last_state(flow)),
            output::or_dash(started.map(|at| output::moment(at, now))),
            output::or_dash(runs_of(flow)),
            output::or_dash(next_run(flow).map(|at| output::moment(at, now))),
            problems.next().unwrap_or_default(),
        ]);
        rows.extend(problems.map(|text| {
            let mut row = vec![String::new(); HEADERS.len() - 1];
            row.push(text);
            row
        }));
    }
    Ok(rows)
}

/// What is wrong with a flow, each kind once.
pub fn problems(store: &Store, flow: &FlowStatus) -> Result<Vec<Problem>> {
    let mut problems: Vec<Problem> = Vec::new();
    let mut seen: Vec<Trouble> = Vec::new();
    for attention in &flow.attention {
        if seen.contains(&attention.what) {
            continue;
        }
        seen.push(attention.what);
        let same = flow.attention.iter().filter(|a| a.what == attention.what);
        let others = match same.count() - 1 {
            0 => String::new(),
            1 => ", like another run".to_owned(),
            n => format!(", like {n} other runs"),
        };
        let text = in_words(attention, reason(store, attention)?);
        problems.push(Problem {
            run: attention.run.clone(),
            text: text + &others,
        });
    }
    Ok(problems)
}

/// What follows the id of the run, or the name of the flow.
fn in_words(attention: &Attention, reason: Option<String>) -> String {
    let limit = attention.limit.map(|limit| limit.as_millis() as i64);
    let limit = output::or_dash(limit.map(output::duration));
    match (attention.what, reason) {
        (Trouble::Failed | Trouble::Waiting, Some(reason)) => reason,
        (Trouble::Failed, None) => "failed".into(),
        (Trouble::Stuck, Some(reason)) => format!("is stuck, {reason}"),
        (Trouble::Stuck, None) => "is stuck".into(),
        (Trouble::Waiting, None) => "waits".into(),
        (Trouble::Paused, _) => "is paused".into(),
        (Trouble::Abandoned, _) => "was left halfway by its process".into(),
        (Trouble::Slow, _) => format!("has been going for more than {limit}"),
        (Trouble::Late, _) => format!("has not succeeded for more than {limit}"),
        (Trouble::Overdue, _) => {
            let due = output::moment(attention.since, now_ms());
            format!("should have run at {due}, and no process has it")
        }
        (_, reason) => reason.unwrap_or_else(|| "needs attention".into()),
    }
}

/// The first line of why a run failed, is stuck or waits, `None` without the key of
/// the store.
fn reason(store: &Store, attention: &Attention) -> Result<Option<String>> {
    let Some(run) = &attention.run else {
        return Ok(None);
    };
    let state = match attention.what {
        Trouble::Failed => RunState::Failed,
        Trouble::Waiting => RunState::Waiting,
        Trouble::Stuck => RunState::Stuck,
        _ => return Ok(None),
    };
    let history = store.history(run)?;
    let now = now_ms();
    let reason = match state {
        RunState::Stuck => view::run(&history, now).stuck_because,
        // What failed first is why the rest did.
        _ => {
            let tasks = view::tasks(&history, now).into_iter();
            let tasks = tasks.filter(|task| task.state == state.as_str());
            let first = tasks.min_by_key(|task| task.finished_at);
            first.and_then(|task| told(&task))
        }
    };
    Ok(reason.and_then(|reason| reason.lines().next().map(str::to_owned)))
}
