//! `vetflow stats`, how a flow behaves over many runs.

use vetflow_core::{FlowStats, Store, TaskStats, UsageStats};

use crate::{Result, output, plural};

pub fn stats(
    store: &Store,
    flow: &str,
    project: Option<&str>,
    since: Option<i64>,
    json: bool,
) -> Result {
    let project = match project {
        Some(project) => project.to_owned(),
        None => project_of(store, flow)?,
    };
    let stats = store.stats(&project, flow, since)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&stats)?);
        return Ok(());
    }
    println!("{project}/{flow}  {}", summary(&stats));
    if stats.runs == 0 {
        return Ok(());
    }
    if let Some(time) = stats.duration {
        let (half, most) = (output::duration(time.p50), output::duration(time.p95));
        println!("half of them took up to {half}, and 95% up to {most}");
    }
    if let Some(used) = usage(&stats.usage) {
        println!("the calls to models used {used}");
    }
    print!("\n{}", table(&stats.tasks));
    Ok(())
}

/// The project with runs of the flow, when there is only one.
fn project_of(store: &Store, flow: &str) -> Result<String> {
    let mut projects = store.projects_of(flow)?;
    match projects.len() {
        0 => Err(format!("the store has no runs of the flow {flow}").into()),
        1 => Ok(projects.remove(0)),
        _ => Err(format!(
            "several projects have a flow {flow}, choose one with --project: {}",
            projects.join(", ")
        )
        .into()),
    }
}

fn summary(stats: &FlowStats) -> String {
    let counts = [
        (stats.succeeded, "succeeded"),
        (stats.failed, "failed"),
        (stats.cancelled, "cancelled"),
        (stats.unfinished, "not finished, which are left out"),
    ];
    let mut text = plural(usize::try_from(stats.runs).unwrap_or(0), "run", "runs");
    for (count, what) in counts.iter().filter(|(count, _)| *count > 0) {
        text += &format!(", {count} {what}");
    }
    text
}

fn usage(usage: &UsageStats) -> Option<String> {
    let tokens = usage.input_tokens + usage.output_tokens;
    let cost = usage
        .cost
        .map(|cost| format!(" and cost {}", output::cost(cost)));
    (tokens > 0).then(|| format!("{tokens} tokens{}", cost.unwrap_or_default()))
}

const HEADERS: [&str; 14] = [
    "TASK",
    "OK",
    "FAILED",
    "SKIPPED",
    "CANCELLED",
    "CACHED",
    "RETRIES",
    "REJECTED",
    "RECOVERED",
    "P50",
    "P95",
    "CRITICAL",
    "TOKENS",
    "COST",
];

/// One row per task, without the columns that no task has anything for.
fn table(tasks: &[TaskStats]) -> String {
    let rows: Vec<_> = tasks.iter().map(row).collect();
    let used = |column: &usize| rows.iter().any(|row| row[*column].is_some());
    let columns: Vec<usize> = (0..HEADERS.len()).filter(used).collect();
    let headers: Vec<&str> = columns.iter().map(|&column| HEADERS[column]).collect();
    let cells: Vec<Vec<String>> = rows
        .iter()
        .map(|row| {
            let cells = columns.iter().map(|&column| row[column].clone());
            cells.map(output::or_dash).collect()
        })
        .collect();
    output::table(&headers, &cells)
}

/// What each of the headers says of a task, nothing for a count of zero.
fn row(task: &TaskStats) -> [Option<String>; HEADERS.len()] {
    let count = |n: u32| (n > 0).then(|| n.to_string());
    let tokens = task.usage.input_tokens + task.usage.output_tokens;
    [
        Some(task.task.clone()),
        Some(task.succeeded.to_string()),
        count(task.failed),
        count(task.skipped),
        count(task.cancelled),
        count(task.cached),
        count(task.retries),
        count(task.rejected),
        count(task.recovered),
        task.duration.map(|time| output::duration(time.p50)),
        task.duration.map(|time| output::duration(time.p95)),
        Some(format!("{:.0}%", task.critical * 100.0)),
        (tokens > 0).then(|| tokens.to_string()),
        task.usage.cost.map(output::cost),
    ]
}
