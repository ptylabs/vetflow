//! `vetflow watch`: follows a run live until it ends, drawing a line per task
//! in a terminal and printing each change as a line otherwise.

use std::collections::{HashMap, HashSet};
use std::thread::sleep;
use std::time::Duration;

use console::{Term, style};
use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, ProgressStyle};
use vetflow_core::{RunFilter, RunInfo, RunState, Store, TaskState};

use crate::view::{self, TaskRow};
use crate::{Result, now_ms, output};

const POLL: Duration = Duration::from_millis(100);
const SPINNER: &[&str] = &["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏", "✔"];

/// Follows `run`, or the newest run of the store when it is `None`.
pub fn watch(store: &Store, run: Option<&str>, json: bool) -> Result {
    let run_id = match run {
        Some(run) => store.resolve_run(run)?,
        None => {
            store
                .runs(1, RunFilter::default())?
                .pop()
                .ok_or("this store has no runs yet")?
                .id
        }
    };
    let info = store.run_info(&run_id)?;
    // The same test indicatif uses to decide whether to draw, which also
    // treats `TERM=dumb` or no `TERM` as not a terminal.
    let state = if !json && Term::stdout().is_term() {
        live(store, &run_id, &info)?
    } else {
        stream(store, &run_id, json)?
    };
    if state == RunState::Succeeded {
        Ok(())
    } else {
        Err(format!("run {run_id} {state}").into())
    }
}

/// The run state once it is final or waits for a person, `None` while the
/// run goes on.
fn finished(store: &Store, run_id: &str) -> Result<Option<RunState>> {
    Ok(store
        .run_state(run_id)?
        .filter(|s| s.is_terminal() || *s == RunState::Waiting))
}

fn live(store: &Store, run_id: &str, info: &RunInfo) -> Result<RunState> {
    let lines = MultiProgress::with_draw_target(ProgressDrawTarget::stdout());
    let header = lines.add(ProgressBar::new_spinner());
    header.set_style(spinning(""));
    header.enable_steady_tick(POLL);
    let mut bars: HashMap<String, ProgressBar> = HashMap::new();
    loop {
        // Read the final state before the history, so the last drawing
        // already includes every transition that led to it.
        let done = finished(store, run_id)?;
        let history = store.history(run_id)?;
        let now = now_ms();
        let run = view::run(&history, now);
        header.set_message(format!(
            "{}  {}  {}  {}  {}",
            style(short(run_id)).dim(),
            info.project,
            style(&info.flow).bold(),
            view::run_state(run.state, run.tolerated_failures),
            output::or_dash(run.duration_ms.map(output::duration)),
        ));
        let tasks = view::fold(view::tasks(&history, now));
        let width = tasks
            .iter()
            .map(|t| t.task.chars().count())
            .max()
            .unwrap_or(0);
        let listed: HashSet<&str> = tasks.iter().map(|t| t.task.as_str()).collect();
        bars.retain(|task, bar| {
            let keep = listed.contains(task.as_str());
            if !keep {
                lines.remove(bar);
            }
            keep
        });
        // Instances appear while the run goes on, each after the one before.
        let mut above = header.clone();
        for task in &tasks {
            let bar = bars.entry(task.task.clone()).or_insert_with(|| {
                let bar = lines.insert_after(&above, ProgressBar::new_spinner());
                bar.enable_steady_tick(POLL);
                bar
            });
            draw(bar, task, width);
            above = bar.clone();
        }
        if let Some(state) = done {
            for bar in bars.values() {
                bar.disable_steady_tick();
                bar.tick();
                bar.abandon();
            }
            header.set_style(still("", symbol(state)));
            header.abandon();
            return Ok(state);
        }
        sleep(POLL);
    }
}

/// Sets the line of a task: a spinner while it runs, a mark otherwise.
fn draw(bar: &ProgressBar, task: &TaskRow, width: usize) {
    let state = task.state.parse::<TaskState>().ok();
    // `cancelled`, the longest state, has 9 characters.
    let mut text = format!("{:<width$}  {:<9}", task.task, task.state);
    if let Some(ms) = task.attempt_ms {
        text.push_str(&format!("  {}", output::duration(ms)));
    }
    if let Some(instances) = task.instances {
        text.push_str(&format!("  {} of {}", instances.succeeded, instances.total));
    }
    if task.attempt > 1 {
        text.push_str(&format!("  attempt {}", task.attempt));
    }
    match state {
        Some(TaskState::Running) => bar.set_style(spinning(INDENT)),
        Some(TaskState::Done | TaskState::Verified) => {
            bar.set_style(still(INDENT, style("✔").green().to_string()));
        }
        Some(TaskState::Failed) => bar.set_style(still(INDENT, style("✖").red().to_string())),
        Some(TaskState::Waiting) => bar.set_style(still(INDENT, style("?").cyan().to_string())),
        Some(TaskState::Skipped | TaskState::Cancelled) => {
            bar.set_style(still(INDENT, style("-").yellow().to_string()));
        }
        Some(TaskState::Pending) | None => {
            bar.set_style(still(INDENT, style("·").dim().to_string()));
            text = style(text).dim().to_string();
        }
    }
    bar.set_message(text.trim_end().to_string());
}

const INDENT: &str = "  ";

fn spinning(indent: &str) -> ProgressStyle {
    ProgressStyle::with_template(&format!("{indent}{{spinner:.cyan}} {{msg}}"))
        .expect("the template is valid")
        .tick_strings(SPINNER)
}

/// A line with a fixed `mark` in place of the spinner.
fn still(indent: &str, mark: String) -> ProgressStyle {
    // Braces in the mark would be read as template fields.
    let mark = mark.replace('{', "{{").replace('}', "}}");
    ProgressStyle::with_template(&format!("{indent}{mark} {{msg}}")).expect("the template is valid")
}

fn symbol(state: RunState) -> String {
    match state {
        RunState::Succeeded => style("✔").green().to_string(),
        RunState::Failed => style("✖").red().to_string(),
        RunState::Waiting => style("?").cyan().to_string(),
        _ => style("-").yellow().to_string(),
    }
}

fn stream(store: &Store, run_id: &str, json: bool) -> Result<RunState> {
    let mut seen = i64::MIN;
    loop {
        let done = finished(store, run_id)?;
        for entry in store.history(run_id)? {
            if entry.seq <= seen {
                continue;
            }
            seen = entry.seq;
            if json {
                println!("{}", serde_json::to_string(&entry)?);
                continue;
            }
            let what = match &entry.task {
                Some(task) => format!("{task}  {}  attempt {}", entry.state, entry.attempt),
                None => format!("run  {}", entry.state),
            };
            match &entry.reason {
                Some(reason) => println!("{}  {what}  {reason}", output::time(entry.at)),
                None => println!("{}  {what}", output::time(entry.at)),
            }
        }
        if let Some(state) = done {
            return Ok(state);
        }
        sleep(POLL);
    }
}

/// The first 12 characters of a run id, enough to tell runs apart.
fn short(run_id: &str) -> &str {
    run_id.get(..12).unwrap_or(run_id)
}
