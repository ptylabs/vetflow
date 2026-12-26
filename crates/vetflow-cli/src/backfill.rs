//! `vetflow backfill`: one run per interval of a range, executed by the process
//! that serves the flow. This command only starts them, a few at a time, and
//! waits for them.

use std::collections::VecDeque;
use std::thread::sleep;
use std::time::Duration;

use vetflow_core::{Backfill, Covered, RunState, Store};

use crate::{Result, plural, run};

const POLL: Duration = Duration::from_millis(200);

pub fn backfill(
    store: &mut Store,
    project: &str,
    flow: &str,
    backfill: &Backfill,
    parallel: usize,
    json: bool,
) -> Result {
    let mut intervals = store.covered(project, flow, backfill)?;
    let mut left: VecDeque<usize> = (0..intervals.len())
        .filter(|&i| !intervals[i].is_done())
        .collect();
    let done_before = intervals.len() - left.len();
    if !json && done_before > 0 {
        println!(
            "{} already done",
            plural(done_before, "interval was", "intervals were")
        );
    }
    let mut running: Vec<usize> = Vec::new();
    let mut unsuccessful = 0;
    while !left.is_empty() || !running.is_empty() {
        while running.len() < parallel.max(1)
            && let Some(i) = left.pop_front()
        {
            if intervals[i].unfinished().is_none() {
                let params = &intervals[i].interval.params;
                let run_id = run::create(store, project, flow, params, true)?;
                intervals[i].run = Some((run_id, RunState::Running));
            }
            running.push(i);
        }
        let mut still = Vec::new();
        for i in running {
            let Covered { interval, run, .. } = &mut intervals[i];
            let Some((run_id, state)) = run else {
                continue;
            };
            *state = store.run_state(run_id)?.unwrap_or(*state);
            // One that waits for a person would hold the others for days.
            if !state.is_terminal() && *state != RunState::Waiting {
                still.push(i);
                continue;
            }
            unsuccessful += usize::from(*state != RunState::Succeeded);
            if !json {
                println!("{}  {state}  run {run_id}", interval.start);
            }
        }
        running = still;
        if !running.is_empty() {
            sleep(POLL);
        }
    }
    if json {
        let rows: Vec<_> = intervals.iter().map(row).collect();
        println!("{}", serde_json::to_string_pretty(&rows)?);
    }
    if unsuccessful > 0 {
        return Err(format!(
            "{} did not succeed, and the same command tries them again",
            plural(unsuccessful, "interval", "intervals")
        )
        .into());
    }
    Ok(())
}

fn row(covered: &Covered) -> serde_json::Value {
    let (run, state) = covered.run.clone().unzip();
    serde_json::json!({
        "interval_start": covered.interval.start,
        "interval_end": covered.interval.end,
        "run": run,
        "state": state,
    })
}
