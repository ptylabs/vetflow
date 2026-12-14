//! A long-lived process that starts flows on their schedules and continues
//! runs left unfinished, by itself or by any other process.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::engine::Shutdown;
use crate::store::{Fired, Occurrence, now_ms};
use crate::{Engine, Error, Flow, RunReport, Schedule, Store};

/// Runs registered flows on their schedules.
///
/// ```no_run
/// use vetflow_core::{CancellationToken, Daemon, Engine, Flow, Schedule, Task, default_store};
///
/// # async fn demo() -> Result<(), vetflow_core::Error> {
/// let flow = Flow::new("report").task(Task::new("build", |_| async { Ok(1.into()) }));
/// let nightly = Schedule::cron("0 3 * * *", "Europe/Madrid")?;
/// Daemon::new(Engine::new(default_store()?))
///     .flow(flow, [nightly])
///     .run(CancellationToken::new())
///     .await
/// # }
/// ```
pub struct Daemon {
    engine: Engine,
    flows: Vec<(Arc<Flow>, Vec<Schedule>)>,
    tick: Duration,
    grace: Duration,
    max_runs: Option<usize>,
}

impl Daemon {
    pub fn new(engine: Engine) -> Self {
        Self {
            engine,
            flows: Vec::new(),
            tick: Duration::from_secs(1),
            grace: Duration::from_secs(10),
            max_runs: None,
        }
    }

    /// Registers a flow with the schedules that start it. A flow without
    /// schedules is still continued when one of its runs is left unfinished.
    pub fn flow(mut self, flow: Flow, schedules: impl IntoIterator<Item = Schedule>) -> Self {
        self.flows
            .push((Arc::new(flow), schedules.into_iter().collect()));
        self
    }

    /// How often the store is checked for due schedules and free runs.
    pub fn tick(mut self, tick: Duration) -> Self {
        self.tick = tick;
        self
    }

    /// How long running tasks may take to finish after a shutdown is
    /// requested. Those still running afterwards are stopped and run again
    /// when the run is continued.
    pub fn grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// How many runs this daemon executes at the same time, all flows
    /// together. Other free runs wait until one of them stops. There is no
    /// limit by default.
    pub fn max_runs(mut self, max_runs: usize) -> Self {
        self.max_runs = Some(max_runs);
        self
    }

    /// Works until `shutdown` is cancelled, then waits for its runs to stop
    /// and leaves the unfinished ones free for the next process.
    ///
    /// A schedule that came due while no daemon was running starts one run
    /// as soon as the daemon starts, however many times it was missed, unless
    /// its [`Overlap`](crate::Overlap) says otherwise.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), Error> {
        let mut store = Store::open(&self.engine.store_path)?;
        let mut flows = BTreeMap::new();
        for (flow, schedules) in &self.flows {
            flow.plan()?;
            let key = (flow.project.clone(), flow.name.clone());
            if flows.insert(key, Arc::clone(flow)).is_some() {
                return Err(Error::InvalidFlow(format!(
                    "{} of project {} is registered twice",
                    flow.name, flow.project
                )));
            }
            let now = Timestamp::now();
            let mut due = Vec::new();
            for schedule in schedules {
                let name = trigger_name(schedule);
                if due.iter().any(|(n, _)| *n == name) {
                    return Err(Error::InvalidSchedule(format!(
                        "{} is given twice to {}",
                        schedule.name(),
                        flow.name
                    )));
                }
                if let Some(next) = schedule.next_after(now) {
                    due.push((name, next.as_millisecond()));
                }
            }
            store.sync_triggers(&flow.project, &flow.name, &due)?;
        }
        let projects: BTreeSet<String> = flows.keys().map(|(project, _)| project.clone()).collect();
        let names: Vec<String> = flows
            .keys()
            .map(|(project, flow)| format!("{project}/{flow}"))
            .collect();
        tracing::info!(flows = ?names, "daemon started");

        let stop = Shutdown {
            token: shutdown.clone(),
            grace: self.grace,
        };
        let mut running: JoinSet<(String, Result<RunReport, Error>)> = JoinSet::new();
        // Runs executing here, and runs this daemon could not continue. The
        // latter are not tried again until it restarts.
        let mut mine = HashSet::new();
        let mut broken = HashSet::new();
        while !shutdown.is_cancelled() {
            self.fire_due(&mut store)?;
            for (project, run_id, flow) in free_runs(&store, &projects)? {
                if self.max_runs.is_some_and(|max| mine.len() >= max) {
                    break;
                }
                if mine.contains(&run_id) || broken.contains(&run_id) {
                    continue;
                }
                // A run of a flow this daemon does not have, from the same
                // project, is left for a process that has it.
                let Some(flow) = flows.get(&(project, flow)) else {
                    continue;
                };
                let (engine, flow, stop) = (self.engine.clone(), Arc::clone(flow), stop.clone());
                mine.insert(run_id.clone());
                tracing::info!(run = %run_id, flow = %flow.name, "executing run");
                running.spawn(async move {
                    let result = engine.resume_until(&flow, &run_id, stop).await;
                    (run_id, result)
                });
            }
            let wait = self.wait(&store)?;
            tokio::select! {
                () = shutdown.cancelled() => {}
                Some(done) = running.join_next() => {
                    finished(done, &mut mine, &mut broken);
                }
                () = tokio::time::sleep(wait) => {}
            }
        }
        tracing::info!(runs = running.len(), "daemon stopping");
        while let Some(done) = running.join_next().await {
            finished(done, &mut mine, &mut broken);
        }
        Ok(())
    }

    /// Fires every schedule that is due. Each one starts a run, or skips or
    /// holds back its occurrence when the flow still has an unfinished run.
    fn fire_due(&self, store: &mut Store) -> Result<(), Error> {
        let now = Timestamp::now();
        for (flow, schedules) in &self.flows {
            for schedule in schedules {
                let name = trigger_name(schedule);
                let Some(due) = store.trigger_due(&flow.project, &flow.name, &name)? else {
                    continue;
                };
                if due > now.as_millisecond() {
                    continue;
                }
                let next = schedule.next_after(now).map(|t| t.as_millisecond());
                let fired = store.fire_trigger(&Occurrence {
                    project: &flow.project,
                    flow: &flow.name,
                    name: &name,
                    due,
                    next,
                    params: schedule.run_params(),
                    overlap: schedule.overlap(),
                })?;
                match fired {
                    Fired::Started(run_id) => {
                        tracing::info!(run = %run_id, flow = %flow.name, schedule = schedule.name(), "schedule fired");
                    }
                    Fired::Skipped => {
                        tracing::info!(flow = %flow.name, schedule = schedule.name(), "schedule skipped, the flow has an unfinished run");
                    }
                    Fired::Waiting => {
                        tracing::debug!(flow = %flow.name, schedule = schedule.name(), "schedule waits for the unfinished run");
                    }
                    Fired::Taken => {}
                }
            }
        }
        Ok(())
    }

    /// Until the next due schedule, at most one tick. A schedule still due
    /// at this point waits for an unfinished run, so it is checked again on
    /// the next tick instead of at once.
    fn wait(&self, store: &Store) -> Result<Duration, Error> {
        let mut wait = self.tick;
        for (flow, schedules) in &self.flows {
            for schedule in schedules {
                if let Some(due) =
                    store.trigger_due(&flow.project, &flow.name, &trigger_name(schedule))?
                {
                    let ms = due.saturating_sub(now_ms());
                    if ms > 0 {
                        wait = wait.min(Duration::from_millis(ms.unsigned_abs()));
                    }
                }
            }
        }
        Ok(wait)
    }
}

/// Unfinished runs nobody is executing in any of `projects`, as project,
/// run id and flow.
fn free_runs(
    store: &Store,
    projects: &BTreeSet<String>,
) -> Result<Vec<(String, String, String)>, Error> {
    let mut runs = Vec::new();
    for project in projects {
        for (run_id, flow) in store.free_runs(project)? {
            runs.push((project.clone(), run_id, flow));
        }
    }
    Ok(runs)
}

/// Key of a schedule in the store. The parameters are part of it, so one
/// flow can have the same cron twice with different parameters.
fn trigger_name(schedule: &Schedule) -> String {
    format!("{} {}", schedule.name(), schedule.run_params())
}

fn finished(
    done: Result<(String, Result<RunReport, Error>), tokio::task::JoinError>,
    mine: &mut HashSet<String>,
    broken: &mut HashSet<String>,
) {
    let (run_id, result) = match done {
        Ok(done) => done,
        Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
        Err(err) => {
            tracing::error!(error = %err, "run task aborted");
            return;
        }
    };
    mine.remove(&run_id);
    match result {
        Ok(report) => tracing::info!(run = %run_id, state = %report.state, "run stopped"),
        // Someone else has it now. It can be continued later.
        Err(err @ (Error::RunBusy(_) | Error::LeaseLost(_))) => {
            tracing::warn!(run = %run_id, error = %err, "run taken by another process");
        }
        Err(err) => {
            tracing::error!(run = %run_id, error = %err, "cannot continue run");
            broken.insert(run_id);
        }
    }
}
