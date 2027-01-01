//! A long-lived process that starts flows on schedule and continues unfinished runs.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use jiff::Timestamp;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::engine::Shutdown;
use crate::files::Watch;
use crate::hooks;
use crate::metrics::{self, Metrics};
use crate::store::{Arrived, Fired, Occurrence, Trigger, now_ms};
use crate::workers::Present;
use crate::{Engine, Error, Flow, RunReport, Schedule, Store, Workers};

/// How long the store says that a daemon has its flows after it last said so.
const SERVING: Duration = Duration::from_secs(60);

/// How many runs a schedule starts at each look at the store at most, so that a
/// burst of events does not keep the daemon from anything else.
const AT_ONCE: usize = 100;

/// Runs registered flows on their schedules, and those asked for by hand with
/// [`Store::start`].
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
    metrics: Option<SocketAddr>,
}

impl Daemon {
    pub fn new(engine: Engine) -> Self {
        Self {
            engine,
            flows: Vec::new(),
            tick: Duration::from_secs(1),
            grace: Duration::from_secs(10),
            max_runs: None,
            metrics: None,
        }
    }

    /// Registers a flow with its schedules. Unfinished runs of a flow with no
    /// schedules are still continued.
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

    /// How long running tasks may take to finish after shutdown before they are stopped.
    pub fn grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// How many runs execute at once across all flows. Unlimited by default.
    pub fn max_runs(mut self, max_runs: usize) -> Self {
        self.max_runs = Some(max_runs);
        self
    }

    /// Serves metrics of its flows for Prometheus at `http://<address>/metrics`,
    /// with the names of flows and tasks and no content. Anyone who reaches the
    /// address can read them, so keep it in `127.0.0.1` unless the network is yours.
    pub fn metrics(mut self, address: SocketAddr) -> Self {
        self.metrics = Some(address);
        self
    }

    /// Lets other machines run the tasks declared with [`Task::on`](crate::Task::on).
    pub fn workers(mut self, workers: Workers) -> Self {
        self.engine.workers = Some(workers);
        self
    }

    /// Works until `shutdown` fires. A schedule missed while no daemon ran starts
    /// one run at startup, unless its [`Overlap`](crate::Overlap) says otherwise.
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
                if let Some(why) = schedule.unfit(&flow.project, &flow.name) {
                    return Err(Error::InvalidSchedule(why));
                }
                let name = store.trigger_name(schedule)?;
                if due.iter().any(|trigger: &Trigger<'_>| trigger.name == name) {
                    return Err(Error::InvalidSchedule(format!(
                        "{} is given twice to {}",
                        schedule.name(),
                        flow.name
                    )));
                }
                let files = match schedule.watched() {
                    Some(watched) => store.files(&watched.pattern)?,
                    None => Vec::new(),
                };
                due.push(Trigger {
                    name,
                    title: schedule.name(),
                    next: schedule.first(now),
                    waits: schedule.anchor(&flow.project, &flow.name).is_some(),
                    ends: &schedule.ends,
                    files: files.into_iter().map(|file| file.mark).collect(),
                });
            }
            store.sync_triggers(&flow.project, &flow.name, &due)?;
        }
        let projects: BTreeSet<String> = flows.keys().map(|(project, _)| project.clone()).collect();
        let names: Vec<String> = flows
            .keys()
            .map(|(project, flow)| format!("{project}/{flow}"))
            .collect();
        tracing::info!(flows = ?names, "daemon started");
        if let Some(address) = self.metrics {
            let listener = metrics::listen(address).await?;
            let watched = Store::open(&self.engine.store_path)?;
            let metrics = Metrics::new(watched, flows.keys().cloned().collect())?;
            tracing::info!("metrics at http://{address}/metrics");
            tokio::spawn(metrics.serve(listener, shutdown.clone()));
        }
        // Workers stay until the last run is over, since it may have a task there.
        let runs_are_over = CancellationToken::new();
        let _over = runs_are_over.clone().drop_guard();
        if let Some(workers) = &self.engine.workers {
            let listener = workers.listen().await?;
            tracing::info!("waits for workers at {}", workers.address());
            tokio::spawn(workers.clone().welcome(listener, runs_are_over));
        }

        let stop = Shutdown {
            token: shutdown.clone(),
            grace: self.grace,
        };
        let mut work = Work {
            store,
            projects,
            stop,
            running: JoinSet::new(),
            mine: HashSet::new(),
            stuck: HashMap::new(),
            watches: Watches::new(),
            owner: ulid::Ulid::generate().to_string(),
            // A daemon that looks at the store less often also says it less often.
            serving: SERVING.max(self.tick * 3),
            announced: None,
            present: None,
            looked_for_late: None,
            telling: JoinSet::new(),
        };
        while !shutdown.is_cancelled() {
            let wait = match self.look(&mut work, &flows) {
                // The disk was too slow, somebody wrote for too long or the server of
                // the store is restarting, which passes.
                Err(Error::Store(err)) if err.is_busy() => {
                    tracing::warn!(error = %err, "store busy, the daemon goes on later");
                    self.tick
                }
                wait => wait?,
            };
            tokio::select! {
                () = shutdown.cancelled() => {}
                Some(done) = work.running.join_next() => {
                    finished(done, &mut work.mine, &mut work.stuck);
                }
                () = tokio::time::sleep(wait) => {}
            }
        }
        tracing::info!(runs = work.running.len(), "daemon stopping");
        work.store.stop_serving(&work.owner)?;
        while let Some(done) = work.running.join_next().await {
            finished(done, &mut work.mine, &mut work.stuck);
        }
        work.tell_stuck();
        while work.telling.join_next().await.is_some() {}
        if let Some(workers) = &self.engine.workers {
            let address = workers.address();
            work.store.has_workers(address, &[], work.serving)?;
        }
        Ok(())
    }

    /// Looks at the store once, starts what is due, and says how long to wait until the
    /// next time.
    fn look(
        &self,
        work: &mut Work,
        flows: &BTreeMap<(String, String), Arc<Flow>>,
    ) -> Result<Duration, Error> {
        if work
            .announced
            .is_none_or(|at| at.elapsed() >= work.serving / 3)
        {
            let served = flows.keys().map(|(p, f)| (p.as_str(), f.as_str()));
            work.store.serve_flows(&work.owner, served, work.serving)?;
            work.announced = Some(Instant::now());
            // Said again below.
            work.present = None;
        }
        if let Some(workers) = &self.engine.workers {
            let now = Some(workers.present());
            if work.present != now {
                let list = now.as_deref().unwrap_or_default();
                let address = workers.address();
                work.store.has_workers(address, list, work.serving)?;
                work.present = now;
            }
        }
        self.fire_due(&mut work.store, &mut work.watches)?;
        self.look_for_late(work)?;
        work.tell_stuck();
        work.store.free_the_dead()?;
        for (project, run_id, flow) in free_runs(&work.store, &work.projects)? {
            if self.max_runs.is_some_and(|max| work.mine.len() >= max) {
                break;
            }
            if work.mine.contains(&run_id) {
                continue;
            }
            // A run of a flow this daemon lacks is left for a process that has it.
            let Some(flow) = flows.get(&(project, flow)) else {
                continue;
            };
            let asked = work.store.newest_request(&run_id)?;
            // One that is stuck is tried again when someone asks for something new.
            if work
                .stuck
                .get(&run_id)
                .is_some_and(|was| asked <= was.asked)
            {
                continue;
            }
            work.stuck.remove(&run_id);
            let engine = self.engine.clone();
            let (flow, stop) = (Arc::clone(flow), work.stop.clone());
            work.mine.insert(run_id.clone());
            tracing::info!(run = %run_id, flow = %flow.name, "executing run");
            work.running.spawn(async move {
                let result = engine.resume_until(&flow, &run_id, stop).await;
                Ended {
                    run_id,
                    asked,
                    result,
                }
            });
        }
        self.wait(&mut work.store)
    }

    /// Calls the hooks of the flows that became late, or that no longer are.
    fn look_for_late(&self, work: &mut Work) -> Result<(), Error> {
        while work.telling.try_join_next().is_some() {}
        let last = work.looked_for_late;
        let every = self
            .flows
            .iter()
            .filter_map(|(flow, _)| flow.looks_for_late());
        let is_time = match (last, every.min()) {
            // The first time also forgets what flows no longer declare.
            (None, _) => true,
            (Some(last), Some(every)) => last.elapsed() >= every,
            (Some(_), None) => false,
        };
        if !is_time {
            return Ok(());
        }
        for (flow, _) in &self.flows {
            for late in work.store.news_of_late(flow)? {
                match late.is_over {
                    true => tracing::info!(flow = %flow.name, "{late}"),
                    false => tracing::warn!(flow = %flow.name, "{late}"),
                }
                if flow.on_late.is_none() {
                    continue;
                }
                let flow = Arc::clone(flow);
                work.telling.spawn(async move {
                    if let Some(hook) = &flow.on_late {
                        hooks::call(hook, &flow.name, late.run_id.clone(), late).await;
                    }
                });
            }
        }
        work.looked_for_late = Some(Instant::now());
        Ok(())
    }

    fn fire_due(&self, store: &mut Store, watches: &mut Watches) -> Result<(), Error> {
        let now = Timestamp::now();
        for (flow, schedules) in &self.flows {
            for schedule in schedules {
                // Several events may have arrived since the last look.
                for _ in 0..AT_ONCE {
                    if !fire(store, watches, flow, schedule, now)? {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// Time until the next due schedule, at most one tick. One still due is
    /// waiting for an unfinished run, so it is checked again on the next tick.
    fn wait(&self, store: &mut Store) -> Result<Duration, Error> {
        let mut wait = self.tick;
        for (flow, schedules) in &self.flows {
            for schedule in schedules.iter().filter(|s| s.has_times()) {
                let name = store.trigger_name(schedule)?;
                if let Some(due) = due(store, flow, schedule, &name, Timestamp::now())? {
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

/// What a daemon has at hand while it works.
struct Work {
    store: Store,
    projects: BTreeSet<String>,
    stop: Shutdown,
    running: JoinSet<Ended>,
    /// The runs executing here.
    mine: HashSet<String>,
    /// The runs that could not be continued, which wait until someone asks for something
    /// or the daemon restarts.
    stuck: HashMap<String, Stuck>,
    watches: Watches,
    owner: String,
    /// How long what the daemon says of itself counts.
    serving: Duration,
    announced: Option<Instant>,
    /// The workers that the store was last told of.
    present: Option<Vec<Present>>,
    /// When it last looked for what is late.
    looked_for_late: Option<Instant>,
    /// The hooks that tell about it.
    telling: JoinSet<()>,
}

/// A run that is no longer executing here.
struct Ended {
    run_id: String,
    /// The newest request that nobody had applied when it began.
    asked: i64,
    result: Result<RunReport, Error>,
}

struct Stuck {
    why: String,
    asked: i64,
    /// Whether the store says it, which may not work at first, as with a full disk.
    is_told: bool,
}

impl Work {
    /// Writes in the store which runs are stuck, or ends them when someone wants that.
    fn tell_stuck(&mut self) {
        for (run_id, stuck) in self.stuck.iter_mut().filter(|(_, stuck)| !stuck.is_told) {
            let told = match self.store.cancel_stuck(run_id) {
                Ok(false) => self.store.mark_stuck(run_id, &stuck.why),
                cancelled => cancelled,
            };
            match told {
                Ok(told) => stuck.is_told = told,
                Err(err) => {
                    tracing::debug!(run = %run_id, error = %err, "cannot store that a run is stuck yet");
                }
            }
        }
    }
}

/// What the daemon remembers of the files that schedules watch, by project, flow and
/// trigger.
type Watches = HashMap<[String; 3], Watch>;

/// Fires a schedule if there is something to start a run for, and says whether
/// there may be more.
fn fire(
    store: &mut Store,
    watches: &mut Watches,
    flow: &Flow,
    schedule: &Schedule,
    now: Timestamp,
) -> Result<bool, Error> {
    let name = store.trigger_name(schedule)?;
    let trigger = [flow.project.as_str(), flow.name.as_str(), &name];
    let (settled, present): (Vec<String>, Vec<String>);
    let (arrived, params) = if let Some(event) = schedule.event() {
        let Some(event) = store.next_event(trigger, event)? else {
            return Ok(false);
        };
        let (seq, at) = (event.seq, event.at);
        let params = schedule.run_params_with("event", event.data);
        (Arrived::Event { seq, at }, params)
    } else if let Some(watched) = schedule.watched() {
        let watch = watches.entry(trigger.map(String::from)).or_default();
        let found = store.files(&watched.pattern)?;
        if watch.is_quiet(&found) {
            return Ok(false);
        }
        present = found.iter().map(|file| file.mark.clone()).collect();
        let got = store.seen_files(trigger)?;
        let Some(ready) = watch.look(found, &got, watched.settle, Instant::now()) else {
            return Ok(false);
        };
        settled = ready.marks;
        let params = schedule.run_params_with("files", ready.paths.into());
        let arrived = Arrived::Files {
            settled: &settled,
            present: &present,
            at: now.as_millisecond(),
        };
        (arrived, params)
    } else {
        let due = due(store, flow, schedule, &name, now)?;
        let Some(due) = due.filter(|due| *due <= now.as_millisecond()) else {
            return Ok(false);
        };
        let after = store.after_runs(&flow.project, &flow.name, &name)?;
        let params = match Timestamp::from_millisecond(due) {
            Ok(at) => schedule.run_params_at(at, &after),
            Err(_) => schedule.run_params().clone(),
        };
        (Arrived::Due(due), params)
    };
    let anchor = schedule.anchor(&flow.project, &flow.name);
    let cause = format!("{} {}", schedule.name(), schedule.run_params());
    let fired = store.fire_trigger(&Occurrence {
        project: &flow.project,
        flow: &flow.name,
        name: &name,
        cause: &cause,
        arrived,
        next: schedule.following(now),
        params: &params,
        overlap: schedule.overlap(),
        ends: &schedule.ends,
        forgets_runs: anchor.is_some_and(|anchor| !anchor.queues),
    })?;
    match &fired {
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
    Ok(matches!(fired, Fired::Started(_) | Fired::Skipped))
}

/// As project, run id and flow.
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

/// When the trigger of a schedule fires, `None` once it ended or while it waits
/// for runs of another flow.
fn due(
    store: &mut Store,
    flow: &Flow,
    schedule: &Schedule,
    name: &str,
    now: Timestamp,
) -> Result<Option<i64>, Error> {
    let trigger = [flow.project.as_str(), flow.name.as_str(), name];
    let anchor = schedule.anchor(&flow.project, &flow.name);
    store.trigger_due(
        trigger,
        schedule.first(now),
        anchor.as_ref(),
        &schedule.ends,
    )
}

fn finished(
    done: Result<Ended, tokio::task::JoinError>,
    mine: &mut HashSet<String>,
    stuck: &mut HashMap<String, Stuck>,
) {
    let Ended {
        run_id,
        asked,
        result,
    } = match done {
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
        // The disk was too slow or somebody wrote for too long, which passes.
        Err(Error::Store(err)) if err.is_busy() => {
            tracing::warn!(run = %run_id, error = %err, "store busy, the run goes on later");
        }
        Err(err) => {
            tracing::error!(run = %run_id, error = %err, "cannot continue run");
            let stuck_now = Stuck {
                why: err.to_string(),
                asked,
                is_told: false,
            };
            stuck.insert(run_id, stuck_now);
        }
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::ffi;

    use super::*;

    /// The runs that are stuck after one ends with an error of SQLite.
    fn stuck_after(code: std::ffi::c_int) -> usize {
        let err = rusqlite::Error::SqliteFailure(ffi::Error::new(code), None);
        let err = crate::sql::Failure::from(err);
        let mut stuck = HashMap::new();
        let done = Ended {
            run_id: "run".into(),
            asked: 0,
            result: Err(err.into()),
        };
        finished(Ok(done), &mut HashSet::new(), &mut stuck);
        stuck.len()
    }

    #[test]
    fn a_run_is_stuck_when_its_store_is_broken_and_not_when_it_is_busy() {
        assert_eq!(stuck_after(ffi::SQLITE_BUSY), 0);
        assert_eq!(stuck_after(ffi::SQLITE_CORRUPT), 1);
    }
}
