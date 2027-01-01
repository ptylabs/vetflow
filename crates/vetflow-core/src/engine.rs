//! Executes a flow and resumes interrupted runs.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "telemetry")]
use crate::Collector;
use crate::asks::ASK_TIMEOUT;
use crate::budget::{
    Account, Accounts, AttemptUse, Declared, INTERRUPTED, KILLED, Spent, is_interruption,
};
use crate::channel::RunKey;
use crate::events::Heard;
use crate::flow::{Inner, Planned};
use crate::flow::{Plan, Retry, RunIf, TaskCtx, TaskError, is_instance, panic_message};
use crate::hooks;
use crate::journal::{Journal, SaveStep};
use crate::logs::{LogLine, Logger};
use crate::preview::{Gate, MadeCall, Preview, PreviewedCall, Previewing};
use crate::replay::{CACHE_HIT, Replaying, declared};
use crate::secret::{redact_text, redact_value};
use crate::spawn::{Request, too_many};
use crate::store::{
    Actor, Control, ControlRequest, MAX_NESTING, Transition, millis, now_ms, too_deep,
};
use crate::trial::Trying;
use crate::verify::NewVerdict;
use crate::wake::{Doorbell, rung};
use crate::workers::{Placed, WantedTask, freed};
use crate::{
    Budget, BudgetEntry, EarlierRuns, Error, Flow, HistoryEntry, Map, OnReject, Replay, RunState,
    Secret, SecretRef, Spawner, Store, Task, TaskState, Turns, Verdict, VerifyCtx, WaitFor,
    WaitUntil, Workers,
};

const SCHEDULER: Actor<'static> = Actor::named("scheduler");
/// The retry policy, after an error.
const POLICY: Actor<'static> = Actor::named("policy");
/// Who a row copied into a replay is by when a person made it in the old run.
const REPLAY: Actor<'static> = Actor::named("replay");
/// The reject policy, after a verifier rejected an output.
const VERIFIER: Actor<'static> = Actor::named("verifier");
/// The actor of an attempt that runs on another machine is this and the name of its worker.
const WORKER: &str = "worker:";

/// Runs flows and keeps what happens to them in a store.
#[derive(Clone)]
pub struct Engine {
    pub(crate) store_path: PathBuf,
    poll: Duration,
    lease: Duration,
    pub(crate) workers: Option<Workers>,
}

/// Result of a run. `paused` and `waiting` runs are left for a person to
/// resume or decide on, and `running` ones were stopped by a shutdown.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunReport {
    pub run_id: String,
    pub state: RunState,
    /// Every task, with the instances of mapped ones as `task[key]`.
    pub tasks: BTreeMap<String, TaskState>,
    /// Outputs of the tasks that have one, `waiting` ones included.
    pub outputs: BTreeMap<String, Value>,
    /// The tasks that wait for a person, with who is expected to decide. That is
    /// `None` for an output that a verifier escalated and no approver is named for.
    pub asked: BTreeMap<String, Option<String>>,
}

impl Engine {
    pub fn new(store_path: impl Into<PathBuf>) -> Self {
        Self {
            store_path: store_path.into(),
            poll: Duration::from_millis(250),
            lease: Duration::from_secs(30),
            workers: None,
        }
    }

    /// How often the store is checked for control requests. On Unix a request
    /// also wakes the engine at once, and this only matters when that wake-up
    /// is lost.
    pub fn poll_interval(mut self, poll: Duration) -> Self {
        self.poll = poll;
        self
    }

    /// How long a run stays reserved after this process's last sign of life,
    /// after which another process can resume it.
    /// Limit: a task that blocks the runtime this long also stops the renewal.
    pub fn lease(mut self, lease: Duration) -> Self {
        self.lease = lease;
        self
    }

    fn claim<'f>(
        &self,
        store: Store,
        flow: &'f Flow,
        plan: Plan<'f>,
        run_id: &str,
        params: Value,
    ) -> Result<Exec<'f>, Error> {
        let lease = Lease {
            owner: crate::alive::owner(),
            ttl: self.lease,
            renewed_at: now_ms(),
        };
        if !store.claim_run(run_id, &lease.owner, lease.ttl)? {
            return Err(Error::RunBusy(run_id.into()));
        }
        let replay = store.run_info(run_id)?.replay;
        let replay = replay.map(|info| Replaying::open(&store, info));
        let replay = replay.transpose()?.map(Arc::new);
        let mut exec = Exec::new(store, flow, plan, run_id.into(), params, self.poll, lease);
        exec.replay = replay;
        exec.workers.clone_from(&self.workers);
        Ok(exec)
    }

    /// Starts a new run and drives it to a terminal state.
    pub async fn run(&self, flow: &Flow, params: Value) -> Result<RunReport, Error> {
        flow.plan()?;
        let mut store = Store::open(&self.store_path)?;
        let run_id = store.create_run(&flow.project, &flow.name, &params, None)?;
        self.resume_in(store, flow, &run_id, Drive::ToTheEnd).await
    }

    /// Runs the finished run `run_id` again as a new one, whose steps are
    /// answered from the journal of the old one.
    ///
    /// Without [`Replay::live`] no step makes its call and no secret is read,
    /// the bodies get `[redacted]` in place of each. The first call that has no
    /// answer fails the run, and the reason of its task names it.
    /// Limit: what a body does outside its steps happens again, and a task that
    /// waited for a person waits again.
    pub async fn replay(
        &self,
        flow: &Flow,
        run_id: &str,
        replay: Replay,
    ) -> Result<RunReport, Error> {
        flow.plan()?;
        let mut store = Store::open(&self.store_path)?;
        belongs_to(&store, run_id, flow)?;
        if let Some(from) = &replay.from {
            starts_at(flow, from)?;
        }
        let id = store.replay(run_id, &replay)?;
        self.resume_in(store, flow, &id, Drive::ToTheEnd).await
    }

    /// Starts a run that stops before every call it would make with
    /// [`TaskCtx::step`](crate::TaskCtx::step), and tells what each one would send.
    /// It goes as far as it can without an answer, and its run stays `paused`, where
    /// no daemon goes on with it.
    ///
    /// ```no_run
    /// # use vetflow_core::{Engine, Error, Flow};
    /// # async fn look(engine: Engine, flow: Flow) -> Result<(), Error> {
    /// let preview = engine.preview(&flow, serde_json::json!({})).await?;
    /// for call in &preview.calls {
    ///     println!("{} sends {}", call.task, call.request);
    /// }
    /// let run_id = &preview.report.run_id;
    /// engine.preview_on(&flow, run_id, &preview.calls).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Limit: what a body does outside its steps does happen, and happens again each
    /// time that the preview goes on.
    pub async fn preview(&self, flow: &Flow, params: Value) -> Result<Preview, Error> {
        flow.plan()?;
        let mut store = Store::open(&self.store_path)?;
        let run_id = self.create_paused(&mut store, "preview", |store| {
            store.create_run(&flow.project, &flow.name, &params, None)
        })?;
        self.preview_in(store, flow, &run_id, &[]).await
    }

    /// Goes on with the preview `run_id` and makes `calls`, which are some of those
    /// that it showed. It stops before the next ones, and before any that is no longer
    /// the same as the one shown.
    pub async fn preview_on(
        &self,
        flow: &Flow,
        run_id: &str,
        calls: &[PreviewedCall],
    ) -> Result<Preview, Error> {
        flow.plan()?;
        let store = Store::open(&self.store_path)?;
        self.preview_in(store, flow, run_id, calls).await
    }

    /// Ends the preview `run_id` by running what is left of it, with every call.
    pub async fn preview_rest(&self, flow: &Flow, run_id: &str) -> Result<RunReport, Error> {
        flow.plan()?;
        let store = Store::open(&self.store_path)?;
        self.resume_in(store, flow, run_id, Drive::RestOfPreview)
            .await
    }

    async fn preview_in(
        &self,
        store: Store,
        flow: &Flow,
        run_id: &str,
        calls: &[PreviewedCall],
    ) -> Result<Preview, Error> {
        let previewing = Arc::new(Previewing::new(calls));
        let drive = Drive::Preview(Arc::clone(&previewing));
        let report = self.resume_in(store, flow, run_id, drive).await?;
        let (calls, made) = previewing.take_shown();
        Ok(Preview {
            report,
            calls,
            made,
        })
    }

    /// Replays `run_id` as part of a trial and gives the id of the new run.
    pub(crate) async fn try_run(
        &self,
        flow: &Flow,
        run_id: &str,
        how: &Replay,
        trying: Arc<Trying>,
    ) -> Result<String, Error> {
        let mut store = Store::open(&self.store_path)?;
        let id = self.create_paused(&mut store, "trial", |store| store.replay(run_id, how))?;
        let report = self.resume_in(store, flow, &id, Drive::Trial(trying));
        Ok(report.await?.run_id)
    }

    /// A new run that is `paused` from the first moment, so that no daemon takes it.
    fn create_paused(
        &self,
        store: &mut Store,
        why: &str,
        create: impl FnOnce(&mut Store) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let owner = crate::alive::owner();
        store.begin()?;
        let created = create(store).and_then(|run_id| {
            store.claim_run(&run_id, &owner, self.lease)?;
            store.record(&paused_by(&run_id, why), &owner)?;
            store.release_run(&run_id, &owner)?;
            store.commit()?;
            Ok(run_id)
        });
        if created.is_err() {
            store.roll_back();
        }
        created
    }

    /// Continues a run interrupted by a crash or shutdown. Finished tasks keep
    /// their outputs, and tasks that were running start a new attempt.
    /// A run that waits for a person comes back as `waiting` at once, until
    /// a decision arrives.
    pub async fn resume(&self, flow: &Flow, run_id: &str) -> Result<RunReport, Error> {
        self.resume_by(flow, run_id, Drive::ToTheEnd).await
    }

    /// Like [`Engine::resume`] for a daemon, whose shutdown leaves the run unfinished
    /// and free for another process. Nobody looks at what it resumes, so a task that
    /// brings the process down again and again ends up failing.
    pub(crate) async fn resume_until(
        &self,
        flow: &Flow,
        run_id: &str,
        shutdown: Shutdown,
    ) -> Result<RunReport, Error> {
        self.resume_by(flow, run_id, Drive::ByDaemon(shutdown))
            .await
    }

    async fn resume_by(&self, flow: &Flow, run_id: &str, drive: Drive) -> Result<RunReport, Error> {
        // A flow that cannot run is refused without touching the store.
        flow.plan()?;
        let store = Store::open(&self.store_path)?;
        self.resume_in(store, flow, run_id, drive).await
    }

    async fn resume_in(
        &self,
        store: Store,
        flow: &Flow,
        run_id: &str,
        drive: Drive,
    ) -> Result<RunReport, Error> {
        let by_daemon = matches!(drive, Drive::ByDaemon(_));
        let plan = flow.plan()?;
        belongs_to(&store, run_id, flow)?;
        if let Some(state) = store.run_state(run_id)?.filter(|s| s.is_terminal()) {
            return Err(Error::RunFinished(run_id.into(), state));
        }
        let params = store.params(run_id)?;
        let mut exec = self.claim(store, flow, plan, run_id, params)?;
        exec.by_daemon = by_daemon;
        // Read only once the run is ours, so nobody can still be changing it.
        let run_state = exec.store.run_state(run_id)?;
        let was_paused = run_state == Some(RunState::Paused);
        let goes_on = match drive {
            Drive::RestOfPreview => true,
            Drive::Preview(_) | Drive::Trial(_) => false,
            Drive::ToTheEnd | Drive::ByDaemon(_) => !was_paused,
        };
        let shutdown = match drive {
            Drive::ByDaemon(shutdown) => shutdown,
            Drive::ToTheEnd | Drive::RestOfPreview => Shutdown::never(),
            Drive::Preview(previewing) => {
                // It is paused all the time, or a daemon would go on if this process died.
                if !was_paused {
                    let paused = paused_by(run_id, "preview");
                    exec.store.record(&paused, &exec.lease.owner)?;
                }
                exec.preview = Some(previewing);
                Shutdown::never()
            }
            Drive::Trial(trying) => {
                exec.trying = Some(trying);
                Shutdown::never()
            }
        };
        let mut snapshot = exec.store.task_states(run_id)?;
        if snapshot.is_empty() && exec.copy_replayed()? {
            snapshot = exec.store.task_states(run_id)?;
        }
        let history = exec.store.history(run_id)?;
        let tries = tries_by_task(&history);
        let asks = exec.store.asks(run_id)?;
        let is_new = snapshot.is_empty();
        exec.stored_together(|exec| {
            exec.open_budgets(&history)?;
            exec.save_dependencies()?;
            if is_new { exec.begin() } else { Ok(()) }
        })?;
        if is_new {
            return exec.drive_and_tell(shutdown).await;
        }
        exec.restore_inner_flows(&history)?;
        exec.restore_instances(&history)?;
        exec.restore_spawned(&history)?;
        exec.restore_admitted(&history);
        // Recorded as running again only once something moves.
        exec.waiting = run_state == Some(RunState::Waiting) && exec.preview.is_none();
        for snap in snapshot {
            let i = *exec.plan.index.get(&snap.task).ok_or_else(|| {
                Error::InvalidFlow(format!(
                    "run {run_id} has task `{}`, not in the flow",
                    snap.task
                ))
            })?;
            let tries = tries.get(&snap.task).copied().unwrap_or_default();
            match snap.state {
                TaskState::Done | TaskState::Verified => {
                    let hash = snap.output.ok_or_else(|| {
                        Error::Corrupt(format!("done task {} has no output", snap.task))
                    })?;
                    exec.outputs[i] = Some(exec.store.get_blob(run_id, &hash)?);
                    exec.slots[i] = if snap.state == TaskState::Done && exec.nodes[i].task.checked()
                    {
                        // Its verifiers had not decided yet, so only they run again.
                        Slot::Unchecked {
                            attempt: snap.attempt,
                            tries,
                            output: hash,
                        }
                    } else {
                        Slot::Finished(snap.state)
                    };
                }
                TaskState::Waiting
                    if exec.nodes[i].task.wait.is_some() && snap.output.is_none() =>
                {
                    exec.slots[i] = Slot::Listening {
                        attempt: snap.attempt,
                        tries,
                    };
                }
                TaskState::Waiting
                    if exec.nodes[i].task.asks.is_some() && snap.output.is_none() =>
                {
                    let ask = asks.iter().find(|ask| ask.task == snap.task);
                    exec.slots[i] = Slot::Asleep {
                        attempt: snap.attempt,
                        tries,
                        next_at: ask.map_or(0, |ask| ask.next_at),
                    };
                    // Each question that no process lived to end is one of those.
                    if by_daemon && ask.is_some_and(|ask| ask.unanswered >= MAX_LOST) {
                        exec.store.drop_ask(run_id, &snap.task)?;
                        exec.end_silence(i, snap.attempt)?;
                        exec.fail_attempt(i, snap.attempt, tries, KILLED, Retry::WithBackoff)?;
                        exec.forget_wait_if_over(i)?;
                    }
                }
                TaskState::Waiting => {
                    let output = snap.output.ok_or_else(|| {
                        Error::Corrupt(format!("waiting task {} has no output", snap.task))
                    })?;
                    exec.outputs[i] = Some(exec.store.get_blob(run_id, &output)?);
                    let since = history
                        .iter()
                        .rev()
                        .find(|entry| entry.task.as_deref() == Some(snap.task.as_str()))
                        .map_or_else(now_ms, |entry| entry.at);
                    exec.slots[i] = Slot::Waiting {
                        attempt: snap.attempt,
                        tries,
                        output,
                        since,
                    };
                }
                TaskState::Failed | TaskState::Skipped | TaskState::Cancelled => {
                    exec.slots[i] = Slot::Finished(snap.state);
                }
                // Its instances or its flow go on by themselves.
                TaskState::Running if exec.nodes[i].has_started_others() => {
                    exec.slots[i] = Slot::Mapped {
                        attempt: snap.attempt,
                    };
                }
                // The task keeps the retries it has left.
                // Limit: a pending backoff is not kept, so the next attempt starts at once.
                TaskState::Running
                    if by_daemon && exec.kills_its_process(&snap.task, &history)? =>
                {
                    exec.fail_attempt(i, snap.attempt, tries, KILLED, Retry::WithBackoff)?;
                }
                TaskState::Pending | TaskState::Running => {
                    exec.slots[i] = Slot::Pending {
                        next_attempt: snap.attempt + 1,
                        tries,
                        not_before: None,
                    };
                    if snap.state == TaskState::Running {
                        exec.record_task(
                            i,
                            snap.attempt,
                            TaskState::Pending,
                            Some(INTERRUPTED),
                            SCHEDULER,
                            None,
                        )?;
                    }
                }
            }
        }
        for i in 0..exec.plan.tasks.len() {
            if exec.succeeded(i) {
                exec.nodes[i].tolerated = exec.explain(&exec.unsuccessful(i), &history);
            }
        }
        if !goes_on {
            exec.paused = exec.preview.is_none() && exec.trying.is_none();
        } else if run_state != Some(RunState::Waiting) {
            exec.record_run(RunState::Running, Some("resumed"), SCHEDULER)?;
        }
        if let Some(trying) = exec.trying.clone().filter(|t| !t.with_the_rest) {
            exec.stored_together(|exec| exec.leave_out_the_rest(trying.task))?;
        }
        exec.drive_and_tell(shutdown).await
    }
}

/// Who drives a run, and how far.
enum Drive {
    ToTheEnd,
    ByDaemon(Shutdown),
    /// Up to the calls that nobody has seen yet.
    Preview(Arc<Previewing>),
    /// To the end, for a run that a preview left paused.
    RestOfPreview,
    /// Up to the task that a trial tries.
    Trial(Arc<Trying>),
}

/// The state of a run that no daemon may go on with.
fn paused_by<'a>(run_id: &'a str, why: &'a str) -> Transition<'a> {
    Transition {
        run_id,
        task: None,
        attempt: 0,
        state: RunState::Paused.as_str(),
        reason: Some(why),
        actor: SCHEDULER,
        output: None,
        labels: &[],
    }
}

/// Asks an execution to stop early. Tasks already running get `grace` to
/// finish before they are stopped.
#[derive(Clone)]
pub(crate) struct Shutdown {
    pub token: CancellationToken,
    pub grace: Duration,
}

impl Shutdown {
    fn never() -> Self {
        Self {
            token: CancellationToken::new(),
            grace: Duration::ZERO,
        }
    }
}

/// How many times a task ran again in this run, after an error and after a
/// rejection, each counted against its own limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Tries {
    failures: u32,
    rejections: u32,
    /// Workers that were lost since this process took the run.
    lost: u32,
}

enum Slot {
    Pending {
        next_attempt: u32,
        tries: Tries,
        not_before: Option<Instant>,
    },
    /// Done, with its verifiers still to run on the stored `output`.
    Unchecked {
        attempt: u32,
        tries: Tries,
        output: String,
    },
    /// Done, with the stored `output` waiting for a person since `since`, in
    /// unix ms.
    Waiting {
        attempt: u32,
        tries: Tries,
        output: String,
        since: i64,
    },
    /// Waits for an event to begin this attempt.
    Listening {
        attempt: u32,
        tries: Tries,
    },
    /// Asked and found nothing yet. It asks again at `next_at`, in unix ms.
    Asleep {
        attempt: u32,
        tries: Tries,
        next_at: i64,
    },
    Running {
        attempt: u32,
        tries: Tries,
        /// Whether it only asks if something is ready, which the history does not say
        /// until it is.
        asks: bool,
        /// The stored output its verifiers are checking, or `None` while the
        /// body runs.
        checking: Option<String>,
        cancel: CancellationToken,
        stop: Option<Stop>,
        /// Values to remove from what the attempt returns, known once it
        /// has read them.
        secrets: Arc<OnceLock<Vec<Arc<Secret>>>>,
        /// What the body spawns, `None` while verifiers run.
        spawner: Option<Spawner>,
        /// The turns in pools that the calls of the body take.
        turns: Option<Turns>,
    },
    /// A mapped or spawned task whose instances have not all ended, or a flow
    /// whose tasks have not.
    Mapped {
        attempt: u32,
    },
    Finished(TaskState),
}

/// One node of the run's graph, a task of the flow or of one inside it, or an
/// instance of a mapped or spawned one.
struct Node<'f> {
    /// Its name in the run, as `report/fetch[3]`.
    name: String,
    task: &'f Task,
    /// The flow that declares the task.
    flow: &'f Flow,
    /// For a task of an inner flow, the task that stands for that flow.
    parent: Option<usize>,
    /// For a task that is a flow, the params it started its tasks with.
    inner_params: Option<Arc<Value>>,
    /// For an instance, the task it belongs to and its element.
    instance_of: Option<(usize, Value)>,
    /// For a mapped or spawned task, its instances, once it has any.
    instances: Option<Vec<usize>>,
    /// The task that spawned it.
    spawned_by: Option<usize>,
    /// The instances that did not succeed when the task did, and why.
    tolerated: BTreeMap<String, String>,
    /// Whether the output it has now came with spawned tasks.
    spawns: bool,
    /// Whether its conditions held, so that they are not asked again when an
    /// attempt fails or is interrupted.
    admitted: bool,
    /// For a task that runs after any of several, those that had succeeded
    /// when its last attempt started. The others may succeed meanwhile, and
    /// it has not read them. The instances of a mapped task all go by what
    /// there was when it got its list.
    had: Vec<usize>,
    /// Whether the task that spawned it did not succeed, so that it counts
    /// for nothing.
    withdrawn: bool,
}

impl<'f> Node<'f> {
    fn new(planned: &Planned<'f>) -> Self {
        Self {
            name: planned.name.clone(),
            task: planned.task,
            flow: planned.flow,
            parent: planned.parent,
            inner_params: None,
            instance_of: None,
            instances: None,
            spawned_by: None,
            tolerated: BTreeMap::new(),
            spawns: false,
            admitted: false,
            had: Vec::new(),
            withdrawn: false,
        }
    }

    /// Whether it has instances or a flow that go on by themselves.
    fn has_started_others(&self) -> bool {
        self.instances.is_some() || self.inner_params.is_some()
    }

    /// Whether it is a spawned task itself, and not an instance of one.
    fn is_spawned_group(&self) -> bool {
        self.task.spawned.is_some() && self.instance_of.is_none()
    }
}

/// An instance about to join the run.
struct NewInstance {
    /// The spawned task it belongs to.
    group: usize,
    name: String,
    input: Value,
    /// Where its input is stored.
    hash: String,
}

/// Who a spawned instance's creation is recorded under, followed by the name
/// of the task that spawned it. A resume finds that task by it.
pub(crate) const SPAWNED_BY: &str = "task:";

impl Slot {
    /// A task that never ran.
    fn fresh() -> Self {
        Self::Pending {
            next_attempt: 1,
            tries: Tries::default(),
            not_before: None,
        }
    }
}

enum Stop {
    Pause(Cause),
    Cancel(Cause),
}

/// Who stopped an attempt and why, kept until it has stopped.
struct Cause {
    actor: String,
    request: Option<i64>,
    reason: String,
}

impl Cause {
    fn new(actor: Actor<'_>, reason: &str) -> Self {
        Self {
            actor: actor.name.into(),
            request: actor.request,
            reason: reason.into(),
        }
    }

    fn actor(&self) -> Actor<'_> {
        Actor {
            name: &self.actor,
            request: self.request,
        }
    }
}

/// Where an attempt runs.
enum Place {
    Here,
    Worker(Placed),
    /// Why it cannot run.
    Nowhere(String),
}

enum Outcome {
    Ok(Value),
    /// It asked, and found nothing yet.
    NotReady,
    /// The verdicts on an output, stopped at the first rejection.
    Checked(Vec<NewVerdict>),
    /// The attempt failed, and `retry` says whether retries left apply.
    Err {
        message: String,
        retry: Retry,
    },
    Stopped,
}

impl Outcome {
    fn failed(message: impl Into<String>) -> Self {
        Self::Err {
            message: message.into(),
            retry: Retry::WithBackoff,
        }
    }
}

impl From<TaskError> for Outcome {
    fn from(err: TaskError) -> Self {
        if err.not_ready {
            return Self::NotReady;
        }
        Self::Err {
            message: err.to_string(),
            retry: err.retry,
        }
    }
}

struct Lease {
    owner: String,
    ttl: Duration,
    /// Wall clock, because a monotonic one may stop while the machine sleeps
    /// and other processes would see the lease expire.
    renewed_at: i64,
}

/// What has happened since the last turn of the loop.
#[derive(Default)]
struct News {
    ended: Vec<Result<(Id, Outcome), JoinError>>,
    steps: Vec<SaveStep>,
}

struct Exec<'f> {
    store: Store,
    flow: &'f Flow,
    /// Its `tasks` are the first nodes.
    plan: Plan<'f>,
    /// The tasks of the flow and of those inside it, followed by the instances.
    nodes: Vec<Node<'f>>,
    run_id: String,
    params: Arc<Value>,
    slots: Vec<Slot>,
    outputs: Vec<Option<Value>>,
    paused: bool,
    /// Whether a daemon has it, which takes it again when it is time to ask.
    by_daemon: bool,
    /// When it last began to look at what can run, also in unix ms.
    looked_at: (Instant, i64),
    /// Pools that had no slot for this run the last time it asked.
    full_pools: HashSet<String>,
    /// Whether the run's last recorded state is `waiting`.
    waiting: bool,
    /// Whether that state was recorded by this process, and not by one before.
    stopped_to_wait: bool,
    run_cancelled: bool,
    /// Whether a task ended without running since the last step.
    ended_early: bool,
    running: JoinSet<Outcome>,
    ids: HashMap<Id, usize>,
    poll: Duration,
    lease: Lease,
    log_sender: Sender<LogLine>,
    log_receiver: Receiver<LogLine>,
    step_sender: mpsc::UnboundedSender<SaveStep>,
    step_receiver: mpsc::UnboundedReceiver<SaveStep>,
    /// Made for this execution and dropped with it, so a key never outlives
    /// the process that runs the run.
    run_key: Arc<RunKey>,
    /// Rung when someone writes a request for this run.
    doorbell: Option<Doorbell>,
    /// What each task with a budget has used of it, and each flow by the task
    /// that stands for it, `None` for the run.
    accounts: HashMap<Option<usize>, Arc<Account>>,
    /// What the attempts of earlier executions used.
    earlier: Vec<AttemptUse>,
    /// For a replay, the run it takes its answers from.
    replay: Option<Arc<Replaying>>,
    /// For a preview, what it may do and what it shows.
    preview: Option<Arc<Previewing>>,
    /// For a run that is part of a trial.
    trying: Option<Arc<Trying>>,
    /// The tasks that a preview stopped before a call.
    held: HashSet<usize>,
    /// The other machines that run tasks of this process.
    workers: Option<Workers>,
    /// Cancelled once what the current turn wrote is stored, which is when the bodies
    /// that it launched start.
    turn_stored: CancellationToken,
    /// The steps of this turn that wait for the same to go on.
    steps_to_tell: Vec<oneshot::Sender<()>>,
    /// What each task that waits for a worker last wrote about it in its log.
    waits_for_worker: HashMap<usize, String>,
}

pub(crate) fn belongs_to(store: &Store, run_id: &str, flow: &Flow) -> Result<(), Error> {
    let info = store.run_info(run_id)?;
    if (&info.project, &info.flow) != (&flow.project, &flow.name) {
        return Err(Error::InvalidFlow(format!(
            "run {run_id} belongs to flow `{}` of project `{}`",
            info.flow, info.project
        )));
    }
    Ok(())
}

/// The position of the task a replay starts from, which has to be one that
/// `flow` declares itself.
pub(crate) fn starts_at(flow: &Flow, from: &str) -> Result<usize, Error> {
    let found = flow.tasks.iter().position(|task| task.name == from);
    found.ok_or_else(|| {
        Error::InvalidFlow(format!(
            "`{}` has no task `{from}` to replay from. An instance or a task of an inner flow is replayed with the task it belongs to",
            flow.name
        ))
    })
}

/// Frees the run at once on an error or a dropped future. If that fails the
/// lease still expires, so the error is only logged.
impl Drop for Exec<'_> {
    fn drop(&mut self) {
        if let Err(err) = self.store.release_run(&self.run_id, &self.lease.owner) {
            tracing::warn!(run = %self.run_id, error = %err, "could not release the run, it frees itself when the lease expires");
        }
    }
}

impl<'f> Exec<'f> {
    fn new(
        store: Store,
        flow: &'f Flow,
        plan: Plan<'f>,
        run_id: String,
        params: Value,
        poll: Duration,
        lease: Lease,
    ) -> Self {
        let n = plan.tasks.len();
        let (log_sender, log_receiver) = channel();
        let (step_sender, step_receiver) = mpsc::unbounded_channel();
        let doorbell = store.path().and_then(|path| Doorbell::open(path, &run_id));
        Self {
            store,
            flow,
            nodes: plan.tasks.iter().map(Node::new).collect(),
            plan,
            run_id,
            params: Arc::new(params),
            slots: (0..n).map(|_| Slot::fresh()).collect(),
            outputs: vec![None; n],
            paused: false,
            by_daemon: false,
            looked_at: (Instant::now(), now_ms()),
            full_pools: HashSet::new(),
            waiting: false,
            stopped_to_wait: false,
            run_cancelled: false,
            ended_early: false,
            running: JoinSet::new(),
            ids: HashMap::new(),
            poll,
            lease,
            log_sender,
            log_receiver,
            step_sender,
            step_receiver,
            run_key: Arc::new(RunKey::generate()),
            doorbell,
            accounts: HashMap::new(),
            earlier: Vec::new(),
            replay: None,
            preview: None,
            trying: None,
            held: HashSet::new(),
            workers: None,
            waits_for_worker: HashMap::new(),
            turn_stored: CancellationToken::new(),
            steps_to_tell: Vec::new(),
        }
    }

    /// Renews the lease when a third of it has passed, and stops the
    /// execution if another process took the run.
    fn keep_lease(&mut self) -> Result<(), Error> {
        let now = now_ms();
        if now.saturating_sub(self.lease.renewed_at) < millis(self.lease.ttl / 3) {
            return Ok(());
        }
        if !self
            .store
            .renew_run(&self.run_id, &self.lease.owner, self.lease.ttl)?
        {
            return Err(Error::LeaseLost(self.run_id.clone()));
        }
        self.lease.renewed_at = now;
        Ok(())
    }

    /// Leaves in the store which tasks each task comes after, to draw the run.
    fn save_dependencies(&self) -> Result<(), Error> {
        let name = |task: usize| self.plan.tasks[task].name.as_str();
        let deps = self.plan.deps.iter().enumerate();
        let pairs = deps.flat_map(|(i, deps)| deps.iter().map(move |&dep| (name(i), name(dep))));
        self.store
            .set_dependencies(&self.run_id, pairs, &self.lease.owner)
    }

    /// Records every task as pending, in topological order, so readers see the
    /// whole plan.
    fn begin(&self) -> Result<(), Error> {
        let pending = self.plan.order.iter().map(|&i| Transition {
            run_id: &self.run_id,
            task: Some(&self.nodes[i].name),
            attempt: 0,
            state: TaskState::Pending.as_str(),
            reason: None,
            actor: SCHEDULER,
            output: None,
            labels: self.labels_of(i, TaskState::Pending),
        });
        let pending: Vec<_> = pending.collect();
        self.store
            .record_all(&self.run_id, &pending, &self.lease.owner)
    }

    /// For a replay that starts from a task, copies how the tasks that do not
    /// depend on it ended in the old run and records the rest as pending.
    /// False when there is nothing to copy. A task that the old run did not
    /// have runs too, with those that depend on it.
    fn copy_replayed(&self) -> Result<bool, Error> {
        let Some((from, old_run)) = self
            .replay
            .as_ref()
            .and_then(|replay| Some((replay.info.from.as_deref()?, &replay.info.run)))
        else {
            return Ok(false);
        };
        let history = self.store.history(old_run)?;
        let tasks = &self.flow.tasks;
        let mut starts = vec![starts_at(self.flow, from)?];
        starts.extend((0..tasks.len()).filter(|&i| {
            let name = tasks[i].name.as_str();
            !history.iter().any(|e| e.task.as_deref() == Some(name))
        }));
        let mut runs: HashSet<usize> = starts.iter().copied().collect();
        // Those inside a flow are covered by the task that stands for it.
        runs.extend(self.plan.downstream(&starts));
        let is_copied =
            |name: &str| declared(tasks, name).is_some_and(|task| !runs.contains(&task));
        // What a copied task spawned is not spawned again, so a spawned task
        // that runs gets those instances from the old run.
        let from_copied = |entry: &HistoryEntry| {
            let creator = entry.actor.strip_prefix(SPAWNED_BY);
            creator.is_some_and(is_copied)
        };

        // The copied rows come last, since some say how a task that runs starts.
        let pending = self.plan.order.iter().map(|&i| &self.nodes[i]);
        let mut rows: Vec<Transition<'_>> = pending
            .filter(|node| !is_copied(&node.name))
            .map(|node| Transition {
                run_id: &self.run_id,
                task: Some(&node.name),
                attempt: 0,
                state: TaskState::Pending.as_str(),
                reason: None,
                actor: SCHEDULER,
                output: None,
                labels: &[],
            })
            .collect();
        let copied: Vec<(&str, &HistoryEntry)> = history
            .iter()
            .filter_map(|entry| Some((entry.task.as_deref()?, entry)))
            .filter(|(task, entry)| is_copied(task) || from_copied(entry))
            .collect();
        // An output of a run that was pulled from another store has another id here.
        let mut ids: HashMap<&str, String> = HashMap::new();
        for hash in copied
            .iter()
            .filter_map(|(_, entry)| entry.output.as_deref())
        {
            let value = self.store.get_blob(old_run, hash)?;
            ids.insert(hash, self.store.put_blob(&self.run_id, &value)?.0);
        }
        for (task, entry) in copied {
            rows.push(Transition {
                run_id: &self.run_id,
                task: Some(task),
                attempt: entry.attempt,
                state: &entry.state,
                reason: entry.reason.as_deref(),
                actor: match entry.actor.starts_with("user:") {
                    true => REPLAY,
                    false => Actor::named(&entry.actor),
                },
                output: entry.output.as_deref().map(|hash| ids[hash].as_str()),
                labels: &entry.labels,
            });
        }
        self.store
            .record_all(&self.run_id, &rows, &self.lease.owner)?;
        Ok(true)
    }

    /// Skips what a trial of the flow's task `tried` does not need, which is all but that
    /// task and those it depends on.
    fn leave_out_the_rest(&mut self, tried: usize) -> Result<(), Error> {
        let tasks = &self.flow.tasks;
        let tops: Vec<Option<usize>> = (self.nodes.iter())
            .map(|node| declared(tasks, &node.name))
            .collect();
        let mut needed = HashSet::from([tried]);
        let mut next = vec![tried];
        while let Some(top) = next.pop() {
            let deps = self.plan.deps.iter().zip(&tops);
            let deps = deps.filter(|&(_, of)| *of == Some(top));
            for dep in deps.flat_map(|(deps, _)| deps) {
                if let Some(dep) = tops[*dep]
                    && needed.insert(dep)
                {
                    next.push(dep);
                }
            }
        }
        for (i, top) in tops.into_iter().enumerate() {
            if let Slot::Pending { next_attempt, .. } = self.slots[i]
                && !top.is_some_and(|top| needed.contains(&top))
            {
                self.skip(i, next_attempt, "left out of the trial")?;
            }
        }
        Ok(())
    }

    /// Whether this is a replay that makes no calls.
    fn replays_only(&self) -> Option<Arc<Replaying>> {
        self.replay.clone().filter(|replay| !replay.info.live)
    }

    /// The journal of the next attempt of task `i`, with the answers it can
    /// take from it.
    fn journal_for(&mut self, i: usize, attempt: u32) -> Result<Journal, Error> {
        let name = &self.nodes[i].name;
        let mut recorded = match self.trying.as_ref().is_some_and(|trying| trying.fresh) {
            true => self.store.own_recorded_answers(&self.run_id, name)?,
            false => self.store.recorded_answers(&self.run_id, name)?,
        };
        let replay = self.replays_only();
        // A call that failed in the old run can be made again.
        if replay.is_none() {
            recorded.retain(|_, result| result.is_ok());
        }
        Ok(Journal {
            sender: self.step_sender.clone(),
            node: i,
            attempt,
            verifier: None,
            secrets: Vec::new(),
            recorded: Arc::new(recorded),
            replay,
            gate: self.preview.clone().map(|previewing| {
                let task = self.nodes[i].name.clone();
                Arc::new(Gate::new(i, task, previewing))
            }),
            made: Arc::default(),
            accounts: self.accounts_for(i),
            asks: self.nodes[i].task.asks.is_some(),
        })
    }

    /// Stores the budgets the flow declares and opens the accounts of those
    /// that cover several tasks, with what earlier executions used.
    fn open_budgets(&mut self, history: &[HistoryEntry]) -> Result<(), Error> {
        let of_run = self.flow.budget.map(|limits| {
            let declared = Declared {
                name: None,
                is_flow: true,
                limits,
            };
            (None, declared)
        });
        let of_tasks = self.nodes.iter().enumerate().filter_map(|(i, node)| {
            let inner = node.task.inner.as_ref();
            let limits = inner.map_or(node.task.budget, |inner| inner.flow.budget)?;
            let declared = Declared {
                name: Some(node.name.clone()),
                is_flow: inner.is_some(),
                limits,
            };
            Some((Some(i), declared))
        });
        let (owners, declared): (Vec<_>, Vec<_>) = of_run.into_iter().chain(of_tasks).unzip();
        // An earlier execution may have left some that the flow no longer has.
        if declared.is_empty() && history.is_empty() {
            return Ok(());
        }
        self.store
            .set_budgets(&self.run_id, &declared, &self.lease.owner)?;
        self.earlier = self.store.uses(&self.run_id, history)?;
        for (owner, declared) in owners.into_iter().zip(declared) {
            if declared.is_flow {
                let name = match &declared.name {
                    Some(name) => format!("the flow `{name}`"),
                    None => "the run".to_owned(),
                };
                let spent = declared.used(&self.earlier);
                self.accounts
                    .insert(owner, Account::new(name, declared.limits, spent));
            }
        }
        Ok(())
    }

    /// The budgets that count for task `i`, its own and those of the flows
    /// around it.
    fn accounts_for(&mut self, i: usize) -> Accounts {
        if let Some(limits) = self.nodes[i].task.budget
            && !self.accounts.contains_key(&Some(i))
        {
            let declared = Declared {
                name: Some(self.nodes[i].name.clone()),
                is_flow: false,
                limits,
            };
            let spent = declared.used(&self.earlier);
            self.reset_account(i, limits, spent);
        }
        let flows = self.flows_around(i).map(Some);
        let owners = std::iter::once(Some(i)).chain(flows).chain([None]);
        let of_flow = owners.filter_map(|owner| self.accounts.get(&owner).cloned());
        let of_trial = self.trying.as_ref().and_then(|t| t.account.clone());
        Accounts(of_flow.chain(of_trial).collect())
    }

    fn reset_account(&mut self, i: usize, limits: Budget, spent: Spent) {
        let account = Account::new("the task".into(), limits, spent);
        self.accounts.insert(Some(i), account);
    }

    /// Drives the run and then calls the hook of how it ended, or the one that says
    /// that it waits for a person.
    async fn drive_and_tell(&mut self, shutdown: Shutdown) -> Result<RunReport, Error> {
        let report = self.drive(shutdown).await?;
        // A replay is for looking at a run again, which is news to nobody.
        // A run that waited already has told it.
        let is_news =
            report.state != RunState::Waiting || (self.stopped_to_wait && !report.asked.is_empty());
        if self.replay.is_none()
            && is_news
            && let Some(hook) = self.flow.hook_for(report.state)
        {
            hooks::call(
                hook,
                &self.flow.name,
                Some(report.run_id.clone()),
                report.clone(),
            )
            .await;
        }
        #[cfg(feature = "telemetry")]
        if report.state.is_terminal()
            && let Err(err) = self.export_trace().await
        {
            tracing::warn!(run = self.run_id, "{err}");
        }
        Ok(report)
    }

    /// Sends the run to the collector that the environment names, if it names one.
    #[cfg(feature = "telemetry")]
    async fn export_trace(&mut self) -> Result<(), Error> {
        let Some(collector) = Collector::from_env()? else {
            return Ok(());
        };
        let spans = self.store.spans(&self.run_id)?;
        let sending = tokio::task::spawn_blocking(move || collector.send(&spans));
        sending
            .await
            .map_err(|err| Error::Telemetry(err.to_string()))?
    }

    async fn drive(&mut self, shutdown: Shutdown) -> Result<RunReport, Error> {
        let mut stop_at = None;
        let mut news = News::default();
        loop {
            let stopping = shutdown.token.is_cancelled();
            let has_to_stop = stopping && {
                let now = Instant::now();
                now >= *stop_at.get_or_insert(now + shutdown.grace)
            };
            self.turn(std::mem::take(&mut news), stopping, has_to_stop)?;
            // What depends on it can be decided now, without a wait.
            if std::mem::take(&mut self.ended_early) {
                continue;
            }
            if self.running.is_empty() {
                let unfinished = self.slots.iter().any(|s| {
                    matches!(
                        s,
                        Slot::Pending { .. }
                            | Slot::Unchecked { .. }
                            | Slot::Waiting { .. }
                            | Slot::Listening { .. }
                            | Slot::Asleep { .. }
                            | Slot::Mapped { .. }
                    )
                });
                if !unfinished {
                    break;
                }
                // Nothing runs, so the run is left to whoever moves it on
                // next and the process is free.
                if self.paused {
                    return Ok(self.report(RunState::Paused));
                }
                // Nobody is asked in a trial, and what was asked says how it went.
                if self.trying.is_some() && self.only_waiting() {
                    self.stored_together(|exec| {
                        (0..exec.slots.len()).try_for_each(|i| {
                            exec.cancel_task(i, SCHEDULER, "a trial waits for nobody")
                        })
                    })?;
                    continue;
                }
                // Going on takes someone who has looked at what it shows.
                if self.preview.is_some() && (!self.held.is_empty() || self.only_waiting()) {
                    return Ok(self.report(RunState::Paused));
                }
                if self.only_waiting() && !self.stays_to_ask(stopping) {
                    return self.leave_waiting();
                }
                if stopping {
                    return Ok(self.report(RunState::Running));
                }
            }
            let wait = self.next_wake().min(self.lease.ttl / 3);
            tokio::select! {
                Some(joined) = self.running.join_next_with_id(), if !self.running.is_empty() => {
                    news.ended.push(joined);
                }
                Some(step) = self.step_receiver.recv() => news.steps.push(step),
                () = tokio::time::sleep(wait) => {}
                () = rung(self.doorbell.as_ref()) => {}
                () = freed(self.workers.as_ref()) => {}
            };
            // Whatever else has come by now is stored with it.
            if !news.ended.is_empty() {
                news.ended
                    .extend(std::iter::from_fn(|| self.running.try_join_next_with_id()));
            }
            if !news.steps.is_empty() {
                news.steps
                    .extend(std::iter::from_fn(|| self.step_receiver.try_recv().ok()));
            }
        }
        self.close()
    }

    /// Makes all that `change` writes one transaction, and none of it when it fails.
    fn stored_together(
        &mut self,
        change: impl FnOnce(&mut Self) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.store.begin()?;
        let stored = change(self).and_then(|()| self.store.commit());
        if stored.is_err() {
            self.store.roll_back();
        }
        stored
    }

    /// Stores what has happened and launches what can run now, all in one transaction,
    /// since a disk takes as long to store one change as many. Nothing outside hears of
    /// a change before it is stored. A body only starts after its attempt is in the
    /// history, and a step only goes on after its answer is.
    fn turn(&mut self, news: News, stopping: bool, has_to_stop: bool) -> Result<(), Error> {
        self.stored_together(|exec| exec.take_turn(news, stopping, has_to_stop))?;
        std::mem::take(&mut self.turn_stored).cancel();
        for step in self.steps_to_tell.drain(..) {
            // Fails only when the attempt was stopped while it waited.
            let _ = step.send(());
        }
        Ok(())
    }

    fn take_turn(&mut self, news: News, stopping: bool, has_to_stop: bool) -> Result<(), Error> {
        self.keep_lease()?;
        for step in news.steps {
            self.save_step(step)?;
        }
        for ended in news.ended {
            self.finish(ended)?;
        }
        self.save_logs()?;
        self.apply_controls()?;
        self.withdraw_spawned()?;
        self.skip_blocked()?;
        if has_to_stop {
            self.stop_running(SCHEDULER, "stopped by shutdown");
        }
        self.looked_at = (Instant::now(), now_ms());
        if stopping || self.paused {
            return Ok(());
        }
        self.launch_ready()?;
        let works = |slot: &Slot| matches!(slot, Slot::Running { asks: false, .. });
        if self.waiting && self.slots.iter().any(works) && !self.ended_early {
            self.go_on()?;
        }
        Ok(())
    }

    /// Records that a run that waited is running again.
    fn go_on(&mut self) -> Result<(), Error> {
        self.waiting = false;
        self.record_run(RunState::Running, Some("resumed"), SCHEDULER)
    }

    fn apply_controls(&mut self) -> Result<(), Error> {
        for ControlRequest {
            id,
            action,
            task,
            output,
            actor,
            reason,
        } in self.store.take_controls(&self.run_id, &self.lease.owner)?
        {
            let name = format!("user:{actor}");
            let actor = Actor {
                name: &name,
                request: Some(id),
            };
            let target = task
                .as_deref()
                .and_then(|t| self.plan.index.get(t).copied());
            match (action, task.is_some()) {
                (Control::Pause | Control::PauseHard, _) => {
                    if !self.paused && !self.run_cancelled {
                        self.paused = true;
                        self.waiting = false;
                        self.record_run(RunState::Paused, None, actor)?;
                    }
                    if action == Control::PauseHard {
                        self.stop_running(actor, "stopped by hard pause");
                    }
                }
                (Control::Resume, _) => {
                    if self.paused && !self.run_cancelled {
                        self.paused = false;
                        self.record_run(RunState::Running, Some("resumed"), actor)?;
                    }
                }
                (Control::Cancel | Control::CancelDownstream, false) => {
                    self.run_cancelled = true;
                    for i in 0..self.slots.len() {
                        self.cancel_task(i, actor, "run cancelled")?;
                    }
                }
                (Control::Cancel | Control::CancelDownstream, true) => {
                    // Limit: an unknown task name is ignored. The CLI validates names first.
                    let Some(i) = target else { continue };
                    self.cancel_task(i, actor, "cancelled")?;
                    if action == Control::CancelDownstream {
                        let reason = format!("downstream of `{}`", self.nodes[i].name);
                        for d in self.plan.downstream(&[i]) {
                            self.cancel_task(d, actor, &reason)?;
                        }
                    }
                }
                (Control::Retry, true) => {
                    let Some(i) = target else { continue };
                    self.retry_task(i, actor)?;
                }
                (Control::Approve, true) => {
                    let Some(i) = target else { continue };
                    self.decide(i, actor, output.as_deref(), Verdict::Pass)?;
                }
                (Control::Reject, true) => {
                    let Some(i) = target else { continue };
                    let reason = reason.unwrap_or_else(|| "no reason given".into());
                    self.decide(i, actor, output.as_deref(), Verdict::Reject(reason))?;
                }
                // Limit: these need a task. The CLI always writes one.
                (Control::Retry | Control::Approve | Control::Reject, false) => {}
            }
        }
        Ok(())
    }

    /// Stops the running attempts and leaves their tasks ready to run again.
    fn stop_running(&mut self, actor: Actor<'_>, reason: &str) {
        for slot in &mut self.slots {
            if let Slot::Running {
                cancel,
                stop: stop @ None,
                ..
            } = slot
            {
                *stop = Some(Stop::Pause(Cause::new(actor, reason)));
                cancel.cancel();
            }
        }
    }

    fn cancel_task(&mut self, i: usize, actor: Actor<'_>, reason: &str) -> Result<(), Error> {
        match &mut self.slots[i] {
            Slot::Pending { next_attempt, .. } => {
                let attempt = next_attempt.saturating_sub(1);
                self.forget_wait(i)?;
                self.slots[i] = Slot::Finished(TaskState::Cancelled);
                self.record_task(i, attempt, TaskState::Cancelled, Some(reason), actor, None)?;
            }
            Slot::Unchecked { attempt, .. }
            | Slot::Waiting { attempt, .. }
            | Slot::Listening { attempt, .. }
            | Slot::Asleep { attempt, .. } => {
                let attempt = *attempt;
                self.forget_wait(i)?;
                self.outputs[i] = None;
                self.slots[i] = Slot::Finished(TaskState::Cancelled);
                self.record_task(i, attempt, TaskState::Cancelled, Some(reason), actor, None)?;
            }
            Slot::Running { cancel, stop, .. } => {
                *stop = Some(Stop::Cancel(Cause::new(actor, reason)));
                cancel.cancel();
            }
            Slot::Mapped { attempt } => {
                let attempt = *attempt;
                self.slots[i] = Slot::Finished(TaskState::Cancelled);
                self.record_task(i, attempt, TaskState::Cancelled, Some(reason), actor, None)?;
                for child in self.children_of(i) {
                    self.cancel_task(child, actor, reason)?;
                }
            }
            Slot::Finished(_) => {}
        }
        Ok(())
    }

    /// Puts a failed or cancelled task back to pending with every task skipped
    /// because of it. Attempts keep counting from the last one. Retrying a
    /// mapped task or a flow retries what did not succeed inside it.
    /// Limit: an instance whose failure was tolerated stays failed once its
    /// mapped task succeeded, since other tasks may have read the list.
    fn retry_task(&mut self, i: usize, actor: Actor<'_>) -> Result<(), Error> {
        let retryable = matches!(
            self.slots[i],
            Slot::Finished(TaskState::Failed | TaskState::Cancelled)
        );
        let settled = self.nodes[i]
            .instance_of
            .as_ref()
            .is_some_and(|(group, _)| self.succeeded(*group));
        if !retryable || settled || self.run_cancelled {
            return Ok(());
        }
        let last_attempts: HashMap<String, u32> = self
            .store
            .task_states(&self.run_id)?
            .into_iter()
            .map(|t| (t.task, t.attempt))
            .collect();

        let mut reopened = self.with_unsuccessful_inside(i);
        let mut seen: HashSet<usize> = reopened.iter().copied().collect();
        let owners = self.owners_of(i);
        for d in self.plan.downstream(&reopened) {
            if self.nodes[d].withdrawn || !matches!(self.slots[d], Slot::Finished(_)) {
                continue;
            }
            // Skipped tasks run again, and so do tasks that ran because of
            // how their dependencies ended, since that is about to change.
            let skipped = matches!(self.slots[d], Slot::Finished(TaskState::Skipped));
            let has_rule = self.nodes[d].task.run_if != RunIf::AllSucceeded;
            if !(skipped || has_rule || owners.contains(&d)) || !seen.insert(d) {
                continue;
            }
            reopened.push(d);
            // The tasks of a flow that never started were skipped with it.
            if self.nodes[d].task.inner.is_some() && self.nodes[d].inner_params.is_none() {
                let inside = self.with_unsuccessful_inside(d);
                reopened.extend(inside.into_iter().filter(|&task| seen.insert(task)));
            }
        }
        let because = format!("retry of `{}`", self.nodes[i].name);
        for task in reopened {
            let last = last_attempts.get(&self.nodes[task].name);
            let attempt = last.copied().unwrap_or(0);
            let reason = if task == i { "retried" } else { &because };
            self.nodes[task].admitted = false;
            if let Some(limits) = self.nodes[task].task.budget {
                self.reset_account(task, limits, Spent::default());
            }
            // It has its list or its params already, so it goes back to what
            // it started.
            if self.nodes[task].has_started_others() {
                let attempt = attempt + 1;
                self.slots[task] = Slot::Mapped { attempt };
                self.record_task(task, attempt, TaskState::Running, Some(reason), actor, None)?;
                continue;
            }
            self.forget_wait(task)?;
            self.slots[task] = Slot::Pending {
                next_attempt: attempt + 1,
                tries: Tries::default(),
                not_before: None,
            };
            self.record_task(task, attempt, TaskState::Pending, Some(reason), actor, None)?;
        }
        Ok(())
    }

    /// Task `i` and every instance or task inside it that did not succeed.
    fn with_unsuccessful_inside(&self, i: usize) -> Vec<usize> {
        let mut found = vec![i];
        let mut next = 0;
        while let Some(&task) = found.get(next) {
            let children = self.children_of(task).into_iter();
            found.extend(children.filter(|&child| self.ended_badly(child)));
            next += 1;
        }
        found
    }

    /// The instances of task `i`, or the tasks of the flow it stands for.
    fn children_of(&self, i: usize) -> Vec<usize> {
        if self.nodes[i].task.inner.is_none() {
            return self.instances_of(i);
        }
        (0..self.plan.tasks.len())
            .filter(|&task| self.nodes[task].parent == Some(i))
            .collect()
    }

    /// The tasks that contain `i`, from the closest one out: the mapped or
    /// spawned task it is an instance of, and the flows around it.
    fn owners_of(&self, i: usize) -> Vec<usize> {
        let group = self.nodes[i].instance_of.as_ref().map(|(group, _)| *group);
        let mut owners: Vec<usize> = group.into_iter().collect();
        owners.extend(self.flows_around(i));
        owners
    }

    /// The tasks that stand for the flows around `i`, the closest one first.
    fn flows_around(&self, i: usize) -> impl Iterator<Item = usize> {
        std::iter::successors(self.nodes[i].parent, |&flow| self.nodes[flow].parent)
    }

    /// The position of the task called `name` in the flow of task `i`.
    fn sibling(&self, i: usize, name: &str) -> Option<usize> {
        let found = match self.nodes[i].parent {
            Some(flow) => {
                let name = format!("{}/{name}", self.nodes[flow].name);
                self.plan.index.get(&name)
            }
            None => self.plan.index.get(name),
        };
        found.copied()
    }

    /// What the other tasks of its flow call task `i`.
    fn local_name(&self, i: usize) -> &str {
        let node = &self.nodes[i];
        match node.parent {
            Some(flow) => &node.name[self.nodes[flow].name.len() + 1..],
            None => &node.name,
        }
    }

    /// The params that task `i` reads, those of the run or of its inner flow.
    fn params_of(&self, i: usize) -> Arc<Value> {
        let flow = self.nodes[i].parent;
        let inner = flow.and_then(|flow| self.nodes[flow].inner_params.as_ref());
        Arc::clone(inner.unwrap_or(&self.params))
    }

    /// Whether the flow around task `i` is running, for one inside another.
    fn flow_started(&self, i: usize) -> bool {
        self.nodes[i]
            .parent
            .is_none_or(|flow| matches!(self.slots[flow], Slot::Mapped { .. }))
    }

    /// Whether the inner flows around task `i` allow one more running task.
    /// The limit of the outermost flow is checked for the run as a whole.
    fn within_inner_limits(&self, i: usize) -> bool {
        self.flows_around(i).all(|flow| {
            let limit = self.nodes[flow].task.inner.as_ref();
            let running = self
                .ids
                .values()
                .filter(|&&other| self.is_inside(other, flow));
            limit.is_none_or(|inner| running.count() < inner.flow.max_parallel)
        })
    }

    fn is_inside(&self, i: usize, flow: usize) -> bool {
        self.flows_around(i).any(|around| around == flow)
    }

    /// How many instances can still join the flow of task `i`, and the limit
    /// that says so, which may be the one of a flow around it.
    fn room_for_instances(&self, i: usize) -> (usize, usize) {
        let instances = self.plan.tasks.len()..self.nodes.len();
        let limit = self.flow.max_instances;
        let mut tightest = (limit.saturating_sub(instances.len()), limit);
        for flow in self.flows_around(i) {
            let Some(inner) = &self.nodes[flow].task.inner else {
                continue;
            };
            let inside = instances.clone().filter(|&n| self.is_inside(n, flow));
            let limit = inner.flow.max_instances;
            let room = limit.saturating_sub(inside.count());
            tightest = tightest.min((room, limit));
        }
        tightest
    }

    /// What did not succeed among the dependencies of task `i`, with state and
    /// last reason, the tolerated instances of a mapped one included.
    fn failures_of(&self, i: usize) -> Result<BTreeMap<String, String>, Error> {
        let mut failures = BTreeMap::new();
        for &d in &self.plan.deps[i] {
            if self.reads(i, d) {
                failures.extend(self.nodes[d].tolerated.clone());
            }
        }
        // Only a task that runs after any of several gets here with one, and
        // it may fail at any moment, so it is no part of what the task read.
        if self.nodes[i].task.run_if == RunIf::AllSucceeded {
            return Ok(failures);
        }
        let mut ended_badly = self.plan.deps[i].clone();
        ended_badly.retain(|&d| self.ended_badly(d));
        if !ended_badly.is_empty() {
            let history = self.store.history(&self.run_id)?;
            failures.extend(self.explain(&ended_badly, &history));
        }
        Ok(failures)
    }

    fn ended_badly(&self, i: usize) -> bool {
        matches!(self.slots[i], Slot::Finished(state) if !state.succeeded())
    }

    /// The instances of task `i` that ended without succeeding.
    fn unsuccessful(&self, i: usize) -> Vec<usize> {
        let mut instances = self.instances_of(i);
        instances.retain(|&instance| self.ended_badly(instance));
        instances
    }

    /// What the tasks next to them call each of `tasks`, with its last state
    /// and reason.
    fn explain(&self, tasks: &[usize], history: &[HistoryEntry]) -> BTreeMap<String, String> {
        let names: HashMap<&str, &str> = tasks
            .iter()
            .map(|&i| (self.nodes[i].name.as_str(), self.local_name(i)))
            .collect();
        let mut why = BTreeMap::new();
        for entry in history {
            let Some(&name) = entry.task.as_deref().and_then(|name| names.get(name)) else {
                continue;
            };
            let state = &entry.state;
            let text = match &entry.reason {
                Some(reason) => format!("{state}: {reason}"),
                None => state.clone(),
            };
            why.insert(name.to_owned(), text);
        }
        why
    }

    /// Marks as skipped every pending task with a dependency that finished
    /// without succeeding. Topological order lets skips cascade in one pass.
    fn skip_blocked(&mut self) -> Result<(), Error> {
        for pos in 0..self.plan.order.len() {
            let i = self.plan.order[pos];
            let Slot::Pending { next_attempt, .. } = self.slots[i] else {
                continue;
            };
            if let Some(flow) = self.nodes[i].parent
                && !self.flow_started(i)
            {
                if let Slot::Finished(state) = self.slots[flow] {
                    let reason = format!("needs `{}`, which is {state}", self.nodes[flow].name);
                    self.skip(i, next_attempt, &reason)?;
                }
                continue;
            }
            let deps = &self.plan.deps[i];
            let ended_badly = |d: usize| match self.slots[d] {
                Slot::Finished(state) if !state.succeeded() => Some((d, state)),
                _ => None,
            };
            let not_succeeded = deps
                .iter()
                .filter(|&&d| !self.is_optional(i, d))
                .find_map(|&d| ended_badly(d));
            let hopeless = self.plan.any_of[i]
                .iter()
                .find(|group| group.iter().all(|&d| ended_badly(d).is_some()));
            let all_ended = deps
                .iter()
                .all(|&d| matches!(self.slots[d], Slot::Finished(_)));
            // A spawned task waits for all of them, since those that succeed
            // may still spawn instances of it.
            if self.nodes[i].is_spawned_group() && !all_ended {
                continue;
            }
            let skip = match self.nodes[i].task.run_if {
                RunIf::AllSucceeded => not_succeeded
                    .map(|(d, state)| format!("needs `{}`, which is {state}", self.nodes[d].name))
                    .or_else(|| hopeless.map(|group| self.none_succeeded(group))),
                RunIf::AllDone => None,
                RunIf::AnyFailed => (all_ended && not_succeeded.is_none())
                    .then(|| "every dependency succeeded".to_string()),
            };
            if let Some(reason) = skip {
                self.skip(i, next_attempt, &reason)?;
            }
        }
        Ok(())
    }

    fn skip(&mut self, i: usize, next_attempt: u32, reason: &str) -> Result<(), Error> {
        self.slots[i] = Slot::Finished(TaskState::Skipped);
        let attempt = next_attempt.saturating_sub(1);
        self.record_task(
            i,
            attempt,
            TaskState::Skipped,
            Some(reason),
            SCHEDULER,
            None,
        )
    }

    fn launch_ready(&mut self) -> Result<(), Error> {
        self.full_pools.clear();
        let mut pos = 0;
        while pos < self.plan.order.len() && self.running.len() < self.flow.max_parallel {
            let i = self.plan.order[pos];
            let task = self.nodes[i].task;
            if let (Some(map), None, Slot::Pending { next_attempt, .. }) =
                (&task.map, &self.nodes[i].instance_of, &self.slots[i])
            {
                let attempt = *next_attempt;
                if self.deps_ready(i) && self.admit(i, attempt)? {
                    // The instances go in before it, so `pos` now points at
                    // the first one.
                    self.expand(i, attempt, map)?;
                } else {
                    pos += 1;
                }
                continue;
            }
            if let (true, Slot::Pending { next_attempt, .. }) =
                (self.nodes[i].is_spawned_group(), &self.slots[i])
            {
                let attempt = *next_attempt;
                if self.deps_ready(i) {
                    // Nothing was spawned, so it settles with an empty list.
                    self.slots[i] = Slot::Mapped { attempt };
                    self.record_task(i, attempt, TaskState::Running, None, SCHEDULER, None)?;
                } else {
                    pos += 1;
                }
                continue;
            }
            pos += 1;
            if self.held.contains(&i) {
                continue;
            }
            if let (Some(inner), Slot::Pending { next_attempt, .. }) = (&task.inner, &self.slots[i])
            {
                let attempt = *next_attempt;
                if self.deps_ready(i) && self.admit(i, attempt)? {
                    self.start_flow(i, attempt, inner)?;
                }
                continue;
            }
            match self.slots[i] {
                Slot::Pending {
                    next_attempt,
                    tries,
                    not_before,
                } if self.within_inner_limits(i) => {
                    self.launch_body(i, next_attempt, tries, not_before)?;
                }
                Slot::Listening { attempt, tries }
                    if self.store.has_heard(&self.run_id, &self.nodes[i].name)? =>
                {
                    self.slots[i] = Slot::Pending {
                        next_attempt: attempt,
                        tries,
                        not_before: None,
                    };
                    self.launch_body(i, attempt, tries, None)?;
                }
                Slot::Asleep {
                    attempt,
                    tries,
                    next_at,
                } if next_at <= now_ms() && self.within_inner_limits(i) => {
                    self.launch_body(i, attempt, tries, None)?;
                }
                Slot::Unchecked { attempt, tries, .. } if self.within_inner_limits(i) => {
                    self.launch_verifiers(i, attempt, tries)?;
                }
                Slot::Mapped { attempt } => match &task.inner {
                    Some(inner) => self.settle_flow(i, attempt, inner)?,
                    None => self.settle(i, attempt)?,
                },
                _ => continue,
            }
            // The flow around it comes earlier in the order, and what this end skips
            // is decided before anything starts, so both need another pass.
            if matches!(self.slots[i], Slot::Finished(_)) {
                self.ended_early = true;
            }
        }
        Ok(())
    }

    /// Whether task `i` can run without its dependency `d`, as long as another
    /// one of the same group succeeds.
    fn is_optional(&self, i: usize, d: usize) -> bool {
        let in_group = self.plan.any_of[i].iter().any(|group| group.contains(&d));
        let name = self.local_name(d);
        in_group && !self.nodes[i].task.after.iter().any(|dep| dep == name)
    }

    /// Whether task `i` counts with dependency `d`, which it does not when it
    /// started without waiting for it.
    fn reads(&self, i: usize, d: usize) -> bool {
        let group = self.nodes[i].instance_of.as_ref().map(|(group, _)| *group);
        !self.is_optional(i, d) || self.nodes[group.unwrap_or(i)].had.contains(&d)
    }

    fn succeeded(&self, i: usize) -> bool {
        matches!(self.slots[i], Slot::Finished(state) if state.succeeded())
    }

    fn none_succeeded(&self, group: &[usize]) -> String {
        let names: Vec<String> = group
            .iter()
            .map(|&d| format!("`{}`", self.nodes[d].name))
            .collect();
        format!("needs one of {}, and none succeeded", names.join(", "))
    }

    /// Whether the conditions of task `i` let it run, now that its
    /// dependencies do. Otherwise the task ends here, skipped or failed by an
    /// error in a condition.
    fn admit(&mut self, i: usize, attempt: u32) -> Result<bool, Error> {
        if self.nodes[i].admitted || self.nodes[i].instance_of.is_some() {
            return Ok(true);
        }
        let task = self.nodes[i].task;
        if task.after_changed.is_empty() && task.conditions.is_empty() {
            self.nodes[i].admitted = true;
            return Ok(true);
        }
        // Conditions are code of the flow and earlier runs may be many, so others can
        // write in the store meanwhile.
        self.store.commit()?;
        let ended = self.ended_by_conditions(i)?;
        self.store.begin()?;
        let Some((state, reason)) = ended else {
            self.nodes[i].admitted = true;
            return Ok(true);
        };
        // A skipped task made no attempt, and a failed one counts as one.
        let attempt = match state {
            TaskState::Failed => {
                tracing::error!(run = %self.run_id, task = %self.nodes[i].name, error = %reason, "task failed");
                attempt
            }
            _ => attempt.saturating_sub(1),
        };
        self.ended_early = true;
        self.slots[i] = Slot::Finished(state);
        self.record_task(i, attempt, state, Some(&reason), SCHEDULER, None)?;
        Ok(false)
    }

    /// The state and the reason that task `i` ends with when a condition does not hold.
    fn ended_by_conditions(&mut self, i: usize) -> Result<Option<(TaskState, String)>, Error> {
        let task = self.nodes[i].task;
        let mut ended = None;
        for dep in &task.after_changed {
            let Some(d) = self.sibling(i, dep) else {
                continue;
            };
            let dep = &self.nodes[d].name;
            if !self.succeeded(d) {
                ended = Some((
                    TaskState::Skipped,
                    format!("`{dep}` has no output to compare"),
                ));
                break;
            }
            if let Some(run) = self.store.same_output_before(&self.run_id, dep)? {
                let reason = format!("`{dep}` did not change since run {run}");
                ended = Some((TaskState::Skipped, reason));
                break;
            }
        }
        if ended.is_none() && !task.conditions.is_empty() {
            self.nodes[i].had = self.succeeded_of(i);
            let (inputs, params) = (self.inputs_of(i), self.params_of(i));
            ended = task.conditions.iter().find_map(|condition| {
                match condition.holds(&inputs, &params) {
                    Ok(true) => None,
                    Ok(false) => {
                        Some((TaskState::Skipped, format!("`{}` is false", condition.name)))
                    }
                    Err(err) => Some((TaskState::Failed, err.to_string())),
                }
            });
        }
        Ok(ended)
    }

    /// The dependencies of task `i` that have succeeded so far.
    fn succeeded_of(&self, i: usize) -> Vec<usize> {
        let deps = self.plan.deps[i].iter().copied();
        deps.filter(|&d| self.succeeded(d)).collect()
    }

    /// Finds in the history which tasks passed their conditions, and what the
    /// last attempt of those that run after any of several could read.
    fn restore_admitted(&mut self, history: &[HistoryEntry]) {
        let mut succeeded = vec![false; self.nodes.len()];
        for entry in history {
            let Some(&i) = entry
                .task
                .as_ref()
                .and_then(|task| self.plan.index.get(task))
            else {
                continue;
            };
            let Ok(state) = entry.state.parse::<TaskState>() else {
                continue;
            };
            succeeded[i] = state.succeeded();
            match state {
                TaskState::Waiting => self.nodes[i].admitted = true,
                TaskState::Running => {
                    self.nodes[i].admitted = true;
                    // A mapped task that is retried keeps its list, and a flow
                    // its params, and this entry carries none.
                    if self.nodes[i].has_started_others() && entry.output.is_none() {
                        continue;
                    }
                    let deps = self.plan.deps[i].iter().copied();
                    self.nodes[i].had = deps.filter(|&d| succeeded[d]).collect();
                }
                TaskState::Failed | TaskState::Cancelled | TaskState::Skipped => {
                    self.nodes[i].admitted = false;
                }
                _ => {}
            }
        }
    }

    /// Whether the dependencies of task `i` ended in a way that lets it run.
    fn deps_ready(&self, i: usize) -> bool {
        if !self.flow_started(i) {
            return false;
        }
        let one_of_each = self.plan.any_of[i]
            .iter()
            .all(|group| group.iter().any(|&d| self.succeeded(d)));
        let required = self.plan.deps[i]
            .iter()
            .filter(|&&d| !self.is_optional(i, d));
        // Otherwise it is about to be skipped.
        let has_its_failure = self.nodes[i].task.run_if != RunIf::AnyFailed
            || required.clone().any(|&d| !self.succeeded(d));
        one_of_each
            && has_its_failure
            && required
                .into_iter()
                .all(|&d| match (self.nodes[i].task.run_if, &self.slots[d]) {
                    (RunIf::AllSucceeded, Slot::Finished(state)) => state.succeeded(),
                    (RunIf::AllDone | RunIf::AnyFailed, Slot::Finished(_)) => true,
                    _ => false,
                })
    }

    /// Creates the instances of mapped task `i`, one per element of its list.
    /// The task is `running` from then on, with the list as its output, so a
    /// resume finds the same elements whatever happens to the task they came
    /// from.
    fn expand(&mut self, i: usize, attempt: u32, map: &Map) -> Result<(), Error> {
        let list = self
            .sibling(i, &map.over)
            .and_then(|over| self.outputs[over].clone())
            .unwrap_or(Value::Null);
        let expanded = self
            .elements_of(i, map, &list)
            .and_then(|elements| Ok((map.names(&self.nodes[i].name, &elements)?, elements)));
        let (names, elements) = match expanded {
            Ok(expanded) => expanded,
            Err(err) => {
                let reason = err.to_string();
                return self.end_mapped(i, attempt, TaskState::Failed, &reason);
            }
        };
        self.nodes[i].had = self.succeeded_of(i);
        let (hash, _) = self.store.put_blob(&self.run_id, &list)?;
        let transition = |name, attempt, state: TaskState, output| Transition {
            run_id: &self.run_id,
            task: Some(name),
            attempt,
            state: state.as_str(),
            reason: None,
            actor: SCHEDULER,
            output,
            labels: self.labels_of(i, state),
        };
        let mut transitions = vec![transition(
            self.nodes[i].name.as_str(),
            attempt,
            TaskState::Running,
            Some(hash.as_str()),
        )];
        transitions.extend(
            names
                .iter()
                .map(|name| transition(name.as_str(), 0, TaskState::Pending, None)),
        );
        self.store
            .record_all(&self.run_id, &transitions, &self.lease.owner)?;
        self.add_instances(i, names, elements);
        self.slots[i] = Slot::Mapped { attempt };
        Ok(())
    }

    /// The elements of the list mapped task `i` runs over.
    fn elements_of(&self, i: usize, map: &Map, list: &Value) -> Result<Vec<Value>, TaskError> {
        let Value::Array(elements) = list else {
            return Err(TaskError::fatal(format!(
                "needs a list from `{}`, which returned {}",
                map.over,
                kind_of(list)
            )));
        };
        let (room, limit) = self.room_for_instances(i);
        if elements.len() > room {
            return Err(TaskError::fatal(format!(
                "`{}` returned {} elements, and with them the run would have more than {limit} instances, the limit of the flow",
                map.over,
                elements.len()
            )));
        }
        tracing::debug!(run = %self.run_id, task = %self.nodes[i].name, instances = elements.len(), "mapped");
        Ok(elements.clone())
    }

    fn add_instances(&mut self, group: usize, names: Vec<String>, elements: Vec<Value>) {
        let before = self.plan.deps[group].clone();
        let instances = self.plan.add_instances(group, &before, &names);
        for (name, element) in names.into_iter().zip(elements) {
            self.push_instance(group, name, element);
        }
        self.nodes[group].instances = Some(instances);
    }

    fn push_instance(&mut self, group: usize, name: String, element: Value) {
        let mut node = Node::new(&self.plan.tasks[group]);
        node.name = name;
        node.instance_of = Some((group, element));
        self.nodes.push(node);
        self.slots.push(Slot::fresh());
        self.outputs.push(None);
    }

    /// The instances of task `i` that count.
    fn instances_of(&self, i: usize) -> Vec<usize> {
        let instances = self.nodes[i].instances.iter().flatten().copied();
        instances.filter(|&n| !self.nodes[n].withdrawn).collect()
    }

    /// Names and stores what an attempt of task `i` spawned.
    fn new_instances(&self, i: usize, spawned: Vec<Request>) -> Result<Vec<NewInstance>, Error> {
        if spawned.is_empty() {
            return Ok(Vec::new());
        }
        let hashes = self
            .store
            .put_blobs(&self.run_id, spawned.iter().map(|(_, input)| input))?;
        let mut added: HashMap<usize, usize> = HashMap::new();
        let mut children = Vec::with_capacity(spawned.len());
        for ((task, input), hash) in spawned.into_iter().zip(hashes) {
            let group = self
                .sibling(i, &task)
                .ok_or_else(|| Error::Corrupt(format!("spawned unknown task `{task}`")))?;
            let so_far = self.nodes[group].instances.as_ref().map_or(0, Vec::len);
            let added = added.entry(group).or_default();
            children.push(NewInstance {
                group,
                name: format!("{}[{}]", self.nodes[group].name, so_far + *added),
                input,
                hash,
            });
            *added += 1;
        }
        Ok(children)
    }

    /// Adds to the graph what task `creator` spawned. Each instance runs after
    /// it and after the other dependencies of its own task.
    fn add_spawned(&mut self, creator: usize, children: Vec<NewInstance>) {
        let mut by_group: BTreeMap<usize, Vec<NewInstance>> = BTreeMap::new();
        for child in children {
            by_group.entry(child.group).or_default().push(child);
        }
        for (group, children) in by_group {
            let mut before = vec![creator];
            for dep in &self.nodes[group].task.after {
                if let Some(dep) = self.sibling(group, dep)
                    && !before.contains(&dep)
                {
                    before.push(dep);
                }
            }
            let names: Vec<String> = children.iter().map(|child| child.name.clone()).collect();
            let added = self.plan.add_instances(group, &before, &names);
            for (&i, child) in added.iter().zip(children) {
                self.push_instance(group, child.name, child.input);
                self.nodes[i].spawned_by = Some(creator);
            }
            self.nodes[group]
                .instances
                .get_or_insert_default()
                .extend(added);
        }
    }

    /// Records that task `i` is done together with what it spawned, so that a
    /// crash never keeps one without the other.
    fn record_spawned(
        &mut self,
        i: usize,
        attempt: u32,
        note: Option<&str>,
        hash: &str,
        children: Vec<NewInstance>,
    ) -> Result<(), Error> {
        let actor = format!("{SPAWNED_BY}{}", self.nodes[i].name);
        let mut transitions = vec![Transition {
            run_id: &self.run_id,
            task: Some(&self.nodes[i].name),
            attempt,
            state: TaskState::Done.as_str(),
            reason: note,
            actor: SCHEDULER,
            output: Some(hash),
            labels: self.labels_of(i, TaskState::Done),
        }];
        let mut opened: BTreeMap<usize, u32> = BTreeMap::new();
        for child in &children {
            // A spawned task is `running` from its first instance on.
            if let Slot::Pending { next_attempt, .. } = self.slots[child.group]
                && opened.insert(child.group, next_attempt).is_none()
            {
                transitions.push(Transition {
                    run_id: &self.run_id,
                    task: Some(&self.nodes[child.group].name),
                    attempt: next_attempt,
                    state: TaskState::Running.as_str(),
                    reason: None,
                    actor: Actor::named(&actor),
                    output: None,
                    labels: self.labels_of(child.group, TaskState::Running),
                });
            }
            transitions.push(Transition {
                run_id: &self.run_id,
                task: Some(&child.name),
                attempt: 0,
                state: TaskState::Pending.as_str(),
                reason: None,
                actor: Actor::named(&actor),
                output: Some(&child.hash),
                labels: self.labels_of(child.group, TaskState::Pending),
            });
        }
        self.store
            .record_all(&self.run_id, &transitions, &self.lease.owner)?;
        for (group, attempt) in opened {
            self.slots[group] = Slot::Mapped { attempt };
        }
        let first = self.nodes.len();
        self.add_spawned(i, children);
        // Someone cancelled the spawned task before it had these.
        for child in first..self.nodes.len() {
            if let Some((group, _)) = self.nodes[child].instance_of
                && matches!(self.slots[group], Slot::Finished(_))
            {
                let reason = format!("`{}` was cancelled", self.nodes[group].name);
                self.cancel_task(child, SCHEDULER, &reason)?;
            }
        }
        Ok(())
    }

    /// Sets aside what a task spawned when its output was rejected or it was
    /// cancelled after all. None of it has started, since it waits for that
    /// task to succeed.
    fn withdraw_spawned(&mut self) -> Result<(), Error> {
        for i in 0..self.nodes.len() {
            let may_succeed = match self.slots[i] {
                Slot::Unchecked { .. }
                | Slot::Waiting { .. }
                | Slot::Listening { .. }
                | Slot::Asleep { .. } => true,
                Slot::Running { ref checking, .. } => checking.is_some(),
                Slot::Finished(state) => state.succeeded(),
                Slot::Pending { .. } | Slot::Mapped { .. } => false,
            };
            if !self.nodes[i].spawns || may_succeed {
                continue;
            }
            let children: Vec<usize> = (0..self.nodes.len())
                .filter(|&n| self.nodes[n].spawned_by == Some(i) && !self.nodes[n].withdrawn)
                .collect();
            let creator = &self.nodes[i].name;
            let actor = format!("{SPAWNED_BY}{creator}");
            let reason = format!("spawned by an attempt of `{creator}` that did not succeed");
            let transitions: Vec<Transition> = children
                .iter()
                .map(|&child| Transition {
                    run_id: &self.run_id,
                    task: Some(&self.nodes[child].name),
                    attempt: 0,
                    state: TaskState::Skipped.as_str(),
                    reason: Some(&reason),
                    actor: Actor::named(&actor),
                    output: None,
                    labels: self.labels_of(child, TaskState::Skipped),
                })
                .collect();
            self.store
                .record_all(&self.run_id, &transitions, &self.lease.owner)?;
            for child in children {
                self.nodes[child].withdrawn = true;
                self.slots[child] = Slot::Finished(TaskState::Skipped);
            }
            self.nodes[i].spawns = false;
        }
        Ok(())
    }

    /// Brings back what the tasks of the run spawned in earlier executions,
    /// in the order they did.
    fn restore_spawned(&mut self, history: &[HistoryEntry]) -> Result<(), Error> {
        for entry in history {
            let (Some(task), Some(creator)) =
                (entry.task.as_deref(), entry.actor.strip_prefix(SPAWNED_BY))
            else {
                continue;
            };
            if entry.state == TaskState::Skipped.as_str() {
                if let Some(&child) = self.plan.index.get(task) {
                    self.nodes[child].withdrawn = true;
                }
                continue;
            }
            // The other row it makes is the one that opens the spawned task.
            let Some(hash) = entry.output.as_deref() else {
                continue;
            };
            let group = task
                .rsplit_once('[')
                .and_then(|(group, _)| self.plan.index.get(group).copied());
            let creator = self.plan.index.get(creator).copied();
            let (Some(group), Some(creator)) = (group, creator) else {
                return Err(Error::InvalidFlow(format!(
                    "run {} has spawned task `{task}`, not in the flow",
                    self.run_id
                )));
            };
            let input = self.store.get_blob(&self.run_id, hash)?;
            let child = NewInstance {
                group,
                name: task.to_owned(),
                input,
                hash: hash.to_owned(),
            };
            self.add_spawned(creator, vec![child]);
        }
        for i in 0..self.nodes.len() {
            if let Some(creator) = self.nodes[i].spawned_by
                && !self.nodes[i].withdrawn
            {
                self.nodes[creator].spawns = true;
            }
        }
        Ok(())
    }

    /// Brings back the instances that an earlier execution of the run made,
    /// from the list and the names it recorded.
    fn restore_instances(&mut self, history: &[HistoryEntry]) -> Result<(), Error> {
        for group in 0..self.plan.tasks.len() {
            let mapped = &self.nodes[group].name;
            if self.nodes[group].task.map.is_none() {
                continue;
            }
            let Some(list) = history.iter().find_map(|entry| {
                let running = entry.state == TaskState::Running.as_str();
                (running && entry.task.as_ref() == Some(mapped))
                    .then_some(entry.output.as_deref())
                    .flatten()
            }) else {
                continue;
            };
            let mut seen = HashSet::new();
            let names: Vec<String> = history
                .iter()
                .filter_map(|entry| entry.task.as_deref())
                .filter(|task| is_instance(task, mapped) && seen.insert(*task))
                .map(String::from)
                .collect();
            match self.store.get_blob(&self.run_id, list)? {
                Value::Array(elements) if elements.len() == names.len() => {
                    self.add_instances(group, names, elements);
                }
                _ => {
                    return Err(Error::Corrupt(format!(
                        "the list of mapped task {mapped} does not match its instances"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Ends task `i` once all its instances ended, with the list of their
    /// outputs, unless more of them failed than it tolerates.
    fn settle(&mut self, i: usize, attempt: u32) -> Result<(), Error> {
        let task = self.nodes[i].task;
        let instances = self.instances_of(i);
        // The tasks that spawn it may still add instances while they run.
        let mut failed_dep = None;
        for &d in self.plan.deps[i]
            .iter()
            .filter(|&&d| d < self.plan.tasks.len() && !self.is_optional(i, d))
        {
            match self.slots[d] {
                Slot::Finished(state) if state.succeeded() => {}
                Slot::Finished(state) => failed_dep = failed_dep.or(Some((d, state))),
                _ => return Ok(()),
            }
        }
        let mut outputs = Vec::with_capacity(instances.len());
        let mut unsuccessful = Vec::new();
        for &instance in &instances {
            match self.slots[instance] {
                Slot::Finished(state) if state.succeeded() => {}
                Slot::Finished(state) => unsuccessful.push((instance, state)),
                _ => return Ok(()),
            }
        }
        if let Some((d, state)) = failed_dep {
            let reason = format!("needs `{}`, which is {state}", self.nodes[d].name);
            return self.end_mapped(i, attempt, TaskState::Skipped, &reason);
        }
        for &instance in &instances {
            outputs.extend(self.outputs[instance].clone());
        }
        let summary = unsuccessful.first().map(|(first, state)| {
            format!(
                "{} of {} instances did not succeed, the first is `{}`, which is {state}",
                unsuccessful.len(),
                instances.len(),
                self.nodes[*first].name
            )
        });
        if let Some(summary) = &summary
            && unsuccessful.len() > task.tolerated()
        {
            let only_cancelled = unsuccessful
                .iter()
                .all(|(_, state)| *state == TaskState::Cancelled);
            let state = if only_cancelled {
                TaskState::Cancelled
            } else {
                TaskState::Failed
            };
            return self.end_mapped(i, attempt, state, summary);
        }
        if summary.is_some() {
            let history = self.store.history(&self.run_id)?;
            self.nodes[i].tolerated = self.explain(&self.unsuccessful(i), &history);
        }
        let output = Value::Array(outputs);
        if too_deep(&output) {
            return self.end_mapped(i, attempt, TaskState::Failed, &too_deep_note());
        }
        let (hash, _) = self.store.put_blob(&self.run_id, &output)?;
        self.outputs[i] = Some(output);
        let state = if task.checked() {
            TaskState::Verified
        } else {
            TaskState::Done
        };
        self.slots[i] = Slot::Finished(state);
        self.record_task(
            i,
            attempt,
            state,
            summary.as_deref(),
            SCHEDULER,
            Some(&hash),
        )
    }

    /// Starts the flow that task `i` stands for, whose tasks were waiting for
    /// this. The task is `running` from then on, with the params of the flow as
    /// its output, so a resume finds the same ones.
    fn start_flow(&mut self, i: usize, attempt: u32, inner: &Inner) -> Result<(), Error> {
        self.nodes[i].had = self.succeeded_of(i);
        let outer = self.params_of(i);
        let made = self.nodes[i]
            .task
            .params_for_inner(&self.inputs_of(i), &outer);
        let params = match made {
            Ok(params) if too_deep(&params) => {
                return self.end_mapped(i, attempt, TaskState::Failed, &too_deep_note());
            }
            Ok(params) => params,
            Err(err) => {
                return self.end_mapped(i, attempt, TaskState::Failed, &err.to_string());
            }
        };
        tracing::debug!(run = %self.run_id, task = %self.nodes[i].name, flow = %inner.flow.name, "started a flow");
        let (hash, _) = self.store.put_blob(&self.run_id, &params)?;
        self.nodes[i].inner_params = Some(Arc::new(params));
        self.slots[i] = Slot::Mapped { attempt };
        self.record_task(i, attempt, TaskState::Running, None, SCHEDULER, Some(&hash))
    }

    /// Ends task `i` once every task of its flow ended, as that flow would
    /// have ended by itself, with the output of the task that gives it one.
    fn settle_flow(&mut self, i: usize, attempt: u32, inner: &Inner) -> Result<(), Error> {
        let mut ended = Vec::new();
        for task in self.children_of(i) {
            match self.slots[task] {
                Slot::Finished(state) => ended.push((task, state)),
                _ => return Ok(()),
            }
        }
        let result = ended
            .iter()
            .find(|(task, _)| self.nodes[*task].task.name == inner.result)
            .copied()
            .ok_or_else(|| Error::Corrupt("the flow lost its result".into()))?;
        let first = |wanted| ended.iter().copied().find(|(_, state)| *state == wanted);
        let (task, state) = first(TaskState::Failed)
            .or_else(|| first(TaskState::Cancelled))
            .unwrap_or(result);
        if !state.succeeded() {
            let reason = format!("needs `{}`, which is {state}", self.nodes[task].name);
            return self.end_mapped(i, attempt, state, &reason);
        }
        let output = self.outputs[task].clone().unwrap_or(Value::Null);
        let (hash, _) = self.store.put_blob(&self.run_id, &output)?;
        self.outputs[i] = Some(output);
        self.slots[i] = Slot::Finished(state);
        self.record_task(i, attempt, state, None, SCHEDULER, Some(&hash))
    }

    /// Brings back the params that each inner flow started with.
    fn restore_inner_flows(&mut self, history: &[HistoryEntry]) -> Result<(), Error> {
        for entry in history {
            let task = entry
                .task
                .as_ref()
                .and_then(|name| self.plan.index.get(name));
            let (Some(&i), Some(hash)) = (task, &entry.output) else {
                continue;
            };
            let started = entry.state == TaskState::Running.as_str();
            if started && self.nodes[i].task.inner.is_some() {
                let params = self.store.get_blob(&self.run_id, hash)?;
                self.nodes[i].inner_params = Some(Arc::new(params));
            }
        }
        Ok(())
    }

    /// Ends task `i`, which has instances or is a flow, without an output.
    fn end_mapped(
        &mut self,
        i: usize,
        attempt: u32,
        state: TaskState,
        reason: &str,
    ) -> Result<(), Error> {
        tracing::error!(run = %self.run_id, task = %self.nodes[i].name, error = %reason, "task {state}");
        self.ended_early = true;
        self.slots[i] = Slot::Finished(state);
        self.record_task(i, attempt, state, Some(reason), SCHEDULER, None)
    }

    /// Outputs of the dependencies of task `i`, `null` for those that did not
    /// succeed. An instance has its element in place of the list or of the task
    /// that spawned it.
    fn inputs_of(&self, i: usize) -> BTreeMap<String, Value> {
        let node = &self.nodes[i];
        let mut inputs = BTreeMap::new();
        for &d in &self.plan.deps[i] {
            let name = self.local_name(d);
            let is_list = node.task.map.as_ref().is_some_and(|map| map.over == name);
            let only_spawns =
                node.task.spawned.is_some() && !node.task.after.iter().any(|dep| dep == name);
            if node.instance_of.is_some() && (is_list || only_spawns) {
                continue;
            }
            let output = self.outputs[d].clone().filter(|_| self.reads(i, d));
            inputs.insert(name.to_owned(), output.unwrap_or(Value::Null));
        }
        if let (Some(item), Some((_, element))) = (node.task.item(), &node.instance_of) {
            inputs.insert(item.to_owned(), element.clone());
        }
        inputs
    }

    /// The key task `i` is cached under, or `None` when it is not cached.
    fn cache_key(
        &self,
        i: usize,
        inputs: &BTreeMap<String, Value>,
        dep_failures: &BTreeMap<String, String>,
    ) -> Option<String> {
        // The same key as when the flow runs by itself in this project.
        let flow = self.nodes[i].flow;
        let task = self.nodes[i].task;
        if !task.cache {
            return None;
        }
        let secret_refs: BTreeMap<&str, String> = task
            .secrets
            .iter()
            .map(|(name, source)| (name.as_str(), source.cache_material()))
            .collect();
        let mut parts = vec![
            json!(self.flow.project),
            json!(flow.name),
            json!(task.name),
            json!(task.version),
            json!(inputs),
            (*self.params_of(i)).clone(),
            json!(secret_refs),
        ];
        // Only tasks that run after a failure have any, and leaving the empty
        // case out keeps every other cache key as it was.
        if !dep_failures.is_empty() {
            parts.push(json!(dep_failures));
        }
        if !task.verifiers.is_empty() {
            let names: Vec<&str> = task.verifiers.iter().map(|v| v.name.as_str()).collect();
            parts.push(json!(names));
        }
        if let Some(by) = &task.approval {
            parts.push(json!({ "approved_by": by }));
        }
        Some(
            blake3::hash(Value::Array(parts).to_string().as_bytes())
                .to_hex()
                .to_string(),
        )
    }

    /// Why each earlier output of task `i` in this run was rejected, oldest first.
    fn feedback_of(&self, i: usize) -> Result<Vec<String>, Error> {
        let name = &self.nodes[i].name;
        Ok(self
            .store
            .verdicts(&self.run_id)?
            .into_iter()
            .filter(|v| &v.task == name && !v.passed)
            .map(|v| format!("{}: {}", v.verifier, v.feedback.unwrap_or_default()))
            .collect())
    }

    fn launch_body(
        &mut self,
        i: usize,
        next_attempt: u32,
        tries: Tries,
        not_before: Option<Instant>,
    ) -> Result<(), Error> {
        let task = self.nodes[i].task;
        if !self.deps_ready(i) || not_before.is_some_and(|t| t > Instant::now()) {
            return Ok(());
        }
        if !self.admit(i, next_attempt)? {
            return Ok(());
        }
        let pool = task.pool.as_ref();
        if pool.is_some_and(|pool| self.full_pools.contains(&pool.name)) {
            return Ok(());
        }
        if !task.after_any.is_empty() && self.nodes[i].instance_of.is_none() {
            self.nodes[i].had = self.succeeded_of(i);
        }
        let dep_failures = self.failures_of(i)?;
        let inputs = self.inputs_of(i);
        // A replay is there to run the code, so only what came from the cache
        // in the old run does again.
        let looks_in_cache = self
            .replay
            .as_ref()
            .is_none_or(|replay| replay.was_cached(&self.nodes[i].name));
        let cache_key = self.cache_key(i, &inputs, &dep_failures);
        if let Some(key) = cache_key.as_ref().filter(|_| looks_in_cache)
            && let Some((value, hash)) = self.cached(key)?
        {
            self.outputs[i] = Some(value);
            // Verifiers and approvals are part of the key, so a hit already
            // passed them.
            let state = if task.checked() {
                TaskState::Verified
            } else {
                TaskState::Done
            };
            self.slots[i] = Slot::Finished(state);
            self.record_task(
                i,
                next_attempt - 1,
                state,
                Some(CACHE_HIT),
                SCHEDULER,
                Some(&hash),
            )?;
            return Ok(());
        }
        // Before the pool, since a start that a pool counts cannot be given back.
        if self.lacks_worker(i, next_attempt)? {
            return Ok(());
        }
        if let Some(pool) = pool
            && !self
                .store
                .enter_pool(pool, &self.run_id, &self.nodes[i].name, 0)?
        {
            self.full_pools.insert(pool.name.clone());
            return Ok(());
        }
        let placed = match self.place(i)? {
            Some(placed) => placed,
            None => {
                if pool.is_some() {
                    self.store.leave_pool(&self.run_id, &self.nodes[i].name)?;
                }
                return Ok(());
            }
        };
        // What it waited for, which is its output in place of a body.
        let heard = match &task.wait {
            Some(wait) => match self.hear(i, &inputs, wait)? {
                Err(err) => Some(Err(err)),
                Ok(Heard::Waiting(until)) => {
                    self.slots[i] = Slot::Listening {
                        attempt: next_attempt,
                        tries,
                    };
                    let reason = waiting_note(&format!("the event `{}`", wait.event), until);
                    return self.record_task(
                        i,
                        next_attempt,
                        TaskState::Waiting,
                        Some(&reason),
                        SCHEDULER,
                        None,
                    );
                }
                Ok(Heard::Event(data)) => Some(Ok(data)),
                Ok(Heard::Nothing) => Some(Err(TaskError::fatal(format!(
                    "the event `{}` did not come in time",
                    wait.event
                )))),
            },
            None => self.found_before(i)?,
        };
        let asks = task.asks.is_some() && heard.is_none();
        let feedback = match task.on_reject {
            OnReject::Repair(_) if tries.rejections > 0 => self.feedback_of(i)?,
            _ => Vec::new(),
        };

        let accounts = self.accounts_for(i);
        let cancel = CancellationToken::new();
        let spawner = self.spawner_for(i);
        let journal = self.journal_for(i, next_attempt)?;
        let replays_only = journal.replay.is_some();
        let path = self.store.path();
        let turns = Turns::new(
            path.map(Into::into),
            &self.run_id,
            &self.nodes[i].name,
            pool,
        );
        let mut ctx = TaskCtx {
            run_id: self.run_id.clone(),
            task: self.nodes[i].name.clone(),
            attempt: next_attempt,
            params: self.params_of(i),
            inputs,
            failures: dep_failures,
            feedback,
            cancel: cancel.clone(),
            secrets: BTreeMap::new(),
            logger: Logger {
                sender: self.log_sender.clone(),
                task: self.nodes[i].name.clone(),
                attempt: next_attempt,
                secrets: Vec::new(),
            },
            spawner: spawner.clone(),
            journal,
            turns: turns.clone(),
            earlier: self.earlier_runs(i),
            run_key: Arc::clone(&self.run_key),
        };
        let secrets = Arc::new(OnceLock::new());
        let to_redact = Arc::clone(&secrets);
        let sources = task.secrets.clone();
        let body = Arc::clone(&task.body);
        let workers = self.workers.clone();
        let actor = match &placed {
            Place::Worker(placed) => format!("{WORKER}{}", placed.worker),
            _ => SCHEDULER.name.into(),
        };
        // Those of a task for another machine are read there.
        let has_no_secrets = replays_only || task.on.is_some();
        let work = async move {
            // A secret that cannot be read fails the attempt like an error in
            // the body, so retries apply to it too.
            ctx.secrets = match has_no_secrets {
                true => without_values(sources),
                false => read_secrets(sources).await?,
            };
            ctx.logger.secrets = ctx.secrets.values().cloned().collect();
            ctx.journal.secrets = ctx.logger.secrets.clone();
            let _ = to_redact.set(ctx.logger.secrets.clone());
            match (heard, placed, workers) {
                (Some(event), ..) => event,
                (None, Place::Worker(placed), Some(workers)) => workers.run(placed, &ctx).await,
                (None, Place::Nowhere(why), _) => Err(TaskError::fatal(why)),
                (None, ..) => body(ctx).await,
            }
        };
        let timeout = task.timeout.or(asks.then_some(ASK_TIMEOUT));
        let token = cancel.clone();
        // Before the body starts, so that whatever it does has an attempt in
        // the history, and a process that lost the run never starts it.
        match task.asks.as_ref().filter(|_| asks) {
            Some(wait) => self.begin_ask(i, next_attempt, wait)?,
            None => self.record_task(
                i,
                next_attempt,
                TaskState::Running,
                None,
                Actor::named(&actor),
                None,
            )?,
        }
        let of_attempt = turns.clone();
        let stored = self.turn_stored.clone();
        let handle = self.running.spawn(async move {
            stored.cancelled().await;
            let _clock = accounts.start_clock();
            let _over = of_attempt.until_over();
            // Work that a timeout leaves on another thread hears that it is over.
            let _tells = token.clone().drop_guard();
            let work = async {
                let Some(limit) = timeout else {
                    return work.await;
                };
                let timed_out = || Err(TaskError::msg(format!("timed out after {limit:?}")));
                of_attempt
                    .within(limit, work)
                    .await
                    .unwrap_or_else(timed_out)
            };
            let work = async {
                let result = match accounts.time_left() {
                    // A timeout would still run the body up to its first wait.
                    Some((Duration::ZERO, err)) => Err(err),
                    Some((left, err)) => tokio::time::timeout(left, work).await.unwrap_or(Err(err)),
                    None => work.await,
                };
                match result {
                    Ok(value) => Outcome::Ok(value),
                    Err(err) => Outcome::from(err),
                }
            };
            tokio::select! {
                biased;
                () = token.cancelled() => Outcome::Stopped,
                outcome = work => outcome,
            }
        });
        self.ids.insert(handle.id(), i);
        self.slots[i] = Slot::Running {
            attempt: next_attempt,
            tries,
            asks,
            checking: None,
            cancel,
            stop: None,
            secrets,
            spawner: Some(spawner),
            turns: Some(turns),
        };
        Ok(())
    }

    /// Whether no worker is free for task `i`, which its log then says.
    fn lacks_worker(&mut self, i: usize, next_attempt: u32) -> Result<bool, Error> {
        let task = self.nodes[i].task;
        let (Some(label), Some(workers)) = (&task.on, &self.workers) else {
            return Ok(false);
        };
        if self.replays_only().is_some() {
            return Ok(false);
        }
        let missing = workers.missing(label, &self.wanted(i), &self.store.retired_workers()?);
        let Some(needs) = missing else {
            return Ok(false);
        };
        if self.waits_for_worker.get(&i) != Some(&needs) {
            let name = &self.nodes[i].name;
            self.store.needs_worker(&self.run_id, name, &needs)?;
            let line = LogLine {
                task: name.clone(),
                attempt: next_attempt,
                line: format!("waits for {needs}"),
                at: now_ms(),
            };
            self.store.add_logs(&self.run_id, &[line])?;
            self.waits_for_worker.insert(i, needs);
        }
        Ok(true)
    }

    /// Task `i` as its workers have to have it.
    fn wanted(&self, i: usize) -> WantedTask<'_> {
        WantedTask {
            project: &self.flow.project,
            flow: &self.flow.name,
            name: &self.nodes[i].name,
            version: &self.nodes[i].task.version,
        }
    }

    /// Where the next attempt of task `i` runs, or `None` when the worker that was free
    /// for it has just gone.
    fn place(&mut self, i: usize) -> Result<Option<Place>, Error> {
        let Some(label) = &self.nodes[i].task.on else {
            return Ok(Some(Place::Here));
        };
        if self.replays_only().is_some() {
            let why = "a task for another machine cannot run in a replay without new calls";
            return Ok(Some(Place::Nowhere(why.into())));
        }
        let Some(workers) = &self.workers else {
            let why = format!(
                "it is for a worker with `{label}`, and only a daemon that waits for workers has them"
            );
            return Ok(Some(Place::Nowhere(why)));
        };
        let found = workers.find(label, &self.wanted(i), &self.store.retired_workers()?);
        let Ok(placed) = found else {
            return Ok(None);
        };
        if self.waits_for_worker.remove(&i).is_some() {
            self.store.has_worker(&self.run_id, &self.nodes[i].name)?;
        }
        Ok(Some(Place::Worker(placed)))
    }

    /// What task `i` has got of the event it waits for. It is an error of the task when
    /// nothing gives it the key, since no event would ever have it.
    fn hear(
        &mut self,
        i: usize,
        inputs: &BTreeMap<String, Value>,
        wait: &WaitFor,
    ) -> Result<Result<Heard, TaskError>, Error> {
        let params = self.params_of(i);
        let key = match &wait.key {
            None => None,
            Some(input) => match inputs.get(input).or_else(|| params.get(input)) {
                Some(Value::String(text)) => Some(text.clone()),
                Some(Value::Null) | None => {
                    return Ok(Err(TaskError::fatal(format!(
                        "`{input}` gives the key of the event `{}`, and it has no value",
                        wait.event
                    ))));
                }
                Some(value) => Some(value.to_string()),
            },
        };
        let of_task = [&self.run_id, &self.nodes[i].name, &self.lease.owner];
        self.store
            .hear(of_task.map(String::as_str), wait, key.as_deref())
            .map(Ok)
    }

    /// What the next attempt of task `i` spawns its tasks with.
    fn spawner_for(&self, i: usize) -> Spawner {
        let task = self.nodes[i].task;
        let siblings = self.nodes[i].flow.tasks.iter();
        let allowed = siblings.filter(|other| task.may_spawn(other));
        let (room, limit) = self.room_for_instances(i);
        Spawner {
            task: self.nodes[i].name.clone(),
            allowed: Arc::new(allowed.map(|other| other.name.clone()).collect()),
            room,
            limit,
            asked: Arc::new(Mutex::new(Some(Vec::new()))),
            ends_schedule: Arc::default(),
        }
    }

    /// Runs the verifiers of task `i` on its stored output, one after another
    /// until the first rejection.
    fn launch_verifiers(&mut self, i: usize, attempt: u32, tries: Tries) -> Result<(), Error> {
        let Slot::Unchecked { output: hash, .. } =
            std::mem::replace(&mut self.slots[i], Slot::Finished(TaskState::Done))
        else {
            return Ok(());
        };
        let task = self.nodes[i].task;
        let verifiers = task.verifiers.clone();
        // It has no secrets to replace, the output and the inputs were stored
        // without them already.
        let journal = self.journal_for(i, attempt)?;
        let output = Arc::new(self.outputs[i].clone().unwrap_or(Value::Null));
        let inputs = Arc::new(self.inputs_of(i));
        let (run_id, name, params) = (
            self.run_id.clone(),
            self.nodes[i].name.clone(),
            self.params_of(i),
        );
        // The task has left its own pool by now, so a verifier may take a turn of it.
        let turns = Turns::new(self.store.path().map(Into::into), &run_id, &name, None);
        let of_verifiers = turns.clone();
        let earlier = self.earlier_runs(i);
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let stored = self.turn_stored.clone();
        let handle = self.running.spawn(async move {
            stored.cancelled().await;
            let _over = of_verifiers.until_over();
            let mut verdicts = Vec::new();
            for verifier in verifiers {
                let started = Instant::now();
                let waited_before = of_verifiers.waited();
                let check = (verifier.check)(VerifyCtx {
                    run_id: run_id.clone(),
                    task: name.clone(),
                    attempt,
                    output: Arc::clone(&output),
                    inputs: Arc::clone(&inputs),
                    params: Arc::clone(&params),
                    journal: Journal {
                        verifier: Some(verifier.name.as_str().into()),
                        ..journal.clone()
                    },
                    turns: of_verifiers.clone(),
                    earlier: earlier.clone(),
                });
                let limit = verifier.timeout;
                let result = tokio::select! {
                    biased;
                    () = token.cancelled() => return Outcome::Stopped,
                    result = of_verifiers.within(limit, check) => result,
                };
                let result = result
                    .unwrap_or_else(|| Err(TaskError::msg(format!("timed out after {limit:?}"))));
                let verdict = match result {
                    Ok(verdict) => verdict,
                    Err(err) => {
                        return Outcome::Err {
                            message: format!("verifier `{}`: {err}", verifier.name),
                            retry: err.retry,
                        };
                    }
                };
                let waited = of_verifiers.waited() - waited_before;
                let rejected = !verdict.passes();
                verdicts.push(NewVerdict {
                    verifier: verifier.name,
                    verdict,
                    took_ms: millis(started.elapsed().saturating_sub(waited)),
                });
                if rejected {
                    break;
                }
            }
            Outcome::Checked(verdicts)
        });
        self.ids.insert(handle.id(), i);
        self.slots[i] = Slot::Running {
            attempt,
            tries,
            asks: false,
            checking: Some(hash),
            cancel,
            stop: None,
            secrets: Arc::default(),
            spawner: None,
            turns: Some(turns),
        };
        Ok(())
    }

    fn finish(&mut self, joined: Result<(Id, Outcome), JoinError>) -> Result<(), Error> {
        let (id, outcome) = match joined {
            Ok(pair) => pair,
            Err(err) => {
                let id = err.id();
                let message = if err.is_panic() {
                    format!("panicked: {}", panic_message(err.into_panic()))
                } else {
                    "aborted".to_string()
                };
                (id, Outcome::failed(message))
            }
        };
        let i = self
            .ids
            .remove(&id)
            .ok_or_else(|| Error::Corrupt("unknown task handle".into()))?;
        let Slot::Running {
            attempt,
            tries,
            asks,
            checking,
            stop,
            secrets,
            spawner,
            turns,
            ..
        } = std::mem::replace(&mut self.slots[i], Slot::Finished(TaskState::Failed))
        else {
            return Err(Error::Corrupt("finished task was not running".into()));
        };
        let has_slot = checking.is_none() && self.nodes[i].task.pool.is_some();
        if has_slot || turns.is_some_and(|turns| turns.used()) {
            self.store.leave_pool(&self.run_id, &self.nodes[i].name)?;
        }
        // The attempt's lines go in before how it ended, so that whoever
        // follows the log and sees the end has every line already.
        self.save_logs()?;
        let secrets: Vec<&Secret> = secrets
            .get()
            .into_iter()
            .flatten()
            .map(Arc::as_ref)
            .collect();
        let ends_schedule = spawner
            .as_ref()
            .is_some_and(|spawner| spawner.ends_schedule());
        let spawned: Vec<Request> = spawner
            .map(|spawner| spawner.take())
            .unwrap_or_default()
            .into_iter()
            .map(|(task, input)| (task, redact_value(input, &secrets)))
            .collect();
        let outcome = match outcome {
            Outcome::Ok(value) => Outcome::Ok(redact_value(value, &secrets)),
            Outcome::Err { message, retry } => Outcome::Err {
                message: redact_text(&message, &secrets),
                retry,
            },
            other => other,
        };
        // It ended in the moment before it heard of the cancel, which was there first.
        let outcome = match stop {
            Some(Stop::Cancel(_)) => Outcome::Stopped,
            _ => outcome,
        };
        // Kept, such a value would break the cache and resume, and trying
        // again gives the same value.
        let outcome = match outcome {
            Outcome::Ok(value) if too_deep(&value) => Outcome::Err {
                message: too_deep_note(),
                retry: Retry::Never,
            },
            other => other,
        };
        // Another task may have used up the room it had when it started.
        let outcome = match outcome {
            Outcome::Ok(_) if !spawned.is_empty() => {
                let (room, limit) = self.room_for_instances(i);
                if spawned.len() > room {
                    Outcome::Err {
                        message: too_many(limit).to_string(),
                        retry: Retry::Never,
                    }
                } else {
                    outcome
                }
            }
            other => other,
        };
        // The body may have caught the error of the call and gone on.
        let diverged = self
            .replay
            .as_ref()
            .and_then(|replay| replay.take_divergence(i));
        let stops_run = diverged.is_some();
        let outcome = match diverged {
            Some(message) => Outcome::Err {
                message,
                retry: Retry::Never,
            },
            None => outcome,
        };
        let (outcome, stop) = match self.hold_for_preview(i) {
            Some(cause) if !matches!(stop, Some(Stop::Cancel(_))) => {
                (Outcome::Stopped, Some(Stop::Pause(cause)))
            }
            _ => (outcome, stop),
        };
        let outcome = match (outcome, &self.nodes[i].task.asks) {
            (Outcome::NotReady, Some(wait)) => {
                let (name, every) = (&self.nodes[i].name, wait.every);
                match self.store.ask_again(&self.run_id, name, every)? {
                    Some(next_at) => {
                        self.slots[i] = Slot::Asleep {
                            attempt,
                            tries,
                            next_at,
                        };
                        return Ok(());
                    }
                    None => Outcome::Err {
                        message: format!("it was not ready in time, asked every {every:?}"),
                        retry: Retry::Never,
                    },
                }
            }
            (outcome, _) => outcome,
        };
        // Someone stopped the question, which is asked again later.
        if asks && matches!((&outcome, &stop), (Outcome::Stopped, Some(Stop::Pause(_)))) {
            self.store.drop_ask(&self.run_id, &self.nodes[i].name)?;
            self.slots[i] = Slot::Asleep {
                attempt,
                tries,
                next_at: now_ms(),
            };
            return Ok(());
        }
        if asks {
            self.end_silence(i, attempt)?;
        }
        match outcome {
            Outcome::NotReady => return Err(Error::Corrupt("a task that does not ask".into())),
            Outcome::Ok(value) => {
                self.store_output(i, attempt, tries, value, spawned)?;
                if ends_schedule {
                    let task = &self.nodes[i].name;
                    self.store.end_schedule_of(&self.run_id, task)?;
                }
            }
            Outcome::Checked(verdicts) => {
                let hash = checking
                    .ok_or_else(|| Error::Corrupt("verdicts for an unchecked output".into()))?;
                self.apply_verdicts(i, attempt, tries, &hash, verdicts)?;
            }
            Outcome::Err {
                message,
                retry: Retry::Elsewhere,
            } if tries.lost + 1 < MAX_LOST => {
                self.slots[i] = Slot::Pending {
                    next_attempt: attempt + 1,
                    tries: Tries {
                        lost: tries.lost + 1,
                        ..tries
                    },
                    not_before: None,
                };
                self.record_task(
                    i,
                    attempt,
                    TaskState::Pending,
                    Some(&message),
                    SCHEDULER,
                    None,
                )?;
            }
            Outcome::Err { message, retry } => {
                self.fail_attempt(i, attempt, tries, &message, retry)?;
            }
            Outcome::Stopped => match (stop, checking) {
                // A pause during verification keeps the output, so only the
                // verifiers run again. Its state is still `done`.
                (Some(Stop::Pause(_)), Some(hash)) => {
                    self.slots[i] = Slot::Unchecked {
                        attempt,
                        tries,
                        output: hash,
                    };
                }
                (Some(Stop::Pause(cause)), None) => {
                    self.slots[i] = Slot::Pending {
                        next_attempt: attempt + 1,
                        tries,
                        not_before: None,
                    };
                    let reason = Some(cause.reason.as_str());
                    self.record_task(i, attempt, TaskState::Pending, reason, cause.actor(), None)?;
                }
                (Some(Stop::Cancel(cause)), _) => {
                    self.outputs[i] = None;
                    self.slots[i] = Slot::Finished(TaskState::Cancelled);
                    self.record_task(
                        i,
                        attempt,
                        TaskState::Cancelled,
                        Some(&cause.reason),
                        cause.actor(),
                        None,
                    )?;
                }
                (None, _) => return Err(Error::Corrupt("task stopped without a request".into())),
            },
        }
        self.forget_wait_if_over(i)?;
        if stops_run {
            let why = format!("replay stopped at `{}`", self.nodes[i].name);
            self.abort_run(i, SCHEDULER, &why)?;
        }
        Ok(())
    }

    /// Shows the calls that task `i` was stopped before in a preview, and keeps it from
    /// starting again. Gives why, or `None` when it was not stopped.
    fn hold_for_preview(&mut self, i: usize) -> Option<Cause> {
        let previewing = self.preview.clone()?;
        let stopped = previewing.take_stopped(i);
        let (first, _) = stopped.first()?;
        let why = format!("the preview stops before step `{}`", first.step);
        for (call, returns) in stopped {
            previewing.show(PreviewedCall {
                task: self.nodes[i].name.clone(),
                // It was text a moment ago, so it is always JSON.
                request: serde_json::from_str(&call.request).unwrap_or_default(),
                step: call.step,
                returns,
                budgets: self.budgets_of(i),
                nth: call.nth,
            });
        }
        self.held.insert(i);
        Some(Cause::new(SCHEDULER, &why))
    }

    /// The budgets that count for task `i`, with what is used of each.
    fn budgets_of(&self, i: usize) -> Vec<BudgetEntry> {
        let flows = self.flows_around(i).map(Some);
        let owners = std::iter::once(Some(i)).chain(flows).chain([None]);
        owners
            .filter_map(|owner| {
                let account = self.accounts.get(&owner)?;
                Some(BudgetEntry {
                    task: owner.map(|owner| self.nodes[owner].name.clone()),
                    limits: account.limits(),
                    used: account.used(),
                })
            })
            .collect()
    }

    /// Tells in the history that task `i` asks, which it does when its question gets an
    /// answer or fails.
    fn end_silence(&mut self, i: usize, attempt: u32) -> Result<(), Error> {
        if self.waiting && !self.paused {
            self.go_on()?;
        }
        self.record_task(i, attempt, TaskState::Running, None, SCHEDULER, None)
    }

    /// Notes that task `i` asks now. The history only says it once for each attempt.
    fn begin_ask(&mut self, i: usize, attempt: u32, wait: &WaitUntil) -> Result<(), Error> {
        let of_task = [&self.run_id, &self.nodes[i].name, &self.lease.owner];
        let until = self.store.begin_ask(of_task.map(String::as_str), wait)?;
        if matches!(self.slots[i], Slot::Asleep { .. }) {
            return Ok(());
        }
        let what = format!("an answer, asked every {:?}", wait.every);
        let reason = waiting_note(&what, until);
        let state = TaskState::Waiting;
        self.record_task(i, attempt, state, Some(&reason), SCHEDULER, None)
    }

    /// In a replay, what a task that asks found in the old run, since the world may be
    /// another by now. It is an error when it found nothing, unless new calls are fine.
    fn found_before(&self, i: usize) -> Result<Option<Result<Value, TaskError>>, Error> {
        let node = &self.nodes[i];
        let Some(replay) = self.replay.as_ref().filter(|_| node.task.asks.is_some()) else {
            return Ok(None);
        };
        let old_run = &replay.info.run;
        let found = self.store.output(old_run, &node.name)?;
        Ok(match found {
            Some(value) => Some(Ok(value)),
            None if replay.info.live => None,
            None => {
                let why = format!("it was never ready in run {old_run}");
                Some(Err(TaskError::fatal(why)))
            }
        })
    }

    /// Forgets since when task `i` waits, for one that waits for an event or asks.
    fn forget_wait(&self, i: usize) -> Result<(), Error> {
        let Node { name, task, .. } = &self.nodes[i];
        if task.wait.is_some() {
            self.store.forget_wait(&self.run_id, name)?;
        }
        if task.asks.is_some() {
            self.store.forget_asks(&self.run_id, name)?;
        }
        Ok(())
    }

    /// Forgets since when task `i` asks once it has its answer or failed.
    fn forget_wait_if_over(&self, i: usize) -> Result<(), Error> {
        let is_over = matches!(self.slots[i], Slot::Finished(_) | Slot::Unchecked { .. });
        if is_over && self.nodes[i].task.asks.is_some() {
            self.store.forget_asks(&self.run_id, &self.nodes[i].name)?;
        }
        Ok(())
    }

    /// Tries task `i` again after an error, if it has retries left that apply, and
    /// fails it otherwise.
    fn fail_attempt(
        &mut self,
        i: usize,
        attempt: u32,
        tries: Tries,
        message: &str,
        retry: Retry,
    ) -> Result<(), Error> {
        let task = &self.nodes[i].name;
        self.outputs[i] = None;
        if retry == Retry::Never || tries.failures >= self.nodes[i].task.retries {
            tracing::error!(
                run = %self.run_id,
                task = %task,
                attempt,
                error = %message,
                "task failed"
            );
            self.slots[i] = Slot::Finished(TaskState::Failed);
            return self.record_task(
                i,
                attempt,
                TaskState::Failed,
                Some(message),
                SCHEDULER,
                None,
            );
        }
        let delay = match retry {
            Retry::After(delay) => delay,
            _ => backoff(self.nodes[i].task.retry_delay, tries.failures),
        };
        tracing::warn!(
            run = %self.run_id,
            task = %task,
            attempt,
            retry_in = ?delay,
            error = %message,
            "task failed, trying again"
        );
        self.slots[i] = Slot::Pending {
            next_attempt: attempt + 1,
            tries: Tries {
                failures: tries.failures + 1,
                ..tries
            },
            not_before: Some(Instant::now() + delay),
        };
        let reason = format!("retry in {delay:?}: {message}");
        self.record_task(i, attempt, TaskState::Pending, Some(&reason), POLICY, None)
    }

    /// Whether the attempt of `task` that was running when its process died, together
    /// with the ones before it, says that the task may be what brings the process down.
    /// One that stored the answer of a step got further than those before it.
    /// Limit: verifiers that do so are not noticed, since the history does not say how
    /// many times they ran.
    fn kills_its_process(&self, task: &str, history: &[HistoryEntry]) -> Result<bool, Error> {
        let suspects = interrupted_in_a_row(task, history);
        if suspects.len() < MAX_LOST as usize {
            return Ok(false);
        }
        let steps = self.store.steps(&self.run_id, task)?;
        let got_further =
            |attempt: &u32| (steps.iter()).any(|step| step.attempt == *attempt && !step.failed);
        let without_progress = suspects.iter().take_while(|attempt| !got_further(attempt));
        Ok(without_progress.count() >= MAX_LOST as usize)
    }

    /// Stores what the body returned and spawned. Without verifiers the task is
    /// finished, with them it waits for their verdicts.
    fn store_output(
        &mut self,
        i: usize,
        attempt: u32,
        tries: Tries,
        value: Value,
        spawned: Vec<Request>,
    ) -> Result<(), Error> {
        let children = self.new_instances(i, spawned)?;
        self.nodes[i].spawns = !children.is_empty();
        let (hash, size) = self.store.put_blob(&self.run_id, &value)?;
        // A large output still succeeds, but the note in the history and the
        // log says why the store is growing.
        let note = (size > LARGE_OUTPUT).then(|| large_output_note(size));
        if let Some(note) = &note {
            let task = &self.nodes[i].name;
            tracing::warn!(run = %self.run_id, task = %task, bytes = size, "{note}");
        }
        self.outputs[i] = Some(value);
        if self.nodes[i].task.checked() {
            self.slots[i] = Slot::Unchecked {
                attempt,
                tries,
                output: hash.clone(),
            };
        } else {
            self.cache_output(i, &hash)?;
            self.slots[i] = Slot::Finished(TaskState::Done);
        }
        self.record_spawned(i, attempt, note.as_deref(), &hash, children)
    }

    /// The cached output for `key`, copied into this run under its own key,
    /// with its id. The cache then points at this run's copy. A copy whose
    /// run was shredded, or that no longer opens, is a miss.
    fn cached(&self, key: &str) -> Result<Option<(Value, String)>, Error> {
        let Some((source, hash)) = self.store.cache_get(key)? else {
            return Ok(None);
        };
        let value = match self.store.get_blob(&source, &hash) {
            Ok(value) => value,
            Err(Error::Decrypt | Error::RunKeyGone(_)) => return Ok(None),
            Err(err) => return Err(err),
        };
        let (copy, _) = self.store.put_blob(&self.run_id, &value)?;
        self.store.cache_put(key, &self.run_id, &copy)?;
        Ok(Some((value, copy)))
    }

    /// Keeps the output for later runs, unless the task spawned others, which
    /// reusing the output alone would leave out.
    fn cache_output(&self, i: usize, hash: &str) -> Result<(), Error> {
        if self.nodes[i].spawns || self.replay.is_some() {
            return Ok(());
        }
        let inputs = self.inputs_of(i);
        let dep_failures = self.failures_of(i)?;
        if let Some(key) = self.cache_key(i, &inputs, &dep_failures) {
            self.store.cache_put(&key, &self.run_id, hash)?;
        }
        Ok(())
    }

    /// Makes the task `verified` when every verdict passed, or `waiting` when
    /// a person still has to approve it, and otherwise applies its reject
    /// policy to the rejection, the last verdict.
    fn apply_verdicts(
        &mut self,
        i: usize,
        attempt: u32,
        tries: Tries,
        hash: &str,
        verdicts: Vec<NewVerdict>,
    ) -> Result<(), Error> {
        let task = self.nodes[i].task;
        let rejection = verdicts.last().and_then(|v| match &v.verdict {
            Verdict::Reject(feedback) => Some(format!("rejected by `{}`: {feedback}", v.verifier)),
            Verdict::Pass | Verdict::Note(_) => None,
        });
        match rejection {
            None => match &task.approval {
                None => self.verify_output(i, attempt, hash, &verdicts, SCHEDULER),
                Some(by) => {
                    let reason = format!("waiting for approval by {by}");
                    self.wait_for_person(i, attempt, tries, hash, &verdicts, &reason)
                }
            },
            Some(reason) if task.on_reject == OnReject::Escalate => {
                tracing::warn!(run = %self.run_id, task = %self.nodes[i].name, attempt, "{reason}");
                self.wait_for_person(i, attempt, tries, hash, &verdicts, &reason)
            }
            Some(reason) => self.reject_output(i, attempt, tries, &verdicts, &reason, VERIFIER),
        }
    }

    /// Applies a person's decision on waiting task `i`. A rejection goes
    /// through the reject policy, except that escalating it again would ask
    /// the same person, so under `Escalate` it fails the task. A decision about
    /// another output than the one that waits now does nothing.
    fn decide(
        &mut self,
        i: usize,
        actor: Actor<'_>,
        about: Option<&str>,
        verdict: Verdict,
    ) -> Result<(), Error> {
        let Slot::Waiting {
            attempt,
            tries,
            ref output,
            since,
        } = self.slots[i]
        else {
            return Ok(());
        };
        if about != Some(output.as_str()) {
            return Ok(());
        }
        let hash = output.clone();
        let decision = NewVerdict {
            verifier: actor.name.into(),
            verdict: verdict.clone(),
            took_ms: now_ms().saturating_sub(since).max(0),
        };
        match verdict {
            Verdict::Pass | Verdict::Note(_) => {
                self.verify_output(i, attempt, &hash, &[decision], actor)
            }
            Verdict::Reject(feedback) => {
                let reason = format!("rejected by {}: {feedback}", actor.name);
                self.reject_output(i, attempt, tries, &[decision], &reason, actor)
            }
        }
    }

    fn verify_output(
        &mut self,
        i: usize,
        attempt: u32,
        hash: &str,
        verdicts: &[NewVerdict],
        actor: Actor<'_>,
    ) -> Result<(), Error> {
        self.cache_output(i, hash)?;
        self.slots[i] = Slot::Finished(TaskState::Verified);
        self.record_verdicts(
            verdicts,
            i,
            attempt,
            TaskState::Verified,
            None,
            actor,
            Some(hash),
        )
    }

    fn wait_for_person(
        &mut self,
        i: usize,
        attempt: u32,
        tries: Tries,
        hash: &str,
        verdicts: &[NewVerdict],
        reason: &str,
    ) -> Result<(), Error> {
        self.slots[i] = Slot::Waiting {
            attempt,
            tries,
            output: hash.into(),
            since: now_ms(),
        };
        self.record_verdicts(
            verdicts,
            i,
            attempt,
            TaskState::Waiting,
            Some(reason),
            SCHEDULER,
            Some(hash),
        )
    }

    /// Runs the task again while its reject policy allows it, and fails it
    /// after that. `actor` records who rejected the output, which is how a
    /// resume counts the rejections.
    fn reject_output(
        &mut self,
        i: usize,
        attempt: u32,
        tries: Tries,
        verdicts: &[NewVerdict],
        reason: &str,
        actor: Actor<'_>,
    ) -> Result<(), Error> {
        let task = self.nodes[i].task;
        tracing::warn!(run = %self.run_id, task = %self.nodes[i].name, attempt, "{reason}");
        self.outputs[i] = None;
        let allowed = match task.on_reject {
            OnReject::Retry(n) | OnReject::Repair(n) => n,
            OnReject::Abort | OnReject::Escalate => 0,
        };
        if tries.rejections < allowed {
            self.forget_wait(i)?;
            self.slots[i] = Slot::Pending {
                next_attempt: attempt + 1,
                tries: Tries {
                    rejections: tries.rejections + 1,
                    ..tries
                },
                not_before: None,
            };
            return self.record_verdicts(
                verdicts,
                i,
                attempt,
                TaskState::Pending,
                Some(reason),
                actor,
                None,
            );
        }
        self.slots[i] = Slot::Finished(TaskState::Failed);
        self.record_verdicts(
            verdicts,
            i,
            attempt,
            TaskState::Failed,
            Some(reason),
            Actor {
                request: actor.request,
                ..SCHEDULER
            },
            None,
        )?;
        if task.on_reject == OnReject::Abort {
            let why = format!("run aborted, `{}` was rejected", self.nodes[i].name);
            self.abort_run(i, VERIFIER, &why)?;
        }
        Ok(())
    }

    /// Cancels what is left of the run after task `i` failed.
    fn abort_run(&mut self, i: usize, actor: Actor<'_>, why: &str) -> Result<(), Error> {
        // The task of a failed instance fails with it, whatever it tolerates,
        // so that the run ends as failed, and so do the flows around it.
        for owner in self.owners_of(i) {
            if let Slot::Mapped { attempt } = self.slots[owner] {
                self.end_mapped(owner, attempt, TaskState::Failed, why)?;
            }
        }
        for other in 0..self.slots.len() {
            self.cancel_task(other, actor, why)?;
        }
        Ok(())
    }

    /// Whether the run can only go on after a person decides or an event comes: some
    /// task waits, and every other unfinished one waits for it.
    fn only_waiting(&self) -> bool {
        let mut stuck = vec![false; self.slots.len()];
        // Topological order, so one pass is enough unless there are inner
        // flows, which come before their own tasks.
        loop {
            let mut changed = false;
            for &i in &self.plan.order {
                if !stuck[i] && self.is_stuck(i, &stuck) {
                    stuck[i] = true;
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }
        let any_waiting = self.slots.iter().any(|s| {
            matches!(
                s,
                Slot::Waiting { .. } | Slot::Listening { .. } | Slot::Asleep { .. }
            )
        });
        let rest_idle = self
            .slots
            .iter()
            .zip(&stuck)
            .all(|(slot, &stuck)| stuck || matches!(slot, Slot::Finished(_)));
        any_waiting && rest_idle
    }

    /// Whether task `i` waits for a person or an event, or for one of the `stuck` tasks.
    fn is_stuck(&self, i: usize, stuck: &[bool]) -> bool {
        match self.slots[i] {
            Slot::Waiting { .. } | Slot::Listening { .. } | Slot::Asleep { .. } => true,
            Slot::Mapped { .. } if self.nodes[i].task.inner.is_some() => {
                self.children_of(i).iter().any(|&task| stuck[task])
            }
            Slot::Pending { .. } | Slot::Mapped { .. } => {
                let flow = self.nodes[i].parent;
                let flow_is_stuck = flow.is_some_and(|flow| stuck[flow] && !self.flow_started(i));
                let mut required = self.plan.deps[i]
                    .iter()
                    .filter(|&&d| !self.is_optional(i, d));
                let mut groups = self.plan.any_of[i].iter();
                flow_is_stuck
                    || required.any(|&d| stuck[d])
                    || groups.any(|group| {
                        group.iter().any(|&d| stuck[d]) && !group.iter().any(|&d| self.succeeded(d))
                    })
            }
            _ => false,
        }
    }

    /// Whether the process keeps a run that only waits, to ask again itself. A daemon
    /// does it when that is soon, unless a person has to be told that the run waits.
    fn stays_to_ask(&self, stopping: bool) -> bool {
        let next = self.slots.iter().filter_map(|slot| match slot {
            Slot::Asleep { next_at, .. } => Some(*next_at),
            _ => None,
        });
        let Some(next_at) = next.min() else {
            return false;
        };
        let asks_person = |slot: &Slot| matches!(slot, Slot::Waiting { .. });
        let is_soon = next_at.saturating_sub(now_ms()) < millis(SOON);
        !self.by_daemon || (is_soon && !stopping && !self.slots.iter().any(asks_person))
    }

    /// Leaves the run to whoever has to decide or to send an event, free for the
    /// process that takes it on from there.
    fn leave_waiting(&mut self) -> Result<RunReport, Error> {
        if !self.waiting {
            self.waiting = true;
            self.stopped_to_wait = true;
            self.record_run(RunState::Waiting, None, SCHEDULER)?;
        }
        Ok(self.report(RunState::Waiting))
    }

    fn save_logs(&mut self) -> Result<(), Error> {
        let lines: Vec<LogLine> = self.log_receiver.try_iter().collect();
        if !lines.is_empty() {
            self.store.add_logs(&self.run_id, &lines)?;
        }
        Ok(())
    }

    /// Stores a step, whose task goes on at the end of the turn. One from an attempt
    /// that is over is dropped, which tells whoever still waits for it.
    fn save_step(&mut self, save: SaveStep) -> Result<(), Error> {
        let current = match &self.slots[save.node] {
            Slot::Running {
                attempt, checking, ..
            } => *attempt == save.step.attempt && checking.is_some() == save.by_verifier,
            _ => false,
        };
        if !current {
            return Ok(());
        }
        let task = &self.nodes[save.node].name;
        self.store
            .add_step(&self.run_id, task, &save.step, &self.lease.owner)?;
        self.steps_to_tell.push(save.stored);
        if let Some(previewing) = &self.preview {
            previewing.show_made(MadeCall {
                task: task.clone(),
                step: save.step.call.step,
                answer: save.step.result,
                usage: save.step.usage,
                took_ms: save.step.took_ms,
            });
        }
        Ok(())
    }

    /// Sleep until the next retry or question is due, or one poll interval. One that was
    /// due the last time it looked waits for something else, such as a free place.
    fn next_wake(&self) -> Duration {
        let (now, now_ms) = (Instant::now(), now_ms());
        let (looked, looked_ms) = self.looked_at;
        self.slots
            .iter()
            .filter_map(|s| match s {
                Slot::Pending {
                    not_before: Some(t),
                    ..
                } if *t > looked => Some(t.saturating_duration_since(now)),
                Slot::Asleep { next_at, .. } if *next_at > looked_ms => {
                    let left = next_at.saturating_sub(now_ms);
                    Some(Duration::from_millis(u64::try_from(left).unwrap_or(0)))
                }
                _ => None,
            })
            .fold(self.poll, Duration::min)
    }

    fn task_states(&self) -> Vec<TaskState> {
        self.slots
            .iter()
            .map(|s| match s {
                Slot::Finished(state) => *state,
                Slot::Waiting { .. } | Slot::Listening { .. } | Slot::Asleep { .. } => {
                    TaskState::Waiting
                }
                Slot::Unchecked { .. }
                | Slot::Running {
                    checking: Some(_), ..
                } => TaskState::Done,
                _ => TaskState::Pending,
            })
            .collect()
    }

    fn close(&mut self) -> Result<RunReport, Error> {
        // Instances count through their mapped task, which may tolerate
        // some failures, and the tasks of an inner flow through that flow.
        let mut states = self.task_states();
        states.truncate(self.flow.tasks.len());
        let state = if self.run_cancelled {
            RunState::Cancelled
        } else if states.contains(&TaskState::Failed) {
            RunState::Failed
        } else if states.contains(&TaskState::Cancelled) {
            RunState::Cancelled
        } else {
            RunState::Succeeded
        };
        let last = Transition {
            run_id: &self.run_id,
            task: None,
            attempt: 0,
            state: state.as_str(),
            reason: None,
            actor: SCHEDULER,
            output: None,
            labels: &[],
        };
        if !self.store.finish_run(&last, &self.lease.owner)? {
            return Err(Error::LeaseLost(self.run_id.clone()));
        }
        Ok(self.report(state))
    }

    fn report(&mut self, state: RunState) -> RunReport {
        let names = self.nodes.iter().map(|node| node.name.clone());
        let nodes = self.nodes.iter().zip(&self.slots);
        let waiting = nodes.filter(|(_, slot)| matches!(slot, Slot::Waiting { .. }));
        let asked = waiting
            .map(|(node, _)| (node.name.clone(), node.task.approval.clone()))
            .collect();
        RunReport {
            run_id: self.run_id.clone(),
            state,
            asked,
            tasks: names.clone().zip(self.task_states()).collect(),
            outputs: names
                .zip(self.outputs.iter_mut().map(Option::take))
                .filter_map(|(n, o)| Some((n, o?)))
                .collect(),
        }
    }

    fn record_run(
        &self,
        state: RunState,
        reason: Option<&str>,
        actor: Actor<'_>,
    ) -> Result<(), Error> {
        self.store.record(
            &Transition {
                run_id: &self.run_id,
                task: None,
                attempt: 0,
                state: state.as_str(),
                reason,
                actor,
                output: None,
                labels: &[],
            },
            &self.lease.owner,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_verdicts(
        &self,
        verdicts: &[NewVerdict],
        i: usize,
        attempt: u32,
        state: TaskState,
        reason: Option<&str>,
        actor: Actor<'_>,
        output: Option<&str>,
    ) -> Result<(), Error> {
        let transition = Transition {
            run_id: &self.run_id,
            task: Some(&self.nodes[i].name),
            attempt,
            state: state.as_str(),
            reason,
            actor,
            output,
            labels: self.labels_of(i, state),
        };
        self.store
            .record_verdicts(verdicts, &transition, &self.lease.owner)
    }

    /// What reads other runs for task `i` and its verifiers.
    fn earlier_runs(&self, i: usize) -> EarlierRuns {
        EarlierRuns {
            store: self.store.path().map(Into::into),
            labels: Arc::new(self.labels_of(i, TaskState::Running).to_vec()),
        }
    }

    /// The labels of what task `i` has left behind in `state`.
    fn labels_of(&self, i: usize, state: TaskState) -> &[String] {
        let node = &self.nodes[i];
        let declared = node.instance_of.as_ref().map_or(i, |(group, _)| *group);
        self.plan.labels[declared].at(node.task, state)
    }

    fn record_task(
        &self,
        i: usize,
        attempt: u32,
        state: TaskState,
        reason: Option<&str>,
        actor: Actor<'_>,
        output: Option<&str>,
    ) -> Result<(), Error> {
        self.store.record(
            &Transition {
                run_id: &self.run_id,
                task: Some(&self.nodes[i].name),
                attempt,
                state: state.as_str(),
                reason,
                actor,
                output,
                labels: self.labels_of(i, state),
            },
            &self.lease.owner,
        )
    }
}

/// What a replay that makes no calls gives a task for its secrets. It is what
/// the journal has in their place, so each request is still the same.
fn without_values(sources: BTreeMap<String, SecretRef>) -> BTreeMap<String, Arc<Secret>> {
    let secrets = sources.into_keys();
    secrets
        .map(|name| (name, Arc::new(Secret::redacted())))
        .collect()
}

/// Reads the secrets of a task away from the scheduler, since a locked keyring
/// may wait for someone to type its password.
pub(crate) async fn read_secrets(
    sources: BTreeMap<String, SecretRef>,
) -> Result<BTreeMap<String, Arc<Secret>>, TaskError> {
    if sources.is_empty() {
        return Ok(BTreeMap::new());
    }
    let read = move || {
        let mut secrets = BTreeMap::new();
        for (name, source) in sources {
            let secret = source
                .resolve()
                .map_err(|err| TaskError::msg(format!("secret `{name}`: {err}")))?;
            secrets.insert(name, Arc::new(secret));
        }
        Ok(secrets)
    };
    match tokio::task::spawn_blocking(read).await {
        Ok(secrets) => secrets,
        Err(err) => Err(TaskError::msg(format!("cannot read the secrets: {err}"))),
    }
}

/// Retries used per task. A failed attempt that leads to a retry is a `pending`
/// transition by the retry policy, a rejected one is one by the reject policy
/// or one right after `waiting`, made by the person who rejected it, and a
/// reopened task starts with its full budget.
fn tries_by_task(history: &[HistoryEntry]) -> HashMap<String, Tries> {
    let mut tries: HashMap<String, Tries> = HashMap::new();
    let mut last_state: HashMap<&str, &str> = HashMap::new();
    for entry in history {
        let Some(task) = entry.task.as_deref() else {
            continue;
        };
        let previous = last_state.insert(task, entry.state.as_str());
        if entry.state != TaskState::Pending.as_str() {
            continue;
        }
        let count = tries.entry(task.to_string()).or_default();
        let reopened = [TaskState::Failed, TaskState::Cancelled, TaskState::Skipped]
            .iter()
            .any(|state| previous == Some(state.as_str()));
        if entry.actor == POLICY.name {
            count.failures += 1;
        } else if entry.actor == VERIFIER.name || previous == Some(TaskState::Waiting.as_str()) {
            count.rejections += 1;
        } else if reopened {
            *count = Tries::default();
        }
    }
    tries
}

/// The last attempts of `task` that ended because their process died, with nothing else
/// in between, the newest first. That one still says `running`.
fn interrupted_in_a_row(task: &str, history: &[HistoryEntry]) -> Vec<u32> {
    let entries = history.iter().rev();
    let entries = entries.filter(|entry| entry.task.as_deref() == Some(task));
    let mut attempts = Vec::new();
    for entry in entries {
        let was_interrupted = entry.reason.as_deref().is_some_and(is_interruption);
        if entry.state == TaskState::Running.as_str() {
            attempts.push(entry.attempt);
        } else if entry.state != TaskState::Pending.as_str() || !was_interrupted {
            break;
        }
    }
    attempts
}

/// What a task waits for, with the time in UTC that it does until.
fn waiting_note(what: &str, until: Option<i64>) -> String {
    let until = until.and_then(|until| jiff::Timestamp::from_second(until / 1000).ok());
    match until {
        Some(until) => format!("waiting for {what} until {until}"),
        None => format!("waiting for {what}"),
    }
}

fn too_deep_note() -> String {
    format!(
        "the output nests JSON deeper than {MAX_NESTING} levels, more than the store can read back"
    )
}

/// What a JSON value is, for an error message that must not show it.
fn kind_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "nothing",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "a list",
        Value::Object(_) => "an object",
    }
}

/// How many workers, or processes of a daemon, a task may lose before that counts as a
/// failure, since what its body does may be what brings them down.
const MAX_LOST: u32 = 3;
/// How soon a task has to ask again for a daemon to keep its run meanwhile, which costs
/// less than to leave it and take it again.
const SOON: Duration = Duration::from_secs(5);
/// Outputs above this many bytes of JSON get a note in the history and the log.
const LARGE_OUTPUT: usize = 1024 * 1024;

fn large_output_note(size: usize) -> String {
    let megabytes = size as f64 / (1024.0 * 1024.0);
    format!(
        "large output of {megabytes:.1} MB kept in the store, write big data to a file and return its path"
    )
}

/// The first delay doubled once per earlier failure, capped at 256 times it.
fn backoff(first: Duration, failures: u32) -> Duration {
    first.saturating_mul(1 << failures.min(8))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(task: &str, state: TaskState, actor: Actor<'_>) -> HistoryEntry {
        HistoryEntry {
            seq: 0,
            task: Some(task.into()),
            attempt: 0,
            state: state.as_str().into(),
            reason: None,
            actor: actor.name.into(),
            output: None,
            labels: Vec::new(),
            at: 0,
        }
    }

    #[test]
    fn counts_retries_until_the_task_is_reopened() {
        use TaskState::{Failed, Pending, Running};
        let history = [
            entry("a", Pending, SCHEDULER),
            entry("a", Running, SCHEDULER),
            entry("a", Pending, POLICY),
            entry("a", Running, SCHEDULER),
            entry("a", Failed, SCHEDULER),
            entry("b", Running, SCHEDULER),
            entry("b", Pending, POLICY),
        ];
        let tries = tries_by_task(&history);
        assert_eq!(tries["a"].failures, 1);
        assert_eq!(tries["b"].failures, 1);

        let mut rejected = history.to_vec();
        rejected.push(entry("a", Pending, VERIFIER));
        let tries = tries_by_task(&rejected);
        assert_eq!((tries["a"].failures, tries["a"].rejections), (1, 1));

        rejected.push(entry("a", Failed, SCHEDULER));
        rejected.push(entry("a", Pending, Actor::named("cli")));
        assert_eq!(tries_by_task(&rejected)["a"], Tries::default());
    }
}
