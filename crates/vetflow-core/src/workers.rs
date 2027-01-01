//! Tasks that run on another machine, such as one with a GPU, while this one
//! decides, schedules and keeps the store.
//!
//! A [`Worker`] has the same flows as the daemon. It connects to it, so it can be
//! behind a router, says which tasks it takes and waits. A task declared with
//! [`Task::on`](crate::Task::on) is sent to a free worker with everything its body
//! reads, and its log, its steps and its output come back over the same connection.
//! Verifiers, retries, the cache and the store stay on this side.
//!
//! Each connection runs one task at a time. Closing it is how either side gives
//! up, so a task whose attempt is over is stopped there, and one whose worker is lost
//! starts again on another.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc as std_mpsc};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{interval, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use crate::budget::Accounts;
use crate::channel::{ChannelError, RunKey};
use crate::engine::read_secrets;
use crate::flow::{Retry, is_instance, panic_message};
use crate::journal::{Call, NewStep, SaveStep};
use crate::logs::LogLine;
use crate::remote::{self, Guest, Identity, Known, PublicKey, Role};
use crate::secret::{redact_text, redact_value};
use crate::store::deeper_than;
use crate::{
    EarlierRuns, Error, Flow, Journal, Logger, Secret, Spawner, Task, TaskCtx, TaskError, Turns,
};

/// How long the other side may take to connect and to say what it is.
const HELLO: Duration = Duration::from_secs(5);
/// How long without a word means that the other side is lost.
const SILENCE: Duration = Duration::from_secs(30);
/// How long the tasks of a worker may take to finish once it has to stop.
const GRACE: Duration = Duration::from_secs(10);
/// How long a worker waits at most before it tries to connect again.
const LONGEST_WAIT: Duration = Duration::from_secs(30);
/// How deep a value may nest to fit in a [`Word`], which adds some levels to the 127
/// that can be read.
const MAX_DEPTH: usize = 120;
/// How often a worker sends what the body wrote to its log.
const LOG_EVERY: Duration = Duration::from_millis(100);

type Channel = remote::Channel<TcpStream>;

/// What the two sides say to each other.
#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Word {
    /// Worker, first of all.
    Join {
        takes: Vec<String>,
        tasks: Vec<TaskId>,
    },
    /// Either, so that the other one knows it is there.
    Alive,
    /// Daemon: everything an attempt needs.
    Start(Box<Start>),
    /// Worker: a line for the log of the attempt.
    Log { line: String },
    /// Worker: a step whose call has ended, to be stored.
    Step { id: u64, step: NewStep },
    /// Daemon: that step is stored.
    Stored { id: u64 },
    /// Worker, last of an attempt.
    Done {
        value: Value,
        spawned: Vec<(String, Value)>,
        ends_schedule: bool,
    },
    /// Worker, last of an attempt.
    Failed { message: String, retry: Retry },
}

/// Sends a word. `Refused` means that it can never be sent, and any other error that the
/// other side is gone.
async fn tell(channel: &mut Channel, word: &Word) -> Result<(), ChannelError> {
    let values: Vec<&Value> = match word {
        Word::Start(start) => {
            let answers = start.recorded.iter().map(|(_, answer)| answer);
            let inputs = start.inputs.values().chain([&start.params]);
            inputs.chain(answers).collect()
        }
        Word::Step { step, .. } => step.result.iter().collect(),
        Word::Done { value, spawned, .. } => {
            let inputs = spawned.iter().map(|(_, input)| input);
            inputs.chain([value]).collect()
        }
        _ => Vec::new(),
    };
    if values
        .into_iter()
        .any(|value| deeper_than(value, MAX_DEPTH))
    {
        return Err(ChannelError::Refused(format!(
            "it nests JSON deeper than {MAX_DEPTH} levels"
        )));
    }
    channel.send(word).await
}

fn cannot_travel(why: &str) -> String {
    format!("what the task reads or gives cannot go to another machine, {why}")
}

/// A task as both sides have it. The version tells whether it is the same code.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct TaskId {
    project: String,
    flow: String,
    /// Inside the run, as `report/clean` for one of an inner flow.
    task: String,
    version: String,
}

#[derive(Serialize, Deserialize)]
struct Start {
    id: TaskId,
    run_id: String,
    /// The task or its instance, as `fetch[3]`.
    name: String,
    attempt: u32,
    params: Value,
    inputs: BTreeMap<String, Value>,
    failures: BTreeMap<String, String>,
    feedback: Vec<String>,
    /// What earlier attempts already asked, with the answers.
    recorded: Vec<(Call, Value)>,
    may_spawn: Vec<String>,
    room: usize,
    limit: usize,
}

/// Lets other machines run the tasks of a daemon, see [`Daemon::workers`](crate::Daemon::workers).
///
/// Only the ones that `vetflow remote allow <name> <key> --role worker` let in may
/// connect. What a worker gets is what each of its tasks reads. It never sees the
/// store nor other secrets than its own.
#[derive(Clone)]
pub struct Workers(Arc<Inner>);

struct Inner {
    address: SocketAddr,
    silence: Duration,
    /// Instead of those of the user.
    given: Option<(Arc<Identity>, Known)>,
    idle: Mutex<Vec<Idle>>,
    /// One for each connection, busy or not.
    present: Mutex<Vec<Present>>,
    /// Told when a worker becomes free.
    freed: Notify,
}

/// A connection of a worker, which is one of the tasks it can run at once.
#[derive(Clone, PartialEq)]
pub(crate) struct Present {
    pub name: String,
    pub takes: Vec<String>,
}

/// Takes the connection off the list however it ends.
struct Leaves<'a>(&'a Workers, Present);

impl Drop for Leaves<'_> {
    fn drop(&mut self) {
        let mut present = self.0.lock_present();
        if let Some(position) = present.iter().position(|one| *one == self.1) {
            present.remove(position);
        }
    }
}

/// A worker with nothing to do.
struct Idle {
    name: String,
    key: PublicKey,
    takes: Vec<String>,
    tasks: Arc<Vec<TaskId>>,
    /// Asks for its connection.
    ask: oneshot::Sender<oneshot::Sender<Lent>>,
}

/// Returns when a worker becomes free, and never without workers. One that does so while
/// nobody waits is found by the next look.
pub(crate) async fn freed(workers: Option<&Workers>) {
    match workers {
        Some(workers) => workers.0.freed.notified().await,
        None => std::future::pending().await,
    }
}

/// A task as the daemon has it, to look for the same one on the workers.
pub(crate) struct WantedTask<'a> {
    pub project: &'a str,
    pub flow: &'a str,
    /// The task or its instance, as `fetch[3]`.
    pub name: &'a str,
    pub version: &'a str,
}

impl WantedTask<'_> {
    /// Whether that is this task, in the same version or in another.
    fn is(&self, id: &TaskId) -> bool {
        (id.project.as_str(), id.flow.as_str()) == (self.project, self.flow)
            && (id.task == self.name || is_instance(self.name, &id.task))
    }
}

/// A worker that is kept for one attempt.
pub(crate) struct Placed {
    pub worker: String,
    key: PublicKey,
    id: TaskId,
    lent: oneshot::Receiver<Lent>,
}

/// The connection of a worker, for one attempt. It is closed unless it is given back.
struct Lent {
    channel: Channel,
    back: oneshot::Sender<Channel>,
}

/// The first of `idle` that can run `task` and the task as it has it, or which worker is
/// missing, in words.
fn fitting(
    idle: &[Idle],
    label: &str,
    task: &WantedTask<'_>,
    retired: &[String],
) -> Result<(usize, TaskId), String> {
    let mut outdated = BTreeSet::new();
    for (position, worker) in idle.iter().enumerate() {
        let takes_it = worker.takes.iter().any(|takes| takes == label);
        if !takes_it || retired.contains(&worker.name) || worker.ask.is_closed() {
            continue;
        }
        let Some(id) = worker.tasks.iter().find(|id| task.is(id)) else {
            continue;
        };
        if id.version == task.version {
            return Ok((position, id.clone()));
        }
        outdated.insert(worker.name.as_str());
    }
    let mut needs = format!("a worker with `{label}`");
    if !outdated.is_empty() {
        let outdated: Vec<&str> = outdated.into_iter().collect();
        needs += &format!(
            " and the same version of the task, which {} should get",
            outdated.join(" and ")
        );
    }
    Err(needs)
}

impl Workers {
    /// Listens at `address`, such as `0.0.0.0:8402`, with the key of the user and the
    /// machines that they allowed.
    pub fn at(address: SocketAddr) -> Self {
        Self::new(address, SILENCE, None)
    }

    /// Like [`Workers::at`] with a key and guests of its own, for a program that
    /// keeps them elsewhere.
    pub fn with_keys(address: SocketAddr, identity: Identity, known: Known) -> Self {
        Self::new(address, SILENCE, Some((Arc::new(identity), known)))
    }

    /// How long a worker may be without a word before its task starts again on
    /// another, 30 seconds by default. Workers are asked six times in that time.
    pub fn silence(self, silence: Duration) -> Self {
        Self::new(self.0.address, silence, self.0.given.clone())
    }

    fn new(address: SocketAddr, silence: Duration, given: Option<(Arc<Identity>, Known)>) -> Self {
        Self(Arc::new(Inner {
            address,
            silence,
            given,
            idle: Mutex::default(),
            present: Mutex::default(),
            freed: Notify::new(),
        }))
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.0.address
    }

    pub(crate) async fn listen(&self) -> Result<TcpListener, Error> {
        let address = self.0.address;
        TcpListener::bind(address)
            .await
            .map_err(|err| Error::Remote(format!("cannot wait for workers at {address}: {err}")))
    }

    /// Lets workers in until `shutdown` fires.
    pub(crate) async fn welcome(self, listener: TcpListener, shutdown: CancellationToken) {
        let identity = match &self.0.given {
            Some((identity, _)) => Arc::clone(identity),
            None => match Identity::of_user() {
                Ok(identity) => Arc::new(identity),
                Err(err) => return tracing::error!("no worker can connect: {err}"),
            },
        };
        let mut connections = JoinSet::new();
        loop {
            let accepted = tokio::select! {
                () = shutdown.cancelled() => return,
                Some(_) = connections.join_next() => continue,
                accepted = listener.accept() => accepted,
            };
            let Ok((stream, from)) = accepted else {
                // Such as too many open files, which others may close.
                sleep(Duration::from_millis(100)).await;
                continue;
            };
            let (workers, identity) = (self.clone(), Arc::clone(&identity));
            connections.spawn(async move {
                if let Err(err) = workers.attend(stream, &identity).await {
                    tracing::warn!(%from, "worker: {err}");
                }
            });
        }
    }

    fn guest(&self, key: &PublicKey) -> Result<Option<(String, Guest)>, Error> {
        let guest = match &self.0.given {
            Some((_, known)) => known.guest(key),
            None => Known::read()?.guest(key),
        };
        Ok(guest.filter(|(_, guest)| guest.roles.contains(&Role::Worker)))
    }

    /// Whether nobody has taken that right away since it came in.
    fn may_work(&self, key: &PublicKey) -> bool {
        self.may_take(key, &[])
    }

    /// Whether it may still work, on all of these.
    fn may_take(&self, key: &PublicKey, labels: &[String]) -> bool {
        self.guest(key).is_ok_and(|guest| {
            guest.is_some_and(|(_, guest)| labels.iter().all(|label| guest.may_take(label)))
        })
    }

    /// Talks to one worker while it has nothing to do, and lends its connection to
    /// the tasks that ask for it.
    async fn attend(&self, stream: TcpStream, identity: &Identity) -> Result<(), Error> {
        let gone = |err: ChannelError| Error::Remote(err.to_string());
        let late = |_| Error::Remote("it did not say hello in time".into());
        let known = |key: &PublicKey| Some((*key, self.guest(key).ok()??));
        let (mut channel, (key, (name, guest))) =
            timeout(HELLO, remote::accept(stream, identity, known))
                .await
                .map_err(late)?
                .map_err(gone)?;
        let joined = timeout(HELLO, channel.recv()).await.map_err(late)?;
        let Some(Word::Join { mut takes, tasks }) = joined.map_err(gone)? else {
            return Err(Error::Remote(format!("{name} did not say what it takes")));
        };
        for label in takes.extract_if(.., |label| !guest.may_take(label)) {
            tracing::warn!(
                worker = name,
                "it asks for tasks of `{label}`, which it may not take"
            );
        }
        tracing::info!(worker = name, ?takes, "worker connected");
        let present = Present {
            name: name.clone(),
            takes: takes.clone(),
        };
        self.lock_present().push(present.clone());
        let _leaves = Leaves(self, present);
        let tasks = Arc::new(tasks);
        loop {
            let (ask, asked) = oneshot::channel();
            self.offer(Idle {
                name: name.clone(),
                key,
                takes: takes.clone(),
                tasks: Arc::clone(&tasks),
                ask,
            });
            let waited = self
                .idle_until_asked(&mut channel, asked, &key, &takes)
                .await;
            let Some(lend_to) = waited else {
                self.idle().retain(|idle| !idle.ask.is_closed());
                tracing::info!(worker = name, "worker gone");
                return Ok(());
            };
            let (back, returned) = oneshot::channel();
            channel = match lend_to.send(Lent { channel, back }) {
                Ok(()) => match returned.await {
                    Ok(channel) => channel,
                    Err(_) => return Ok(()),
                },
                // The attempt ended before it got here.
                Err(lent) => lent.channel,
            };
        }
    }

    /// Waits for a task to ask for the connection, or gives `None` when the worker is
    /// gone or may no longer come in.
    async fn idle_until_asked(
        &self,
        channel: &mut Channel,
        mut asked: oneshot::Receiver<oneshot::Sender<Lent>>,
        key: &PublicKey,
        takes: &[String],
    ) -> Option<oneshot::Sender<Lent>> {
        let mut pulse = Pulse::new(self.0.silence);
        loop {
            tokio::select! {
                biased;
                lend_to = &mut asked => return lend_to.ok(),
                word = channel.recv() => match word {
                    Ok(Some(Word::Alive)) => {}
                    _ => return None,
                },
                () = pulse.beat() => {
                    if !self.may_take(key, takes) || !pulse.send(channel).await {
                        return None;
                    }
                }
            }
        }
    }

    fn lock_present(&self) -> MutexGuard<'_, Vec<Present>> {
        let present = self.0.present.lock();
        present.unwrap_or_else(PoisonError::into_inner)
    }

    /// The connections that there are now.
    pub(crate) fn present(&self) -> Vec<Present> {
        self.lock_present().clone()
    }

    fn idle(&self) -> MutexGuard<'_, Vec<Idle>> {
        self.0.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn offer(&self, worker: Idle) {
        self.idle().push(worker);
        self.0.freed.notify_waiters();
    }

    /// A free worker that takes `label`, has the same task and is not in `retired`, or
    /// which one is missing, in words.
    pub(crate) fn find(
        &self,
        label: &str,
        task: &WantedTask<'_>,
        retired: &[String],
    ) -> Result<Placed, String> {
        let mut idle = self.idle();
        loop {
            let (position, id) = fitting(&idle, label, task, retired)?;
            let worker = idle.remove(position);
            let (lend, lent) = oneshot::channel();
            // It fails for one that has just gone.
            if worker.ask.send(lend).is_ok() {
                return Ok(Placed {
                    worker: worker.name,
                    key: worker.key,
                    id,
                    lent,
                });
            }
        }
    }

    /// Which worker is missing for [`Workers::find`], in words, or `None` when one is free.
    pub(crate) fn missing(
        &self,
        label: &str,
        task: &WantedTask<'_>,
        retired: &[String],
    ) -> Option<String> {
        fitting(&self.idle(), label, task, retired).err()
    }

    /// Runs one attempt on that worker.
    pub(crate) async fn run(&self, placed: Placed, ctx: &TaskCtx) -> Result<Value, TaskError> {
        let Placed {
            worker,
            key,
            id,
            lent,
        } = placed;
        let lost =
            || TaskError::with_retry(format!("the worker {worker} was lost"), Retry::Elsewhere);
        let Lent { mut channel, back } = lent.await.map_err(|_| lost())?;
        let result = self
            .talk(&mut channel, id, &key, ctx)
            .await
            .ok_or_else(lost)?;
        let _ = back.send(channel);
        result
    }

    /// Follows the attempt on the worker to its end, or gives `None` when the worker is
    /// lost.
    async fn talk(
        &self,
        channel: &mut Channel,
        id: TaskId,
        key: &PublicKey,
        ctx: &TaskCtx,
    ) -> Option<Result<Value, TaskError>> {
        let answers = (ctx.journal.recorded.iter())
            .filter_map(|(call, answer)| Some((call.clone(), answer.clone().ok()?)));
        let start = Start {
            id,
            run_id: ctx.run_id.clone(),
            name: ctx.task.clone(),
            attempt: ctx.attempt,
            params: (*ctx.params).clone(),
            inputs: ctx.inputs.clone(),
            failures: ctx.failures.clone(),
            feedback: ctx.feedback.clone(),
            recorded: answers.collect(),
            may_spawn: (*ctx.spawner.allowed).clone(),
            room: ctx.spawner.room,
            limit: ctx.spawner.limit,
        };
        match tell(channel, &Word::Start(Box::new(start))).await {
            Ok(()) => {}
            Err(ChannelError::Refused(why)) => {
                return Some(Err(TaskError::fatal(cannot_travel(&why))));
            }
            Err(_) => return None,
        }
        let mut pulse = Pulse::new(self.0.silence);
        loop {
            let word = tokio::select! {
                biased;
                word = channel.recv() => word.ok()??,
                () = pulse.beat() => match self.may_work(key) && pulse.send(channel).await {
                    true => continue,
                    false => return None,
                },
            };
            match word {
                Word::Alive => {}
                Word::Log { line } => ctx.log(line),
                Word::Step { id, step } => {
                    if let Err(err) = store(ctx, step).await {
                        return Some(Err(err));
                    }
                    channel.send(&Word::Stored { id }).await.ok()?;
                }
                Word::Done {
                    value,
                    spawned,
                    ends_schedule,
                } => {
                    for (task, input) in spawned {
                        if let Err(err) = ctx.spawner.spawn(&task, input) {
                            return Some(Err(err));
                        }
                    }
                    if ends_schedule {
                        ctx.spawner.end_schedule();
                    }
                    return Some(Ok(value));
                }
                Word::Failed { message, retry } => {
                    return Some(Err(TaskError::with_retry(message, retry)));
                }
                Word::Join { .. } | Word::Start(_) | Word::Stored { .. } => return None,
            }
        }
    }
}

/// Stores a step that a worker made.
/// Limit: a budget learns of the call once it is made, so the one that goes over it
/// is the last and not the first that is stopped.
async fn store(ctx: &TaskCtx, step: NewStep) -> Result<(), TaskError> {
    let accounts = &ctx.journal.accounts;
    let within = accounts.take_step();
    if let Some(usage) = step.usage {
        accounts.add(usage);
    }
    let (stored, done) = oneshot::channel();
    let step = NewStep {
        attempt: ctx.attempt,
        ..step
    };
    let save = SaveStep {
        node: ctx.journal.node,
        by_verifier: false,
        step,
        stored,
    };
    let over = || TaskError::fatal("the attempt is over");
    ctx.journal.sender.send(save).map_err(|_| over())?;
    done.await.map_err(|_| over())?;
    within
}

/// Keeps a connection from being taken for dead, and notices when it is.
struct Pulse {
    ticks: tokio::time::Interval,
    silence: Duration,
}

impl Pulse {
    fn new(silence: Duration) -> Self {
        Self {
            ticks: interval(silence / 6),
            silence,
        }
    }

    async fn beat(&mut self) {
        self.ticks.tick().await;
    }

    /// Says that this side is there. False when the other one is not. Whoever calls it
    /// reads first what has arrived, which may have waited while this side was sending.
    async fn send(&self, channel: &mut Channel) -> bool {
        channel.quiet_for() < self.silence
            && matches!(
                timeout(self.silence, channel.send(&Word::Alive)).await,
                Ok(Ok(()))
            )
    }
}

/// Runs tasks of a daemon that is on another machine.
///
/// ```no_run
/// use vetflow_core::{CancellationToken, Flow, Task, Worker};
/// use vetflow_core::remote::Known;
///
/// # async fn demo() -> Result<(), vetflow_core::Error> {
/// let train = Task::new("train", |_| async { Ok("weights".into()) }).on("gpu");
/// let flow = Flow::new("models").task(train);
/// // As `vetflow remote add minipc minipc.lan:8402 <key>` left it.
/// let minipc = Known::read()?.host("minipc")?;
/// Worker::new(minipc.address, minipc.key)
///     .flow(flow)
///     .takes(["gpu"])
///     .run(CancellationToken::new())
///     .await
/// # }
/// ```
///
/// Limit: a body that runs here can neither take turns of a pool with
/// [`TaskCtx::turn`] nor read other runs with [`TaskCtx::output_of`], since both
/// need the store.
pub struct Worker {
    address: String,
    key: PublicKey,
    identity: Option<Identity>,
    flows: Vec<Flow>,
    takes: Vec<String>,
    slots: usize,
}

impl Worker {
    /// A worker of the daemon at `address`, with its port, whose key is `key`.
    pub fn new(address: impl Into<String>, key: PublicKey) -> Self {
        Self {
            address: address.into(),
            key,
            identity: None,
            flows: Vec::new(),
            takes: Vec::new(),
            slots: 1,
        }
    }

    /// Who it is to the daemon, instead of the user.
    pub fn identity(mut self, identity: Identity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// A flow whose tasks it has. The daemon needs the same one, with the same
    /// project and versions.
    pub fn flow(mut self, flow: Flow) -> Self {
        self.flows.push(flow);
        self
    }

    /// The labels of the tasks that it takes, as [`Task::on`](crate::Task::on) gives them.
    pub fn takes<I, S>(mut self, labels: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.takes.extend(labels.into_iter().map(Into::into));
        self
    }

    /// How many tasks it runs at once, one by default.
    pub fn slots(mut self, slots: usize) -> Self {
        self.slots = slots;
        self
    }

    /// Works until `shutdown` fires. The tasks it has then get up to 10 seconds, and go
    /// on elsewhere after that. It keeps trying to connect when the daemon is not there.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), Error> {
        let mut tasks = HashMap::new();
        for flow in &self.flows {
            for planned in flow.plan()?.tasks {
                if planned.task.on.is_some() {
                    let id = TaskId {
                        project: flow.project.clone(),
                        flow: flow.name.clone(),
                        task: planned.name.clone(),
                        version: planned.task.version.clone(),
                    };
                    let name = (id.project.clone(), id.flow.clone(), id.task.clone());
                    tasks.insert(name, (id, planned.task.clone()));
                }
            }
        }
        let identity = match self.identity {
            Some(identity) => identity,
            None => Identity::of_user()?,
        };
        let bench = Arc::new(Bench {
            address: self.address,
            key: self.key,
            identity,
            takes: self.takes,
            tasks,
        });
        let mut slots = JoinSet::new();
        for _ in 0..self.slots {
            let (bench, shutdown) = (Arc::clone(&bench), shutdown.clone());
            slots.spawn(async move { bench.keep_working(shutdown).await });
        }
        shutdown.cancelled().await;
        // Past this the tasks left are dropped, and start again on another worker.
        let all = async { while slots.join_next().await.is_some() {} };
        let _ = timeout(GRACE, all).await;
        Ok(())
    }
}

/// What every connection of a worker needs.
struct Bench {
    address: String,
    key: PublicKey,
    identity: Identity,
    takes: Vec<String>,
    /// By project, flow and name.
    tasks: HashMap<(String, String, String), (TaskId, Task)>,
}

impl Bench {
    async fn keep_working(&self, shutdown: CancellationToken) {
        let mut wait = Duration::from_millis(100);
        while !shutdown.is_cancelled() {
            match self.connect().await {
                Ok(mut channel) => {
                    tracing::info!(daemon = self.address, "waiting for tasks");
                    wait = Duration::from_millis(100);
                    self.work(&mut channel, &shutdown).await;
                }
                Err(err) => {
                    tracing::warn!(daemon = self.address, "cannot work for it: {err}");
                    wait = (wait * 2).min(LONGEST_WAIT);
                }
            }
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = sleep(wait) => {}
            }
        }
    }

    async fn connect(&self) -> Result<Channel, ChannelError> {
        let late = |_| ChannelError::Refused("it does not answer".into());
        let connecting = async {
            let stream = TcpStream::connect(&self.address).await?;
            remote::connect(stream, &self.identity, &self.key).await
        };
        let mut channel = timeout(HELLO, connecting).await.map_err(late)??;
        let tasks = self.tasks.values().map(|(id, _)| id.clone()).collect();
        let takes = self.takes.clone();
        channel.send(&Word::Join { takes, tasks }).await?;
        Ok(channel)
    }

    /// Runs what the daemon sends until either side is gone.
    async fn work(&self, channel: &mut Channel, shutdown: &CancellationToken) {
        let mut pulse = Pulse::new(SILENCE);
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return,
                word = channel.recv() => match word {
                    Ok(Some(Word::Alive)) => {
                        if !answer(channel).await {
                            return;
                        }
                    }
                    Ok(Some(Word::Start(start))) => {
                        if !self.attempt(channel, *start).await {
                            return;
                        }
                    }
                    _ => return,
                },
                () = pulse.beat() => {
                    if !pulse.send(channel).await {
                        return;
                    }
                }
            }
        }
    }

    /// Runs one attempt. False when the daemon went away, or gave up on it.
    async fn attempt(&self, channel: &mut Channel, start: Start) -> bool {
        let id = &start.id;
        let name = (id.project.clone(), id.flow.clone(), id.task.clone());
        let Some((_, task)) = self.tasks.get(&name) else {
            return false;
        };
        tracing::info!(run = start.run_id, task = start.name, "running");
        let cancel = CancellationToken::new();
        // Whatever ends this tells the body, also one that blocks its thread.
        let _over = cancel.clone().drop_guard();
        let (log_sender, mut lines) = std_mpsc::channel();
        let (step_sender, mut steps) = mpsc::unbounded_channel();
        let body = run_body(task.clone(), start, cancel, log_sender, step_sender);
        tokio::pin!(body);
        let mut saving = HashMap::new();
        let mut next = 0;
        let mut pulse = Pulse::new(SILENCE);
        let mut read_log = interval(LOG_EVERY);
        let last = loop {
            let alive = tokio::select! {
                biased;
                Some(save) = steps.recv() => {
                    let SaveStep { step, stored, .. } = save;
                    next += 1;
                    saving.insert(next, stored);
                    match tell(channel, &Word::Step { id: next, step }).await {
                        Err(ChannelError::Refused(why)) => break Word::Failed {
                            message: cannot_travel(&why),
                            retry: Retry::Never,
                        },
                        told => told.is_ok(),
                    }
                }
                last = &mut body => break last,
                word = channel.recv() => match word {
                    Ok(Some(Word::Alive)) => answer(channel).await,
                    Ok(Some(Word::Stored { id })) => {
                        if let Some(stored) = saving.remove(&id) {
                            let _: Result<(), ()> = stored.send(());
                        }
                        true
                    }
                    _ => false,
                },
                _ = read_log.tick() => send_log(channel, &mut lines).await,
                () = pulse.beat() => pulse.send(channel).await,
            };
            if !alive {
                tracing::warn!("the daemon gave up on the task or went away");
                return false;
            }
        };
        if !send_log(channel, &mut lines).await {
            return false;
        }
        match tell(channel, &last).await {
            Err(ChannelError::Refused(why)) => {
                let message = cannot_travel(&why);
                let retry = Retry::Never;
                let failed = Word::Failed { message, retry };
                channel.send(&failed).await.is_ok()
            }
            told => told.is_ok(),
        }
    }
}

/// Tells the daemon at once that this worker is there, since only the daemon knows how
/// long it waits to hear it.
async fn answer(channel: &mut Channel) -> bool {
    channel.send(&Word::Alive).await.is_ok()
}

async fn send_log(channel: &mut Channel, lines: &mut std_mpsc::Receiver<LogLine>) -> bool {
    while let Ok(line) = lines.try_recv() {
        if channel.send(&Word::Log { line: line.line }).await.is_err() {
            return false;
        }
    }
    true
}

/// Runs the body as the engine would, with the secrets of this machine, and gives what
/// to tell the daemon.
async fn run_body(
    task: Task,
    start: Start,
    cancel: CancellationToken,
    log_sender: std_mpsc::Sender<LogLine>,
    step_sender: mpsc::UnboundedSender<SaveStep>,
) -> Word {
    let failed = |err: TaskError, secrets: &[Arc<Secret>]| Word::Failed {
        message: redact_text(&err.to_string(), &refs(secrets)),
        retry: err.retry,
    };
    let secrets = match read_secrets(task.secrets.clone()).await {
        Ok(secrets) => secrets,
        Err(err) => return failed(err, &[]),
    };
    let values: Vec<Arc<Secret>> = secrets.values().cloned().collect();
    let recorded = start.recorded.into_iter();
    let spawner = Spawner {
        task: start.name.clone(),
        allowed: Arc::new(start.may_spawn),
        room: start.room,
        limit: start.limit,
        asked: Arc::new(Mutex::new(Some(Vec::new()))),
        ends_schedule: Arc::default(),
    };
    let ctx = TaskCtx {
        turns: Turns::new(None, &start.run_id, &start.name, None),
        run_id: start.run_id,
        attempt: start.attempt,
        params: Arc::new(start.params),
        inputs: start.inputs,
        failures: start.failures,
        feedback: start.feedback,
        cancel,
        logger: Logger {
            sender: log_sender,
            task: start.name.clone(),
            attempt: start.attempt,
            secrets: values.clone(),
        },
        task: start.name,
        secrets,
        spawner: spawner.clone(),
        journal: Journal {
            sender: step_sender,
            node: 0,
            attempt: start.attempt,
            verifier: None,
            secrets: values.clone(),
            recorded: Arc::new(recorded.map(|(call, answer)| (call, Ok(answer))).collect()),
            replay: None,
            gate: None,
            made: Arc::default(),
            accounts: Accounts::default(),
            asks: false,
        },
        earlier: EarlierRuns {
            store: None,
            labels: Arc::default(),
        },
        run_key: Arc::new(RunKey::generate()),
    };
    // On a task of its own, so that a panic is an error like any other and a long
    // answer does not keep this side from saying that it is there.
    let own = values.clone();
    let body = AbortOnDropHandle::new(tokio::spawn(async move {
        let value = (task.body)(ctx).await?;
        // The daemon does not have these secrets, so only this side can hide them.
        let hide = |value| redact_value(value, &refs(&own));
        Ok(Word::Done {
            value: hide(value),
            ends_schedule: spawner.ends_schedule(),
            spawned: (spawner.take().into_iter())
                .map(|(task, input)| (task, hide(input)))
                .collect(),
        })
    }));
    let result = body.await.unwrap_or_else(|err| match err.try_into_panic() {
        Ok(panic) => Err(TaskError::msg(format!(
            "panicked: {}",
            panic_message(panic)
        ))),
        Err(_) => Err(TaskError::msg("the body was stopped")),
    });
    result.unwrap_or_else(|err| failed(err, &values))
}

fn refs(secrets: &[Arc<Secret>]) -> Vec<&Secret> {
    secrets.iter().map(Arc::as_ref).collect()
}
