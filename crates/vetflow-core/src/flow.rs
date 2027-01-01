//! Declaring flows and tasks, and validating them into an executable plan.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::channel::RunKey;
use crate::hooks::Hook;
use crate::labels::{self, Labels};
use crate::late::Late;
use crate::verify::{VERIFY_TIMEOUT, Verifier};
use crate::{
    Budget, EarlierRuns, Error, Journal, Logger, OnReject, Policy, Pool, RunReport, RunState,
    Secret, SecretRef, Spawner, Turn, Turns, Verdict, VerifyCtx, WaitFor, WaitUntil, shape,
};

/// Error returned by a task body. Any `std::error::Error` converts into it.
#[derive(Debug, Clone)]
pub struct TaskError {
    message: String,
    pub(crate) retry: Retry,
    over_budget: bool,
    /// It is no error, a task that asks found nothing yet.
    pub(crate) not_ready: bool,
}

/// Whether an error leaves room for the retries of its task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Retry {
    Never,
    /// After the delay of the task, which grows with each failure.
    WithBackoff,
    After(Duration),
    /// The worker that ran it was lost, which is no fault of the task.
    Elsewhere,
}

impl TaskError {
    pub fn msg(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry: Retry::WithBackoff,
            over_budget: false,
            not_ready: false,
        }
    }

    /// Fails the task at once, skipping its retries, for errors another attempt
    /// cannot fix.
    pub fn fatal(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry: Retry::Never,
            over_budget: false,
            not_ready: false,
        }
    }

    /// Makes the next attempt, if the task has retries left, wait for `delay` in
    /// place of its own retry delay, such as what a service asks for in
    /// `Retry-After`.
    pub fn retry_after(message: impl Into<String>, delay: Duration) -> Self {
        Self {
            retry: Retry::After(delay),
            ..Self::msg(message)
        }
    }

    /// One that another machine told of.
    pub(crate) fn with_retry(message: impl Into<String>, retry: Retry) -> Self {
        Self {
            retry,
            ..Self::msg(message)
        }
    }

    pub(crate) fn over_budget(message: impl Into<String>) -> Self {
        Self {
            over_budget: true,
            ..Self::fatal(message)
        }
    }

    fn not_ready() -> Self {
        Self {
            not_ready: true,
            ..Self::fatal("it is not ready yet")
        }
    }

    /// Whether a [`Budget`] did not let a call start. A body can catch it to
    /// return what it has so far, and otherwise the task fails without retries.
    pub fn is_over_budget(&self) -> bool {
        self.over_budget
    }
}

impl<E: std::error::Error> From<E> for TaskError {
    fn from(err: E) -> Self {
        Self::msg(err.to_string())
    }
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// What a task body receives.
#[non_exhaustive]
pub struct TaskCtx {
    pub run_id: String,
    pub task: String,
    pub attempt: u32,
    pub params: Arc<Value>,
    pub inputs: BTreeMap<String, Value>,
    /// What did not succeed among the dependencies, with its state and reason.
    /// These are the instances that a mapped or spawned task tolerated, as
    /// `fetch[3]`, and whole tasks under [`RunIf::AllDone`] or
    /// [`RunIf::AnyFailed`].
    pub failures: BTreeMap<String, String>,
    /// Under [`OnReject::Repair`], why each earlier output of this task was
    /// rejected, oldest first, as `<verifier>: <feedback>`.
    pub feedback: Vec<String>,
    /// Cancelled once nobody waits for the body, because a person cancelled the
    /// task, its time ran out or the engine is stopping.
    pub cancel: CancellationToken,
    pub(crate) secrets: BTreeMap<String, Arc<Secret>>,
    pub(crate) logger: Logger,
    pub(crate) spawner: Spawner,
    pub(crate) journal: Journal,
    pub(crate) earlier: EarlierRuns,
    pub(crate) turns: Turns,
    /// The run's key pair, for the channel of `process` tasks.
    pub(crate) run_key: Arc<RunKey>,
}

impl TaskCtx {
    /// Output of the dependency `task`, deserialised into `T`.
    pub fn input<T: serde::de::DeserializeOwned>(&self, task: &str) -> Result<T, TaskError> {
        let value = self
            .inputs
            .get(task)
            .ok_or_else(|| TaskError::msg(format!("no input from task `{task}`")))?;
        Ok(T::deserialize(value)?)
    }

    /// Runs blocking work on a blocking thread, so the other tasks and the lease
    /// renewal carry on. A panic in `work` becomes a task error.
    /// Limit: a timeout or cancel ends the task, but the thread runs until `work`
    /// returns. `work` can check a clone of `ctx.cancel` to stop early.
    pub async fn blocking<F, T>(&self, work: F) -> Result<T, TaskError>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        match tokio::task::spawn_blocking(work).await {
            Ok(value) => Ok(value),
            Err(err) if err.is_panic() => Err(TaskError::msg(format!(
                "blocking work panicked: {}",
                panic_message(err.into_panic())
            ))),
            Err(_) => Err(TaskError::msg("blocking work was aborted")),
        }
    }

    /// Adds `line` to this attempt's log, with the task's secrets replaced.
    pub fn log(&self, line: impl AsRef<str>) {
        self.logger.log(line);
    }

    /// A copy of the logger, for code that runs apart from the body.
    #[doc(hidden)]
    pub fn logger(&self) -> Logger {
        self.logger.clone()
    }

    /// Adds an instance of `task` to the run, which reads `input` as the
    /// input its [`Spawned`] names. It starts once this task succeeds, after
    /// its verifiers and its approval if it has any, and it never runs if
    /// this attempt fails or its output is rejected.
    /// Limit: a `process` task cannot spawn.
    pub fn spawn(&self, task: &str, input: impl Serialize) -> Result<(), TaskError> {
        self.spawner.spawn(task, input)
    }

    /// What `task` returned in another run, such as one of `after_runs`, which
    /// [`Schedule::after`](crate::Schedule::after) gives. Fails when that task did
    /// not succeed, and when its output has a label that this task neither
    /// declares nor reads from its own dependencies.
    pub async fn output_of<T: serde::de::DeserializeOwned>(
        &self,
        run_id: &str,
        task: &str,
    ) -> Result<T, TaskError> {
        let (earlier, run_id, task) = (self.earlier.clone(), run_id.to_owned(), task.to_owned());
        let output = tokio::task::spawn_blocking(move || earlier.output_of(&run_id, &task));
        Ok(T::deserialize(output.await??)?)
    }

    /// A copy of what reads other runs, for code that runs apart from the body.
    #[doc(hidden)]
    pub fn earlier_runs(&self) -> EarlierRuns {
        self.earlier.clone()
    }

    /// Waits until `pool` has room for one more call and takes its slot, which is
    /// free again when the result is dropped. The wait does not count against the
    /// timeout of the task, though it does against a budget of time. Inside the
    /// call of a step, an answer that is already stored takes no turn.
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # use vetflow_core::{Pool, Task, TaskError};
    /// # async fn ask(prompt: &str) -> Result<String, TaskError> { Ok(prompt.into()) }
    /// let plan = Task::new("plan", |ctx| async move {
    ///     let model = Pool::rate("openai", 50, Duration::from_secs(60));
    ///     let call = async |prompt, _| {
    ///         let _turn = ctx.turn(&model).await?;
    ///         ask(prompt).await
    ///     };
    ///     Ok(ctx.step("ask", "Plan the trip", call).await?.into())
    /// });
    /// ```
    ///
    /// Limit: a call that waits for a turn while it holds the last slot of the
    /// same pool waits for ever, so take one at a time.
    pub async fn turn(&self, pool: &Pool) -> Result<Turn, TaskError> {
        self.turns.take(pool).await
    }

    /// A copy of what takes turns, for code that runs apart from the body.
    #[doc(hidden)]
    pub fn turns(&self) -> Turns {
        self.turns.clone()
    }

    /// Ends the schedule that started this run, for a flow whose work is done,
    /// such as a study that has all its data. It takes effect once this attempt
    /// succeeds, and the run goes on as usual. A run that no schedule started
    /// has nothing to end.
    pub fn end_schedule(&self) {
        self.spawner.end_schedule();
    }

    /// A copy of the spawner, for code that runs apart from the body.
    #[doc(hidden)]
    pub fn spawner(&self) -> Spawner {
        self.spawner.clone()
    }

    /// The secret the task declared under `name`.
    pub fn secret(&self, name: &str) -> Result<&Secret, TaskError> {
        self.secrets
            .get(name)
            .map(|secret| secret.as_ref())
            .ok_or_else(|| TaskError::msg(format!("no secret `{name}` declared")))
    }
}

pub(crate) type TaskFuture = Pin<Box<dyn Future<Output = Result<Value, TaskError>> + Send>>;
pub(crate) type TaskFn = Arc<dyn Fn(TaskCtx) -> TaskFuture + Send + Sync>;

/// When a task runs, given how its dependencies ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum RunIf {
    /// Every dependency succeeded.
    #[default]
    AllSucceeded,
    /// Every dependency ended, whatever the result. For cleaning up.
    AllDone,
    /// Every dependency ended and at least one did not succeed. For reporting a failure.
    AnyFailed,
}

pub(crate) type KeyFn = Arc<dyn Fn(&Value) -> Result<String, TaskError> + Send + Sync>;

type HoldsFn =
    Arc<dyn Fn(&BTreeMap<String, Value>, &Value) -> Result<bool, TaskError> + Send + Sync>;

/// A test on the inputs of a task and the params of its run that decides whether it runs.
#[derive(Clone)]
pub(crate) struct Condition {
    pub name: String,
    holds: HoldsFn,
}

impl Condition {
    pub fn holds(
        &self,
        inputs: &BTreeMap<String, Value>,
        params: &Value,
    ) -> Result<bool, TaskError> {
        std::panic::catch_unwind(AssertUnwindSafe(|| (self.holds)(inputs, params)))
            .unwrap_or_else(|panic| {
                let message = panic_message(panic);
                Err(TaskError::msg(format!("panicked: {message}")))
            })
            .map_err(|err| TaskError::msg(format!("condition `{}`: {err}", self.name)))
    }
}

/// Makes a task run once per element of a list that an earlier task returns.
#[derive(Clone)]
pub struct Map {
    /// The task that returns the list.
    pub(crate) over: String,
    /// The input name each instance reads its element under.
    pub(crate) item: String,
    pub(crate) key: Option<KeyFn>,
    pub(crate) tolerate: u32,
}

impl Map {
    /// One instance per element of the output of `task`, which each instance
    /// reads as the input `item` in place of the whole list.
    pub fn over(task: impl Into<String>, item: impl Into<String>) -> Self {
        Self {
            over: task.into(),
            item: item.into(),
            key: None,
            tolerate: 0,
        }
    }

    /// Names each instance after its element, as in `fetch[madrid]`, instead
    /// of its position. Two elements with the same key fail the task.
    /// Limit: names are metadata, readable without the master key, so a key
    /// must not hold private data.
    pub fn key<F>(mut self, key: F) -> Self
    where
        F: Fn(&Value) -> Result<String, TaskError> + Send + Sync + 'static,
    {
        self.key = Some(Arc::new(key));
        self
    }

    /// How many instances may fail or be cancelled without failing the task.
    /// Their outputs are left out of its list.
    pub fn tolerate(mut self, failures: u32) -> Self {
        self.tolerate = failures;
        self
    }

    /// The name of each instance of the mapped task `task`, in order.
    pub(crate) fn names(&self, task: &str, elements: &[Value]) -> Result<Vec<String>, TaskError> {
        let mut names = Vec::with_capacity(elements.len());
        let mut seen = HashSet::with_capacity(elements.len());
        for (position, element) in elements.iter().enumerate() {
            let key = match &self.key {
                Some(key) => std::panic::catch_unwind(AssertUnwindSafe(|| key(element)))
                    .unwrap_or_else(|panic| {
                        Err(TaskError::msg(format!(
                            "panicked: {}",
                            panic_message(panic)
                        )))
                    })
                    .map_err(|err| {
                        TaskError::fatal(format!("the key of element {position} failed: {err}"))
                    })?,
                None => position.to_string(),
            };
            if !seen.insert(key.clone()) {
                return Err(TaskError::fatal(format!(
                    "two elements have the key `{key}`"
                )));
            }
            names.push(format!("{task}[{key}]"));
        }
        Ok(names)
    }
}

/// Makes the instances of a task come from the tasks that call
/// [`TaskCtx::spawn`] with its name.
#[derive(Clone)]
pub struct Spawned {
    /// The tasks that may spawn it, besides itself.
    pub(crate) by: Vec<String>,
    /// The input name each instance reads what it was spawned with under.
    pub(crate) item: String,
    pub(crate) tolerate: u32,
}

impl Spawned {
    /// Instances spawned by any of `tasks` or by other instances of the task
    /// itself, which read what they were given as the input `item`.
    pub fn by<I, S>(tasks: I, item: impl Into<String>) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            by: tasks.into_iter().map(Into::into).collect(),
            item: item.into(),
            tolerate: 0,
        }
    }

    /// How many instances may fail or be cancelled without failing the task.
    /// Their outputs are left out of its list.
    pub fn tolerate(mut self, failures: u32) -> Self {
        self.tolerate = failures;
        self
    }
}

/// Whether `name` is how an instance of `task` is called.
pub(crate) fn is_instance(name: &str, task: &str) -> bool {
    name.strip_prefix(task)
        .is_some_and(|rest| rest.starts_with('[') && rest.ends_with(']'))
}

type ParamsFn =
    Arc<dyn Fn(&BTreeMap<String, Value>, &Value) -> Result<Value, TaskError> + Send + Sync>;

/// The flow that a task stands for.
#[derive(Clone)]
pub(crate) struct Inner {
    pub(crate) flow: Flow,
    /// The task of the flow whose output is the output of the whole.
    pub(crate) result: String,
}

impl Inner {
    fn result_task(&self) -> Option<&Task> {
        self.flow.tasks.iter().find(|task| task.name == self.result)
    }
}

/// One unit of work: a body plus the options that control how it is run.
#[derive(Clone)]
pub struct Task {
    pub(crate) name: String,
    pub(crate) after: Vec<String>,
    /// Groups of tasks of which one has to succeed.
    pub(crate) after_any: Vec<Vec<String>>,
    /// Tasks whose outputs have to differ from the last time.
    pub(crate) after_changed: Vec<String>,
    after_verified: Vec<String>,
    pub(crate) conditions: Vec<Condition>,
    returns: Option<Value>,
    reads: Vec<(String, Value)>,
    pub(crate) retries: u32,
    pub(crate) retry_delay: Duration,
    pub(crate) timeout: Option<Duration>,
    pub(crate) pool: Option<Pool>,
    /// The label of the workers it is for, `None` for this process.
    pub(crate) on: Option<String>,
    pub(crate) budget: Option<Budget>,
    pub(crate) cache: bool,
    pub(crate) version: String,
    pub(crate) secrets: BTreeMap<String, SecretRef>,
    pub(crate) run_if: RunIf,
    pub(crate) verifiers: Vec<Verifier>,
    /// What is wrong with one of them, if something is.
    pub(crate) unfit_verifier: Option<String>,
    pub(crate) on_reject: OnReject,
    /// Who has to approve its outputs, if anyone.
    pub(crate) approval: Option<String>,
    pub(crate) map: Option<Map>,
    pub(crate) spawned: Option<Spawned>,
    /// The flow it runs in place of a body.
    pub(crate) inner: Option<Inner>,
    inner_params: Option<ParamsFn>,
    /// The event it waits for in place of a body.
    pub(crate) wait: Option<WaitFor>,
    /// How often its body asks, for one that waits until it finds something.
    pub(crate) asks: Option<WaitUntil>,
    pub(crate) labels: Vec<String>,
    /// Labels of what it reads that its output no longer has.
    pub(crate) removes: Vec<String>,
    /// Where its body sends data, `None` when it does not say.
    pub(crate) sends_to: Option<Vec<String>>,
    pub(crate) verifiers_send_to: Vec<String>,
    pub(crate) body: TaskFn,
}

impl Task {
    pub fn new<F, Fut>(name: impl Into<String>, body: F) -> Self
    where
        F: Fn(TaskCtx) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, TaskError>> + Send + 'static,
    {
        Self {
            name: name.into(),
            after: Vec::new(),
            after_any: Vec::new(),
            after_changed: Vec::new(),
            after_verified: Vec::new(),
            conditions: Vec::new(),
            returns: None,
            reads: Vec::new(),
            retries: 0,
            retry_delay: Duration::from_millis(200),
            timeout: None,
            pool: None,
            on: None,
            budget: None,
            cache: false,
            version: "1".into(),
            secrets: BTreeMap::new(),
            run_if: RunIf::AllSucceeded,
            verifiers: Vec::new(),
            unfit_verifier: None,
            on_reject: OnReject::default(),
            approval: None,
            map: None,
            spawned: None,
            inner: None,
            inner_params: None,
            wait: None,
            asks: None,
            labels: Vec::new(),
            removes: Vec::new(),
            sends_to: None,
            verifiers_send_to: Vec::new(),
            body: Arc::new(move |ctx| Box::pin(body(ctx))),
        }
    }

    /// Changes what the body returns before it is checked and stored, such as the
    /// output of a program. An error fails the attempt.
    pub fn map_output<F, Fut>(mut self, change: F) -> Self
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, TaskError>> + Send + 'static,
    {
        let (body, change) = (self.body, Arc::new(change));
        self.body = Arc::new(move |ctx| {
            let (work, change) = (body(ctx), Arc::clone(&change));
            Box::pin(async move { change(work.await?).await })
        });
        self
    }

    /// Runs `flow` as one task, whose output is the one of its task `result`.
    /// Its tasks join the run as `<name>/<task>`, each with its own state,
    /// attempts and cache entry, so a cancel, a pause or a retry reaches them
    /// like any other. They start once this task could, and it ends when they
    /// all have. The `max_parallel` and `max_instances` of `flow` limit its own
    /// tasks, which also count for the flow around it.
    ///
    /// It takes dependencies and conditions, but no `run_if` rule, and what
    /// is about an attempt or an output, such as retries or verifiers, goes on
    /// the tasks of `flow`.
    pub fn flow(name: impl Into<String>, flow: Flow, result: impl Into<String>) -> Self {
        let mut task = Self::new(name, |_| async {
            Err(TaskError::fatal("a flow has no body of its own"))
        });
        task.inner = Some(Inner {
            flow,
            result: result.into(),
        });
        task
    }

    /// Waits for an event, whose data is the output of the task. While nothing else
    /// can go on the run is `waiting` and no process has it, and a daemon takes it
    /// again when the event is sent with [`Store::send_event`](crate::Store::send_event)
    /// or when the time to wait has passed.
    ///
    /// It takes dependencies, conditions and verifiers. One that rejects the event
    /// with [`OnReject::Retry`] makes the task wait for the next one.
    pub fn wait_for(name: impl Into<String>, event: WaitFor) -> Self {
        let mut task = Self::new(name, |_| async {
            Err(TaskError::fatal("an event has no body of its own"))
        });
        task.wait = Some(event);
        task
    }

    /// Asks from time to time until `ask` finds something, which is the output of the
    /// task. `None` means that it is not ready yet. The task is `waiting` between one
    /// question and the next, and takes none of the places of the flow. While nothing
    /// else can go on, a daemon leaves the run and takes it again when it is time to
    /// ask. [`Engine::run`](crate::Engine::run) stays until the end, since nobody else
    /// would.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use serde_json::json;
    /// # use vetflow_core::{Task, WaitUntil};
    /// let hourly = WaitUntil::every(Duration::from_secs(30)).within(Duration::from_secs(3600));
    /// let export = Task::wait_until("export", hourly, |_| async {
    ///     let file = "inbox/export.csv";
    ///     Ok(std::fs::exists(file)?.then(|| json!(file)))
    /// });
    /// ```
    ///
    /// The history does not tell each question, only the first and the last. An error
    /// in `ask` is one of the task, with its retries, and so is a question that takes
    /// more than ten minutes. The body cannot make steps, whose answers would be the
    /// same each time, or spawn tasks. A replay takes what the old run found.
    pub fn wait_until<F, Fut>(name: impl Into<String>, wait: WaitUntil, ask: F) -> Self
    where
        F: Fn(TaskCtx) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<Value>, TaskError>> + Send + 'static,
    {
        let mut task = Self::new(name, move |ctx| {
            let answer = ask(ctx);
            async move { answer.await?.ok_or_else(TaskError::not_ready) }
        });
        task.asks = Some(wait);
        task
    }

    /// Makes the params of a [`Task::flow`] from the outputs of the tasks it
    /// runs after and the params of the run, in that order. Without it the
    /// flow gets the params of the run as they are.
    /// Limit: it runs on the scheduler, so it must not do slow work.
    pub fn params<F>(mut self, params: F) -> Self
    where
        F: Fn(&BTreeMap<String, Value>, &Value) -> Result<Value, TaskError> + Send + Sync + 'static,
    {
        self.inner_params = Some(Arc::new(params));
        self
    }

    /// Tasks that must be `done` first. Their outputs become this task's inputs.
    pub fn after<I, S>(mut self, tasks: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.after.extend(tasks.into_iter().map(Into::into));
        self
    }

    /// Starts the task as soon as one of `tasks` succeeds, and skips it when
    /// none does. Those that have not succeeded by then give `null` as input
    /// and go on by themselves.
    pub fn after_any<I, S>(mut self, tasks: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let group = tasks.into_iter().map(Into::into).collect();
        self.after_any.push(group);
        self
    }

    /// Like [`Task::after`], and skips the task when the output of one of them
    /// is the same as in the last run of the flow that succeeded with the
    /// same params. Without such a run it counts as changed.
    pub fn after_changed<I, S>(mut self, tasks: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for task in tasks {
            let task = task.into();
            self.after.push(task.clone());
            self.after_changed.push(task);
        }
        self
    }

    /// Like [`Task::after`], and refuses the flow unless each of them has a
    /// verifier or an approval.
    pub fn after_verified<I, S>(mut self, tasks: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for task in tasks {
            let task = task.into();
            self.after.push(task.clone());
            self.after_verified.push(task);
        }
        self
    }

    /// Skips the task unless `holds` is true of its inputs and the params of the
    /// run, in that order, once its dependencies ended. With several conditions they all have to hold. The
    /// history shows `name` when it does not, and an error in it fails the
    /// task.
    /// Limit: it runs on the scheduler, so it must not do slow work.
    pub fn when<F>(mut self, name: impl Into<String>, holds: F) -> Self
    where
        F: Fn(&BTreeMap<String, Value>, &Value) -> Result<bool, TaskError> + Send + Sync + 'static,
    {
        self.conditions.push(Condition {
            name: name.into(),
            holds: Arc::new(holds),
        });
        self
    }

    /// Declares the output as a JSON Schema, such as one written with `json!`
    /// or made by `schemars`. A flow where a later task [reads](Self::reads)
    /// something else is refused before it runs. The output itself is not
    /// checked, which is what `Task::schema` does.
    pub fn returns(mut self, schema: impl Into<Value>) -> Self {
        self.returns = Some(schema.into());
        self
    }

    /// Declares what the task expects from `input`, a task it runs after or
    /// the element it gets when it is mapped, as a JSON Schema. The flow is
    /// refused when what that task [returns](Self::returns) cannot be read as
    /// that. Each thing it may return has to fit, so a possible null has to be
    /// expected.
    pub fn reads(mut self, input: impl Into<String>, schema: impl Into<Value>) -> Self {
        self.reads.push((input.into(), schema.into()));
        self
    }

    /// Extra attempts after an error, timeout or panic, with exponential backoff.
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = retries;
        self
    }

    /// Wait before the first retry, 200 ms by default, doubling up to 256 times that.
    pub fn retry_delay(mut self, delay: Duration) -> Self {
        self.retry_delay = delay;
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Makes each attempt take a slot of the pool while it runs. It waits as
    /// `pending` when none is free, which does not count against its timeout.
    /// Verifiers and answers from the cache take no slot.
    pub fn pool(mut self, pool: Pool) -> Self {
        self.pool = Some(pool);
        self
    }

    /// Runs its body on another machine, one with a [`Worker`](crate::Worker) that takes
    /// `label`, such as `gpu`. It needs a daemon with
    /// [`Daemon::workers`](crate::Daemon::workers), and the worker needs the same flow.
    /// While no worker is free the task waits, which does not count against its timeout.
    /// Its secrets are read on that machine, and everything else stays the same.
    pub fn on(mut self, label: impl Into<String>) -> Self {
        self.on = Some(label.into());
        self
    }

    /// Limits what all its attempts in a run may use together, verifiers
    /// included. Once it is used up no other step makes its call, which fails
    /// the task without retries, and someone who retries it by hand gives it
    /// the whole budget again. Each instance of a mapped or spawned task has
    /// its own, so a limit for all of them goes on the flow.
    /// Limit: a call says what it used once it was made, so the last one can
    /// go past the budget, and so can several made at the same time.
    pub fn budget(mut self, budget: Budget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Reuse a stored output when name, version, inputs and params match.
    pub fn cache(mut self, cache: bool) -> Self {
        self.cache = cache;
        self
    }

    /// A secret read with `ctx.secret(name)` on every attempt and redacted from
    /// errors and outputs.
    pub fn secret(mut self, name: impl Into<String>, source: SecretRef) -> Self {
        self.secrets.insert(name.into(), source);
        self
    }

    /// When the task runs, given how its dependencies ended. With a rule other
    /// than the default, a dependency that did not succeed gives `null` as input.
    pub fn run_if(mut self, rule: RunIf) -> Self {
        self.run_if = rule;
        self
    }

    /// A verifier that looks at each output before it counts. Verifiers run
    /// in the order they are added and the first rejection stops the rest.
    /// Once they all pass the task is `verified`. Their names are part of the
    /// cache key, so only an output that passed the same verifiers is reused.
    /// One that takes more than ten minutes is an error, and
    /// [`Task::verify_within`] gives it another limit.
    /// Limit: an error in a verifier fails the attempt like an error in the
    /// body, so the body runs again on a retry.
    pub fn verify<F, Fut>(self, name: impl Into<String>, check: F) -> Self
    where
        F: Fn(VerifyCtx) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Verdict, TaskError>> + Send + 'static,
    {
        self.verify_within(VERIFY_TIMEOUT, name, check)
    }

    /// Like [`Task::verify`], for a verifier that may take up to `timeout`. The time
    /// that it waits for a pool does not count.
    pub fn verify_within<F, Fut>(
        mut self,
        timeout: Duration,
        name: impl Into<String>,
        check: F,
    ) -> Self
    where
        F: Fn(VerifyCtx) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Verdict, TaskError>> + Send + 'static,
    {
        self.verifiers.push(Verifier {
            name: name.into(),
            timeout,
            check: Arc::new(move |ctx| Box::pin(check(ctx))),
        });
        self
    }

    /// Makes a person approve each output once its verifiers pass. The task
    /// waits as `waiting` until someone runs `vetflow approve` or `vetflow
    /// reject`, and `by` names who is expected to, such as a team. A
    /// rejection by the person goes through the reject policy like any other.
    pub fn approve(mut self, by: impl Into<String>) -> Self {
        self.approval = Some(by.into());
        self
    }

    /// Labels the output, such as `pii`. Every task that reads it, and those
    /// that read theirs, handle data with that label from then on, and a
    /// [`Policy`] of the flow can say where it must not go. The history shows
    /// the labels, readable without the master key.
    pub fn labels<I, S>(mut self, labels: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.labels.extend(labels.into_iter().map(Into::into));
        self
    }

    /// Declares that the output no longer has these labels of what the task
    /// reads, because it takes that data out. The flow is refused unless the
    /// task has a verifier or an approval, which is what vouches for it.
    pub fn removes<I, S>(mut self, labels: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.removes.extend(labels.into_iter().map(Into::into));
        self
    }

    /// Declares where the body sends the data it handles, such as `openai`,
    /// or nowhere with an empty list. A task that reads data with a label that
    /// has a [`Policy`] is refused without it.
    /// Limit: it is what the task says, so a body that sends data somewhere
    /// else is not stopped.
    pub fn sends_to<I, S>(mut self, destinations: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let destinations = destinations.into_iter().map(Into::into);
        self.sends_to.get_or_insert_default().extend(destinations);
        self
    }

    /// Declares where the verifiers of the task send its output and what it
    /// read, such as the model provider of a judge.
    pub fn verifiers_send_to<I, S>(mut self, destinations: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let destinations = destinations.into_iter().map(Into::into);
        self.verifiers_send_to.extend(destinations);
        self
    }

    /// Whether its outputs are checked, by verifiers or by a person, before
    /// they count.
    pub(crate) fn checked(&self) -> bool {
        if let Some(inner) = &self.inner {
            return inner.result_task().is_some_and(Task::checked);
        }
        !self.verifiers.is_empty() || self.approval.is_some()
    }

    /// What a rejection does, failing the task by default.
    pub fn on_reject(mut self, policy: OnReject) -> Self {
        self.on_reject = policy;
        self
    }

    /// Runs the task once per element of an earlier task's list. Each element
    /// is an instance with its own state, attempts, verifiers and cache
    /// entry, and the output of the task is the list of their outputs.
    pub fn map(mut self, map: Map) -> Self {
        self.after.push(map.over.clone());
        self.map = Some(map);
        self
    }

    /// Runs the task once per call to [`TaskCtx::spawn`] that names it. Each
    /// call makes an instance with its own state, attempts, verifiers and
    /// cache entry, and the output of the task is the list of their outputs.
    pub fn spawned(mut self, spawned: Spawned) -> Self {
        self.spawned = Some(spawned);
        self
    }

    /// Every task this one runs after, once each.
    fn dependencies(&self) -> Vec<&str> {
        let creators = self.spawned.iter().flat_map(|spawned| &spawned.by);
        let any = self.after_any.iter().flatten();
        let mut names: Vec<&str> = Vec::new();
        for name in self.after.iter().chain(any).chain(creators) {
            if !names.contains(&name.as_str()) {
                names.push(name);
            }
        }
        names
    }

    /// The input name its instances read their element under, when it is a
    /// task that has instances.
    pub(crate) fn item(&self) -> Option<&str> {
        let mapped = self.map.as_ref().map(|map| map.item.as_str());
        mapped.or(self.spawned.as_ref().map(|spawned| spawned.item.as_str()))
    }

    /// How many of its instances may end without succeeding.
    pub(crate) fn tolerated(&self) -> usize {
        let mapped = self.map.as_ref().map(|map| map.tolerate);
        let spawned = self.spawned.as_ref().map(|spawned| spawned.tolerate);
        mapped.or(spawned).unwrap_or(0) as usize
    }

    /// What the flow it stands for gets as params.
    pub(crate) fn params_for_inner(
        &self,
        inputs: &BTreeMap<String, Value>,
        params: &Value,
    ) -> Result<Value, TaskError> {
        let Some(make) = &self.inner_params else {
            return Ok(params.clone());
        };
        std::panic::catch_unwind(AssertUnwindSafe(|| make(inputs, params)))
            .unwrap_or_else(|panic| {
                let message = panic_message(panic);
                Err(TaskError::msg(format!("panicked: {message}")))
            })
            .map_err(|err| TaskError::msg(format!("the params of the flow: {err}")))
    }

    /// The schema of what the tasks after it read, if it is known.
    fn output_schema(&self) -> Option<Value> {
        let returns = match (&self.returns, &self.inner) {
            (None, Some(inner)) => inner.result_task()?.output_schema(),
            (returns, _) => returns.clone(),
        };
        // The task after a mapped or spawned one gets a list of outputs.
        if self.item().is_some() {
            Some(shape::list_of(returns.as_ref()))
        } else {
            returns
        }
    }

    /// Why a flow cannot run as this task, if it is one.
    fn unfit_for_flow(&self) -> Option<String> {
        let name = &self.name;
        let Some(inner) = &self.inner else {
            let has_params = self.inner_params.is_some();
            return has_params
                .then(|| format!("task `{name}` makes params for a flow and is not one"));
        };
        if inner.result_task().is_none() {
            return Some(format!(
                "task `{name}` gives the output of `{}`, which is not a task of its flow",
                inner.result
            ));
        }
        let options = [
            (self.retries > 0, "retries"),
            (self.timeout.is_some(), "a timeout"),
            (
                self.budget.is_some(),
                "a budget, which goes on the flow itself",
            ),
            (self.pool.is_some(), "a pool"),
            (self.on.is_some(), "a machine to run on"),
            (self.cache, "a cache entry"),
            (!self.secrets.is_empty(), "secrets"),
            (!self.verifiers.is_empty(), "verifiers"),
            (self.approval.is_some(), "an approval"),
            (self.run_if != RunIf::AllSucceeded, "a run_if rule"),
            (self.item().is_some(), "instances"),
            (!self.labels.is_empty(), "labels"),
            (!self.removes.is_empty(), "labels to remove"),
            (self.sends_to.is_some(), "destinations"),
            (!self.verifiers_send_to.is_empty(), "destinations"),
        ];
        let (_, what) = options.into_iter().find(|(is_set, _)| *is_set)?;
        Some(format!("task `{name}` is a flow, so it cannot have {what}"))
    }

    /// Why it cannot wait for an event, if it does.
    fn unfit_for_wait(&self) -> Option<String> {
        let name = &self.name;
        let wait = self.wait.as_ref()?;
        if wait.event.is_empty() {
            return Some(format!("task `{name}` waits for an event without a name"));
        }
        let options = [
            (self.retries > 0, "retries"),
            (self.timeout.is_some(), "a timeout, use `WaitFor::within`"),
            (self.pool.is_some(), "a pool"),
            (self.on.is_some(), "a machine to run on"),
            (self.cache, "a cache entry"),
            (!self.secrets.is_empty(), "secrets"),
            (self.item().is_some(), "instances"),
        ];
        let (_, what) = options.into_iter().find(|(is_set, _)| *is_set)?;
        Some(format!(
            "task `{name}` waits for an event, so it cannot have {what}"
        ))
    }

    /// Why it cannot ask from time to time, if it does.
    fn unfit_to_ask(&self) -> Option<String> {
        let name = &self.name;
        let asks = self.asks.as_ref()?;
        if asks.every.is_zero() {
            return Some(format!(
                "task `{name}` has to wait some time before it asks again"
            ));
        }
        let options = [
            (self.timeout.is_some(), "a timeout, use `WaitUntil::within`"),
            (self.on.is_some(), "a machine to run on"),
            (self.budget.is_some(), "a budget"),
            (self.cache, "a cache entry"),
        ];
        let (_, what) = options.into_iter().find(|(is_set, _)| *is_set)?;
        Some(format!(
            "task `{name}` waits until something is ready, so it cannot have {what}"
        ))
    }

    /// Why what it declares about labels makes no sense, if it does not.
    fn unfit_labels(&self) -> Option<String> {
        let name = &self.name;
        if self
            .labels
            .iter()
            .chain(&self.removes)
            .any(String::is_empty)
        {
            return Some(format!("task `{name}` has an empty label"));
        }
        let destinations = self.sends_to.iter().flatten();
        if destinations
            .chain(&self.verifiers_send_to)
            .any(String::is_empty)
        {
            return Some(format!("task `{name}` sends to an empty destination"));
        }
        if let Some(label) = self
            .labels
            .iter()
            .find(|label| self.removes.contains(label))
        {
            return Some(format!(
                "task `{name}` both adds and removes the label `{label}`"
            ));
        }
        let label = self.removes.first().filter(|_| !self.checked())?;
        Some(format!(
            "task `{name}` removes the label `{label}`, so it needs a verifier or an approval"
        ))
    }

    /// Whether it makes the params of the flow it stands for.
    pub(crate) fn makes_params(&self) -> bool {
        self.inner_params.is_some()
    }

    /// Whether it is a flow whose output is that of its task `task`.
    pub(crate) fn gives_output_of(&self, task: &Task) -> bool {
        let inner = self.inner.as_ref();
        inner.is_some_and(|inner| inner.result == task.name)
    }

    /// Whether its running instances or attempts may spawn `other`.
    pub(crate) fn may_spawn(&self, other: &Task) -> bool {
        // A replay does not ask again, so it would not have what the body spawned.
        self.asks.is_none()
            && other
                .spawned
                .as_ref()
                .is_some_and(|spawned| other.name == self.name || spawned.by.contains(&self.name))
    }

    /// Part of the cache key.
    /// Limit: Rust task code is not hashed, so bump the version when the body changes.
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }
}

/// A named set of tasks and their dependencies, belonging to a project.
#[derive(Clone)]
pub struct Flow {
    pub(crate) project: String,
    pub(crate) name: String,
    pub(crate) max_parallel: usize,
    pub(crate) max_instances: usize,
    pub(crate) budget: Option<Budget>,
    pub(crate) policies: Vec<Policy>,
    pub(crate) tasks: Vec<Task>,
    on_success: Option<Hook>,
    on_failure: Option<Hook>,
    on_waiting: Option<Hook>,
    pub(crate) succeeds_every: Option<Duration>,
    pub(crate) takes_at_most: Option<Duration>,
    pub(crate) on_late: Option<Hook<Late>>,
}

impl Flow {
    /// A flow in the project named after the running program.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            project: program_name(),
            name: name.into(),
            max_parallel: 4,
            max_instances: 10_000,
            budget: None,
            policies: Vec::new(),
            tasks: Vec::new(),
            on_success: None,
            on_failure: None,
            on_waiting: None,
            succeeds_every: None,
            takes_at_most: None,
            on_late: None,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The project of the flow. Projects never share cached outputs.
    pub fn in_project(mut self, project: impl Into<String>) -> Self {
        self.project = project.into();
        self
    }

    pub fn project(&self) -> &str {
        &self.project
    }

    /// Maximum number of tasks running at the same time.
    pub fn max_parallel(mut self, n: usize) -> Self {
        self.max_parallel = n;
        self
    }

    /// Maximum number of instances the mapped and spawned tasks of one run can
    /// have together, 10,000 by default. A list that would pass it fails its
    /// task, and so does a task that spawns too many.
    pub fn max_instances(mut self, n: usize) -> Self {
        self.max_instances = n;
        self
    }

    /// Limits what a run of this flow may use, all its tasks together. See
    /// [`Task::budget`]. Tasks that make no calls still run once it is used
    /// up, except that no attempt outlives its time. It also holds when the
    /// flow is a task of another one.
    pub fn budget(mut self, budget: Budget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Refuses the flow when a task sends data with a label where `policy`
    /// denies it, or reads such data without saying where it sends it. It also
    /// holds for the tasks of the flows inside this one.
    pub fn policy(mut self, policy: Policy) -> Self {
        self.policies.push(policy);
        self
    }

    pub fn task(mut self, task: Task) -> Self {
        self.tasks.push(task);
        self
    }

    /// Calls `hook` when a run ends as succeeded, also when a daemon runs it.
    /// It works like [`Flow::on_failure`].
    pub fn on_success<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(RunReport) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        self.on_success = Some(Arc::new(move |report| Box::pin(hook(report))));
        self
    }

    /// Calls `hook` when a run ends as failed, also when a daemon runs it, so
    /// that someone hears about it. A run that a person cancelled did not fail.
    ///
    /// The run has ended by then, so a hook that fails, or takes more than a
    /// minute, is logged and changes nothing. Replays call no hook, and neither
    /// does a flow that is a task of another one.
    /// Limit: a process that dies between the end of the run and the hook never
    /// calls it.
    pub fn on_failure<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(RunReport) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        self.on_failure = Some(Arc::new(move |report| Box::pin(hook(report))));
        self
    }

    /// Calls `hook` when all that a run has left waits for a person, so that they
    /// hear about it. [`RunReport::asked`] says which tasks wait and for whom.
    /// It works like [`Flow::on_failure`], and is called again each time the run
    /// goes on and stops once more.
    pub fn on_waiting<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(RunReport) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        self.on_waiting = Some(Arc::new(move |report| Box::pin(hook(report))));
        self
    }

    /// Says that the flow has to succeed at least once in this time, so a day and some
    /// room for one that runs every day. When it does not, a daemon that has the flow
    /// calls [`Flow::on_late`]. The time counts from the last run that succeeded, or from
    /// when a daemon first had the flow.
    pub fn succeeds_every(mut self, limit: Duration) -> Self {
        self.succeeds_every = Some(limit);
        self
    }

    /// Says that a run of the flow takes at most this long, without the time that it
    /// waits for a person or an event or is paused. When one takes longer, a daemon that
    /// has the flow calls [`Flow::on_late`]. Nothing stops the run.
    pub fn takes_at_most(mut self, limit: Duration) -> Self {
        self.takes_at_most = Some(limit);
        self
    }

    /// Calls `hook` when the flow or a run of it is late, and again when that is over,
    /// as [`Late::is_over`] says. Each problem is told once, also with several daemons or
    /// after one restarts. It works like [`Flow::on_failure`].
    /// Limit: somebody has to be running to notice, so nothing is told while no daemon
    /// has the flow. It is told once one does.
    pub fn on_late<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(Late) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        self.on_late = Some(Arc::new(move |late| Box::pin(hook(late))));
        self
    }

    /// How often a daemon has to look whether something is late, `None` for never.
    pub(crate) fn looks_for_late(&self) -> Option<Duration> {
        let limits = [self.succeeds_every, self.takes_at_most];
        let shortest = limits.into_iter().flatten().min()?;
        Some((shortest / 20).min(Duration::from_secs(60)))
    }

    /// What to call for a run that is now in `state`.
    pub(crate) fn hook_for(&self, state: RunState) -> Option<&Hook> {
        match state {
            RunState::Succeeded => self.on_success.as_ref(),
            RunState::Failed => self.on_failure.as_ref(),
            RunState::Waiting => self.on_waiting.as_ref(),
            _ => None,
        }
    }

    /// The flow as a Mermaid graph, one node per task and one arrow per dependency.
    /// Names Mermaid rejects as ids, such as `end`, become `t<position>` with the
    /// name as label.
    pub fn to_mermaid(&self) -> String {
        let ids: HashMap<&str, String> = self
            .tasks
            .iter()
            .enumerate()
            .map(|(i, task)| {
                let id = if is_mermaid_id(&task.name) {
                    task.name.clone()
                } else {
                    format!("t{i}")
                };
                (task.name.as_str(), id)
            })
            .collect();
        let mut graph = String::from("graph TD\n");
        for task in &self.tasks {
            let id = &ids[task.name.as_str()];
            if *id == task.name {
                graph.push_str(&format!("    {id}\n"));
            } else {
                let label = task.name.replace('"', "#quot;");
                graph.push_str(&format!("    {id}[\"{label}\"]\n"));
            }
        }
        for task in &self.tasks {
            for dep in task.dependencies() {
                // An unknown dependency has no node. Running the flow reports it.
                if let Some(from) = ids.get(dep) {
                    graph.push_str(&format!("    {from} --> {}\n", ids[task.name.as_str()]));
                }
            }
        }
        graph
    }

    /// Checks that the flow can run, such as that its dependencies exist and
    /// have no cycles, and that no task breaks a policy.
    pub fn check(&self) -> Result<(), Error> {
        self.plan().map(|_| ())
    }

    pub(crate) fn plan(&self) -> Result<Plan<'_>, Error> {
        let mut plan = Plan::default();
        self.add_to(&mut plan, None)?;
        plan.labels = labels::spread(&plan);
        if let Some((flow, why)) = labels::broken_policy(&plan) {
            return Err(Error::InvalidFlow(format!("{flow}: {why}")));
        }
        Ok(plan)
    }

    /// Adds its tasks to `plan`, and after each flow among them the tasks of
    /// that flow. `parent` is the task that stands for this flow.
    fn add_to<'f>(&'f self, plan: &mut Plan<'f>, parent: Option<usize>) -> Result<(), Error> {
        let graph = self.graph()?;
        let first = plan.tasks.len();
        let shifted = |tasks: Vec<usize>| tasks.into_iter().map(|i| first + i).collect();
        for task in &self.tasks {
            let name = match parent {
                Some(parent) => format!("{}/{}", plan.tasks[parent].name, task.name),
                None => task.name.clone(),
            };
            plan.index.insert(name.clone(), plan.tasks.len());
            plan.tasks.push(Planned {
                name,
                task,
                flow: self,
                parent,
            });
        }
        plan.deps.extend(graph.deps.into_iter().map(shifted));
        for mut dependents in graph.dependents.into_iter().map(shifted) {
            dependents.extend(parent);
            plan.dependents.push(dependents);
        }
        let any_of = graph.any_of.into_iter();
        plan.any_of
            .extend(any_of.map(|groups| groups.into_iter().map(shifted).collect()));
        for i in graph.order {
            plan.order.push(first + i);
            if let Some(inner) = &self.tasks[i].inner {
                inner.flow.add_to(plan, Some(first + i))?;
            }
        }
        Ok(())
    }

    /// Checks the flow and orders its tasks, by their position in it.
    fn graph(&self) -> Result<Graph, Error> {
        let invalid = |msg: String| Err(Error::InvalidFlow(format!("{}: {msg}", self.name)));
        if self.project.is_empty() {
            return invalid("the project name is empty".into());
        }
        if self.max_parallel == 0 {
            return invalid("max_parallel must be at least 1".into());
        }
        let limits = [self.succeeds_every, self.takes_at_most];
        if limits.contains(&Some(Duration::ZERO)) {
            return invalid("the time that it may take has to be over 0".into());
        }
        if self.on_late.is_some() && limits == [None, None] {
            return invalid(
                "on_late is never called without succeeds_every or takes_at_most".into(),
            );
        }
        if let Some(why) = self.budget.as_ref().and_then(Budget::unfit) {
            return invalid(format!("it has {why}"));
        }
        if let Some(why) = self.policies.iter().find_map(Policy::unfit) {
            return invalid(why);
        }
        let mut index = HashMap::with_capacity(self.tasks.len());
        for (i, task) in self.tasks.iter().enumerate() {
            if index.insert(task.name.as_str(), i).is_some() {
                return invalid(format!("duplicate task `{}`", task.name));
            }
            // Verdicts are stored by verifier name, so two with one name
            // could not be told apart.
            let mut verifiers = HashSet::new();
            for verifier in &task.verifiers {
                if !verifiers.insert(verifier.name.as_str()) {
                    return invalid(format!(
                        "task `{}` has two verifiers named `{}`",
                        task.name, verifier.name
                    ));
                }
            }
        }
        for task in &self.tasks {
            let name = &task.name;
            if let Some(why) = &task.unfit_verifier {
                return invalid(format!("task `{}` has {why}", task.name));
            }
            if let Some(why) = task.budget.as_ref().and_then(Budget::unfit) {
                return invalid(format!("task `{name}` has {why}"));
            }
            if let Some(why) = task.pool.as_ref().and_then(Pool::unfit) {
                return invalid(format!("task `{name}` has {why}"));
            }
            if task.after_any.iter().any(Vec::is_empty) {
                return invalid(format!("task `{name}` runs after any of no tasks"));
            }
            // These rules wait for every dependency, which is what running
            // after the first one avoids.
            if !task.after_any.is_empty() && task.run_if != RunIf::AllSucceeded {
                return invalid(format!(
                    "task `{name}` cannot run after any of several tasks and have a run_if rule"
                ));
            }
            let unchecked = task.after_verified.iter().find(|dep| {
                index
                    .get(dep.as_str())
                    .is_some_and(|&i| !self.tasks[i].checked())
            });
            if let Some(dep) = unchecked {
                return invalid(format!(
                    "task `{name}` needs `{dep}` to be verified, which has no verifier or approval"
                ));
            }
        }
        for task in &self.tasks {
            let why = task
                .unfit_for_flow()
                .or_else(|| task.unfit_for_wait())
                .or_else(|| task.unfit_to_ask())
                .or_else(|| task.unfit_labels());
            if let Some(why) = why {
                return invalid(why);
            }
            let inside = |other: &&Task| {
                let rest = other.name.strip_prefix(&task.name);
                task.inner.is_some() && rest.is_some_and(|rest| rest.starts_with('/'))
            };
            if let Some(taken) = self.tasks.iter().find(inside) {
                return invalid(format!(
                    "task `{}` is named like a task of the flow `{}`",
                    taken.name, task.name
                ));
            }
        }
        for task in &self.tasks {
            let Some(item) = task.item() else { continue };
            let name = &task.name;
            let kind = if task.map.is_some() {
                "mapped"
            } else {
                "spawned"
            };
            let the_list = task.map.as_ref().is_some_and(|map| map.over == item);
            let any = task.after_any.iter().flatten();
            if task.after.iter().chain(any).any(|dep| dep == item) && !the_list {
                return invalid(format!(
                    "task `{name}` reads its element as `{item}`, which is also a task it depends on"
                ));
            }
            // Its instances exist because the task before it succeeded, so
            // there is nothing to run when that one fails.
            if task.run_if != RunIf::AllSucceeded {
                return invalid(format!("{kind} task `{name}` cannot have a run_if rule"));
            }
            if let Some(taken) = self.tasks.iter().find(|t| is_instance(&t.name, name)) {
                return invalid(format!(
                    "task `{}` is named like an instance of {kind} task `{name}`",
                    taken.name
                ));
            }
            let Some(spawned) = &task.spawned else {
                continue;
            };
            if task.map.is_some() {
                return invalid(format!("task `{name}` cannot be both mapped and spawned"));
            }
            // Its instances may start before the task itself could decide.
            if !(task.after_any.is_empty()
                && task.after_changed.is_empty()
                && task.conditions.is_empty())
            {
                return invalid(format!(
                    "spawned task `{name}` cannot have conditions, put them on the tasks that spawn it"
                ));
            }
            if spawned.by.is_empty() {
                return invalid(format!("no task spawns `{name}`"));
            }
            let is_flow = |by: &&String| {
                index
                    .get(by.as_str())
                    .is_some_and(|&i| self.tasks[i].inner.is_some())
            };
            if let Some(by) = spawned.by.iter().find(is_flow) {
                return invalid(format!(
                    "task `{name}` cannot be spawned by `{by}`, which is a flow"
                ));
            }
            let asks = |by: &&String| {
                let creator = index.get(by.as_str());
                creator.is_some_and(|&i| self.tasks[i].asks.is_some())
            };
            if let Some(by) = spawned.by.iter().find(asks) {
                return invalid(format!(
                    "task `{name}` cannot be spawned by `{by}`, which waits until something is ready"
                ));
            }
            if spawned.by.contains(name) {
                return invalid(format!(
                    "task `{name}` can always spawn more of itself, so it is not named among those that spawn it"
                ));
            }
        }
        let mut deps = vec![Vec::new(); self.tasks.len()];
        let mut dependents = vec![Vec::new(); self.tasks.len()];
        for (i, task) in self.tasks.iter().enumerate() {
            for dep in task.dependencies() {
                let Some(&d) = index.get(dep) else {
                    return invalid(format!("task `{}` depends on unknown `{dep}`", task.name));
                };
                if !deps[i].contains(&d) {
                    deps[i].push(d);
                    dependents[d].push(i);
                }
            }
        }
        // Kahn's algorithm: if not every task can be ordered, there is a cycle.
        let mut indegree: Vec<usize> = deps.iter().map(Vec::len).collect();
        let mut queue: VecDeque<usize> =
            (0..indegree.len()).filter(|&i| indegree[i] == 0).collect();
        let mut order = Vec::with_capacity(self.tasks.len());
        while let Some(i) = queue.pop_front() {
            order.push(i);
            for &j in &dependents[i] {
                indegree[j] -= 1;
                if indegree[j] == 0 {
                    queue.push_back(j);
                }
            }
        }
        if order.len() != self.tasks.len() {
            let stuck: Vec<_> = (0..indegree.len())
                .filter(|&i| indegree[i] > 0)
                .map(|i| self.tasks[i].name.as_str())
                .collect();
            return invalid(format!("dependency cycle among {}", stuck.join(", ")));
        }
        for task in &self.tasks {
            if let Some(why) = self.unreadable_input(task, &index) {
                return invalid(why);
            }
        }
        let any_of = self
            .tasks
            .iter()
            .map(|task| {
                let groups = task.after_any.iter();
                groups
                    .map(|group| group.iter().map(|dep| index[dep.as_str()]).collect())
                    .collect()
            })
            .collect();
        Ok(Graph {
            order,
            deps,
            dependents,
            any_of,
        })
    }
}

impl Flow {
    /// Why `task` cannot read one of its inputs, going by what both declare.
    fn unreadable_input(&self, task: &Task, index: &HashMap<&str, usize>) -> Option<String> {
        let name = &task.name;
        for (input, schema) in &task.reads {
            let is_element = task.item() == Some(input);
            let from = match &task.map {
                Some(map) if is_element => &map.over,
                // Whatever the tasks that spawn it give it.
                None if is_element => continue,
                _ => input,
            };
            if !task.dependencies().contains(&from.as_str()) {
                return Some(format!(
                    "task `{name}` reads `{input}`, which it does not run after"
                ));
            }
            let source = &self.tasks[index[from.as_str()]];
            let Some(mut returned) = source.output_schema() else {
                continue;
            };
            let may_be_missing = task.run_if != RunIf::AllSucceeded || !task.after.contains(from);
            if may_be_missing {
                returned = shape::or_null(&returned);
            }
            let read = if is_element {
                shape::list_of(Some(schema))
            } else {
                schema.clone()
            };
            if let Some(why) = shape::mismatch(&returned, &read) {
                return Some(format!(
                    "task `{name}` cannot read what `{from}` gives it, which {why}"
                ));
            }
        }
        None
    }
}

/// How the tasks of one flow depend on each other, by position in
/// `Flow::tasks`. The fields are those of [`Plan`].
struct Graph {
    order: Vec<usize>,
    deps: Vec<Vec<usize>>,
    dependents: Vec<Vec<usize>>,
    any_of: Vec<Vec<Vec<usize>>>,
}

/// A task of the flow or of one inside it.
pub(crate) struct Planned<'f> {
    /// Its name in the run, as `report/clean` for one of the flow `report`.
    pub name: String,
    pub task: &'f Task,
    /// The flow that declares it.
    pub flow: &'f Flow,
    /// The task that stands for that flow, if it is inside another.
    pub parent: Option<usize>,
}

/// Validated graph of a run, by position in `tasks`, with the instances that
/// join during the run after them.
#[derive(Default)]
pub(crate) struct Plan<'f> {
    pub tasks: Vec<Planned<'f>>,
    /// Topological order: every task after its dependencies, and the tasks of
    /// an inner flow right after the one that stands for it.
    pub order: Vec<usize>,
    pub deps: Vec<Vec<usize>>,
    /// The tasks of an inner flow have the one that stands for it here.
    pub dependents: Vec<Vec<usize>>,
    /// For each task, the groups of which one has to succeed. Their members
    /// are in `deps` too.
    pub any_of: Vec<Vec<Vec<usize>>>,
    pub index: HashMap<String, usize>,
    /// The labels around each of `tasks`.
    pub labels: Vec<Labels>,
}

impl Plan<'_> {
    /// Adds instances of the task `group` to the graph, between the tasks in
    /// `before` and the task itself. Returns their positions.
    pub fn add_instances(
        &mut self,
        group: usize,
        before: &[usize],
        names: &[String],
    ) -> Vec<usize> {
        let first = self.deps.len();
        let instances: Vec<usize> = (first..first + names.len()).collect();
        for (&i, name) in instances.iter().zip(names) {
            self.deps.push(before.to_vec());
            self.dependents.push(vec![group]);
            self.any_of.push(self.any_of[group].clone());
            self.index.insert(name.clone(), i);
        }
        for &dep in before {
            self.dependents[dep].extend(&instances);
        }
        self.deps[group].extend(&instances);
        let at = self
            .order
            .iter()
            .position(|&i| i == group)
            .unwrap_or(self.order.len());
        self.order.splice(at..at, instances.iter().copied());
        instances
    }

    /// Every task reachable from `start` through dependents, excluding `start`
    /// unless another one of them leads to it.
    pub fn downstream(&self, start: &[usize]) -> Vec<usize> {
        let mut seen = vec![false; self.deps.len()];
        let mut stack: Vec<usize> = start
            .iter()
            .flat_map(|&i| &self.dependents[i])
            .copied()
            .collect();
        let mut out = Vec::new();
        while let Some(i) = stack.pop() {
            if !std::mem::replace(&mut seen[i], true) {
                out.push(i);
                stack.extend(&self.dependents[i]);
            }
        }
        out
    }
}

/// Program name without extension, `etl` for `target/release/etl` or `etl.exe`.
fn program_name() -> String {
    std::env::current_exe()
        .ok()
        .and_then(|path| path.file_stem()?.to_str().map(String::from))
        .unwrap_or_else(|| "default".into())
}

/// Whether Mermaid takes `name` as a node id. Names like `t0` are refused so
/// they never collide with generated ids.
fn is_mermaid_id(name: &str) -> bool {
    const KEYWORDS: [&str; 10] = [
        "end",
        "graph",
        "flowchart",
        "subgraph",
        "style",
        "class",
        "classDef",
        "click",
        "linkStyle",
        "direction",
    ];
    let mut chars = name.chars();
    let starts_with_letter = chars.next().is_some_and(|c| c.is_ascii_alphabetic());
    let generated =
        name.len() > 1 && name.starts_with('t') && name[1..].chars().all(|c| c.is_ascii_digit());
    starts_with_letter
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !generated
        && !KEYWORDS.contains(&name)
}

/// The text a panic was raised with, for `panic!("...")` and `panic!("{x}")`.
pub(crate) fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        text.to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "no message".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn noop(name: &str) -> Task {
        Task::new(name, |_| async { Ok(Value::Null) })
    }

    #[test]
    fn mermaid_of_a_chain_a_diamond_and_a_lone_task() {
        let chain = Flow::new("f")
            .task(noop("extract"))
            .task(noop("transform").after(["extract"]))
            .task(noop("load").after(["transform"]));
        assert_eq!(
            chain.to_mermaid(),
            "graph TD\n    extract\n    transform\n    load\n    \
             extract --> transform\n    transform --> load\n"
        );

        let diamond = Flow::new("f")
            .task(noop("a"))
            .task(noop("b").after(["a"]))
            .task(noop("c").after(["a"]))
            .task(noop("d").after(["b", "c"]))
            .task(noop("alone"));
        assert_eq!(
            diamond.to_mermaid(),
            "graph TD\n    a\n    b\n    c\n    d\n    alone\n    \
             a --> b\n    a --> c\n    b --> d\n    c --> d\n"
        );
    }

    #[test]
    fn mermaid_labels_names_it_cannot_use_as_ids() {
        let flow = Flow::new("f")
            .task(noop("fetch-data"))
            .task(noop("say \"hi\"").after(["fetch-data"]))
            .task(noop("end").after(["say \"hi\""]))
            .task(noop("t0"));
        assert_eq!(
            flow.to_mermaid(),
            "graph TD\n    t0[\"fetch-data\"]\n    t1[\"say #quot;hi#quot;\"]\n    \
             t2[\"end\"]\n    t3[\"t0\"]\n    t0 --> t1\n    t1 --> t2\n"
        );
    }

    #[test]
    fn rejects_unknown_dependency() {
        let flow = Flow::new("f").task(noop("a").after(["missing"]));
        assert!(
            matches!(flow.plan(), Err(Error::InvalidFlow(m)) if m.contains("unknown `missing`"))
        );
    }

    #[test]
    fn rejects_duplicates_and_cycles() {
        let dup = Flow::new("f").task(noop("a")).task(noop("a"));
        assert!(dup.plan().is_err());
        let pass = |_| async { Ok(Verdict::Pass) };
        let twice = Flow::new("f").task(noop("a").verify("short", pass).verify("short", pass));
        let Err(Error::InvalidFlow(msg)) = twice.plan() else {
            panic!("two verifiers with one name accepted")
        };
        assert!(msg.contains("two verifiers named `short`"), "{msg}");
        let cycle = Flow::new("f")
            .task(noop("a").after(["c"]))
            .task(noop("b").after(["a"]))
            .task(noop("c").after(["b"]))
            .task(noop("free"));
        let Err(Error::InvalidFlow(msg)) = cycle.plan() else {
            panic!("cycle accepted")
        };
        assert!(msg.contains("a, b, c") && !msg.contains("free"), "{msg}");
    }

    #[test]
    fn downstream_is_transitive() {
        let flow = Flow::new("f")
            .task(noop("a"))
            .task(noop("b").after(["a"]))
            .task(noop("c").after(["b"]))
            .task(noop("d"));
        let plan = flow.plan().unwrap();
        let mut down = plan.downstream(&[0]);
        down.sort();
        assert_eq!(down, vec![1, 2]);
    }
}
