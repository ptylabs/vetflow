//! Python bindings. Values cross as JSON text, except secrets, which reach a
//! task body as `Secret` objects and never become JSON.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::IsTerminal;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyLookupError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCFunction, PyDict, PyString, PyTuple};
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use vetflow_core::remote::Known;
use vetflow_core::{
    After, Allow, Backfill, Budget, CancellationToken, Daemon, EarlierRuns, Engine, Error, Event,
    Flow, Journal, Late, Logger, Map, OnReject, OpenStep, Outcome, Overlap, Policy, Pool, Preview,
    PreviewedCall, Process, Replay, RunIf, RunReport, RunState, Schedule, SecretRef, Shell,
    Spawned, Spawner, Step, Task, TaskCtx, TaskError, Trial, Turn, Turns, Usage, Usual, Verdict,
    VerifyCtx, WaitFor, WaitUntil, Wasm, Worker, Workers,
};

create_exception!(
    vetflow,
    BudgetExceeded,
    PyException,
    "A budget of the task or of the run is used up, so the call was not made."
);

create_exception!(
    vetflow,
    Fatal,
    PyException,
    "Raised by a task to fail at once, without the retries it has left, for an error that another attempt cannot fix."
);

create_exception!(
    vetflow,
    StoreError,
    PyRuntimeError,
    "The store cannot be reached, read or written, or its key is not here."
);

create_exception!(
    vetflow,
    RunBusy,
    PyRuntimeError,
    "Another process is executing the run, or one of the same flow."
);

/// A flow as declared in Python, read from the attributes of `vetflow.Flow`.
#[derive(FromPyObject)]
struct FlowSpec {
    project: String,
    name: String,
    max_parallel: usize,
    max_instances: usize,
    budget: Option<BudgetSpec>,
    policies: Vec<PolicySpec>,
    #[pyo3(attribute("_specs"))]
    tasks: Vec<TaskSpec>,
    #[pyo3(attribute("_schedules"))]
    schedules: Vec<ScheduleSpec>,
    /// Each takes how a run ended, like `Report`, and returns a future.
    #[pyo3(attribute("_on_success"))]
    on_success: Option<Py<PyAny>>,
    #[pyo3(attribute("_on_failure"))]
    on_failure: Option<Py<PyAny>>,
    #[pyo3(attribute("_on_waiting"))]
    on_waiting: Option<Py<PyAny>>,
    succeeds_every: Option<f64>,
    takes_at_most: Option<f64>,
    #[pyo3(attribute("_on_late"))]
    on_late: Option<Py<PyAny>>,
}

/// A task as declared in Python. `call` takes inputs and parameters as JSON
/// text plus a dict of `Secret` objects, and returns the output as JSON text.
/// `holds` takes the index of a condition and the inputs as JSON text, and
/// returns whether it is true.
/// `verify` takes the index of a verifier and the output as JSON text, and
/// returns the feedback of a rejection or `None`.
#[derive(FromPyObject)]
struct TaskSpec {
    name: String,
    after: Vec<String>,
    after_any: Vec<Vec<String>>,
    after_changed: Vec<String>,
    after_verified: Vec<String>,
    conditions: Vec<String>,
    returns: Option<String>,
    reads: Vec<(String, String)>,
    holds: Py<PyAny>,
    retries: u32,
    retry_delay: Option<f64>,
    timeout: Option<f64>,
    pool: Option<PoolSpec>,
    on: Option<String>,
    budget: Option<BudgetSpec>,
    cache: bool,
    version: String,
    secrets: Vec<(String, SecretSpec)>,
    run_if: String,
    /// The name of each and the seconds that it may take.
    verifiers: Vec<(String, f64)>,
    on_reject: (String, u32),
    approval: Option<String>,
    labels: Vec<String>,
    removes: Vec<String>,
    sends_to: Option<Vec<String>>,
    verifiers_send_to: Vec<String>,
    map: Option<MapSpec>,
    spawned: Option<SpawnedSpec>,
    inner: Option<InnerSpec>,
    wait: Option<WaitSpec>,
    asks: Option<AskSpec>,
    shell: Option<ShellSpec>,
    runner: Option<RunnerSpec>,
    read_output: Py<PyAny>,
    instance_key: Py<PyAny>,
    call: Py<PyAny>,
    verify: Py<PyAny>,
}

/// What `vf.process` or `vf.wasm` gives. `command` starts with the program or with
/// the file of the component.
#[derive(FromPyObject)]
struct RunnerSpec {
    kind: String,
    command: Vec<String>,
    env: BTreeMap<String, String>,
    folder: Option<PathBuf>,
    allow: Option<AllowSpec>,
    max_memory: Option<usize>,
}

/// What `vf.allow` gives.
#[derive(FromPyObject)]
struct AllowSpec {
    read: Vec<PathBuf>,
    write: Vec<PathBuf>,
    hosts: Vec<String>,
    network: bool,
}

/// The event that a task made with `vf.wait_for` waits for.
#[derive(FromPyObject)]
struct WaitSpec {
    event: String,
    key: Option<String>,
    timeout: Option<f64>,
}

/// How often a task made with `vf.wait_until` asks and for how long, in seconds.
#[derive(FromPyObject)]
struct AskSpec {
    every: f64,
    timeout: Option<f64>,
}

/// The command of a task made with `vf.shell`.
#[derive(FromPyObject)]
struct ShellSpec {
    command: String,
    reads: Vec<String>,
    env: BTreeMap<String, String>,
    folder: Option<PathBuf>,
}

/// What `vf.pool` gives.
#[derive(FromPyObject)]
struct PoolSpec {
    name: String,
    slots: Option<u32>,
    starts: Option<u32>,
    per: f64,
}

/// The limits of `vf.budget`.
#[derive(FromPyObject)]
struct BudgetSpec {
    tokens: Option<u64>,
    cost: Option<f64>,
    seconds: Option<f64>,
    steps: Option<u64>,
}

/// How a task maps over a list, added with `Task.map`. When it is `keyed`,
/// `instance_key` of the task takes an element as JSON text and returns its key.
#[derive(FromPyObject)]
struct MapSpec {
    over: String,
    item: String,
    tolerate: u32,
    keyed: bool,
}

/// Which tasks spawn this one, from the options of `vf.task`.
#[derive(FromPyObject)]
struct SpawnedSpec {
    by: Vec<String>,
    item: String,
    tolerate: u32,
}

/// A flow used as a task, made with `Flow.as_task`. Each of `sources` is a
/// parameter of the flow with the name of the task or run parameter it comes
/// from, and `constants` has the values of the others in JSON text.
#[derive(FromPyObject)]
struct InnerSpec {
    flow: FlowSpec,
    result: String,
    sources: Vec<(String, String)>,
    constants: String,
}

/// Where a secret comes from, read from `vetflow.secret.SecretRef`.
#[derive(FromPyObject)]
struct SecretSpec {
    kind: String,
    location: String,
    account: Option<String>,
    version: Option<String>,
}

/// Where data with a label may not go, from `vf.deny`.
#[derive(FromPyObject)]
struct PolicySpec {
    label: String,
    to: Option<Vec<String>>,
}

/// A schedule added with `Flow.schedule`, its parameters in JSON text. One of
/// `cron`, `at`, `every`, `after`, `event` and `files` is set.
#[derive(FromPyObject)]
struct ScheduleSpec {
    cron: Option<String>,
    at: Option<String>,
    every: Option<f64>,
    since: String,
    after: Option<AfterSpec>,
    event: Option<String>,
    files: Option<String>,
    settle: f64,
    tz: String,
    params: String,
    overlap: Option<String>,
    interval: bool,
    until: Option<String>,
    max_runs: Option<u32>,
    until_succeeded: Option<u32>,
}

/// `vf.after`.
#[derive(FromPyObject)]
struct AfterSpec {
    flow: String,
    project: Option<String>,
    outcome: String,
    count: u32,
    delay: f64,
}

/// A secret value for a task body. Its `repr` and `str` are redacted and it
/// cannot become JSON, so only `expose()` gives the value.
#[pyclass(frozen, module = "vetflow", name = "Secret")]
struct PySecret {
    value: SecretString,
}

#[pymethods]
impl PySecret {
    fn expose(&self) -> &str {
        self.value.expose_secret()
    }

    fn __repr__(&self) -> &'static str {
        "Secret([redacted])"
    }

    fn __str__(&self) -> &'static str {
        "[redacted]"
    }
}

/// The log of the attempt a task body runs in. `vf.log` writes to it.
#[pyclass(frozen, module = "vetflow")]
struct TaskLog {
    logger: Logger,
}

#[pymethods]
impl TaskLog {
    fn write(&self, line: &str) {
        self.logger.log(line);
    }
}

/// The attempt behind a `vf.Context`. Values cross as JSON text.
#[pyclass(frozen, module = "vetflow")]
struct Attempt {
    spawner: Spawner,
    calls: Calls,
    cancel: CancellationToken,
    #[pyo3(get)]
    run_id: String,
    #[pyo3(get)]
    task: String,
    #[pyo3(get)]
    number: u32,
}

/// What stores the steps of a body or of a verifier, and takes their turns in pools.
#[pyclass(frozen, module = "vetflow")]
#[derive(Clone)]
struct Calls {
    journal: Journal,
    turns: Turns,
    earlier: EarlierRuns,
    run_id: String,
    task: String,
    /// The engine's runtime, to wait on it from a thread of Python.
    runtime: tokio::runtime::Handle,
}

/// What `vf.usual` compares with.
#[pyclass(frozen, module = "vetflow", name = "Usual")]
struct PyUsual {
    usual: Usual,
}

#[pymethods]
impl PyUsual {
    #[new]
    fn new(within: f64, last: usize, at_least: usize) -> PyResult<Self> {
        let usual = Usual::within(within).last(last).at_least(at_least);
        match usual.unfit() {
            None => Ok(Self { usual }),
            Some(why) => Err(PyValueError::new_err(why)),
        }
    }

    /// Whether `number` passes next to those of earlier runs, and what to say.
    fn judge(&self, number: f64, earlier: Vec<f64>) -> (bool, Option<String>) {
        match self.usual.judge(number, earlier) {
            Verdict::Note(note) => (true, Some(note)),
            Verdict::Reject(feedback) => (false, Some(feedback)),
            _ => (true, None),
        }
    }
}

/// The turn of a call in a pool.
#[pyclass(frozen, module = "vetflow", name = "Turn")]
struct PyTurn {
    turn: Mutex<Option<Turn>>,
}

impl From<Turn> for PyTurn {
    fn from(turn: Turn) -> Self {
        Self {
            turn: Mutex::new(Some(turn)),
        }
    }
}

#[pymethods]
impl PyTurn {
    fn leave(&self, py: Python<'_>) {
        let mut turn = self.turn.lock().unwrap_or_else(PoisonError::into_inner);
        let turn = turn.take();
        // It writes to the store.
        py.detach(|| drop(turn));
    }
}

#[pymethods]
impl Attempt {
    fn spawn(&self, task: &str, input: &str) -> PyResult<()> {
        let input: Value = serde_json::from_str(input)
            .map_err(|err| PyValueError::new_err(format!("the input is not JSON: {err}")))?;
        self.spawner
            .spawn(task, input)
            .map_err(|err| PyRuntimeError::new_err(err.to_string()))
    }

    fn end_schedule(&self) {
        self.spawner.end_schedule();
    }

    fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    fn output_of(&self, py: Python<'_>, run_id: &str, task: &str) -> PyResult<String> {
        py.detach(|| self.calls.earlier.output_of(run_id, task))
            .map(|output| output.to_string())
            .map_err(|err| PyRuntimeError::new_err(err.to_string()))
    }

    fn take_turn(&self, py: Python<'_>, pool: PoolSpec) -> PyResult<PyTurn> {
        self.calls.take_turn(py, pool)
    }

    /// Gives the turn to `done`, a future of `concurrent.futures`, once it comes.
    fn take_turn_later(&self, pool: PoolSpec, done: Py<PyAny>) -> PyResult<()> {
        let pool = self::pool(pool)?;
        let turns = self.calls.turns.clone();
        self.calls.runtime.spawn(async move {
            let turn = turns.take(&pool).await;
            Python::attach(|py| {
                let told = match turn {
                    Ok(turn) => done.call_method1(py, "set_result", (PyTurn::from(turn),)),
                    Err(err) => {
                        let err = PyRuntimeError::new_err(err.to_string());
                        done.call_method1(py, "set_exception", (err,))
                    }
                };
                // Nobody waits for a future that was cancelled, and the turn ends.
                drop(told);
            });
        });
        Ok(())
    }

    #[pyo3(signature = (name, request, returns=None))]
    fn begin(
        &self,
        py: Python<'_>,
        name: &str,
        request: &str,
        returns: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        self.calls.begin(py, name, request, returns)
    }

    /// Waits for the calls that are being made, once `begin` has failed.
    fn let_calls_end(&self, py: Python<'_>) {
        let calls = &self.calls;
        py.detach(|| calls.runtime.block_on(calls.journal.let_calls_end()));
    }
}

#[pymethods]
impl Calls {
    /// Waits for a turn on the thread that asks.
    fn take_turn(&self, py: Python<'_>, pool: PoolSpec) -> PyResult<PyTurn> {
        let pool = self::pool(pool)?;
        py.detach(|| self.runtime.block_on(self.turns.take(&pool)))
            .map(PyTurn::from)
            .map_err(|err| PyRuntimeError::new_err(err.to_string()))
    }

    /// What the task returned in earlier runs, as a JSON list.
    fn earlier_outputs(
        &self,
        py: Python<'_>,
        last: usize,
        across: Vec<String>,
    ) -> PyResult<String> {
        let (run_id, task) = (&self.run_id, &self.task);
        py.detach(|| self.earlier.accepted_before(run_id, task, last, &across))
            .map(|outputs| Value::Array(outputs).to_string())
            .map_err(|err| PyValueError::new_err(err.to_string()))
    }

    /// The answer an earlier attempt stored for this call, or the step to
    /// store it with once the call is made.
    #[pyo3(signature = (name, request, returns=None))]
    fn begin(
        &self,
        py: Python<'_>,
        name: &str,
        request: &str,
        returns: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let request: Value = serde_json::from_str(request)
            .map_err(|err| PyValueError::new_err(format!("the request is not JSON: {err}")))?;
        let step = self
            .journal
            .begin_typed(name, request, returns)
            .map_err(|err| match err.is_over_budget() {
                true => BudgetExceeded::new_err(err.to_string()),
                false => PyValueError::new_err(err.to_string()),
            })?;
        match step {
            Step::Recorded(answer) => {
                Ok(PyString::new(py, &answer.to_string()).into_any().unbind())
            }
            Step::New(step) => {
                let step = PyStep {
                    step: Mutex::new(Some(step)),
                    runtime: self.runtime.clone(),
                };
                Ok(Py::new(py, step)?.into_any())
            }
        }
    }
}

/// A step whose call is being made. `succeed` and `fail` end it, and block
/// until it is stored.
#[pyclass(frozen, module = "vetflow", name = "OpenStep")]
struct PyStep {
    step: Mutex<Option<OpenStep>>,
    runtime: tokio::runtime::Handle,
}

#[pymethods]
impl PyStep {
    fn record_usage(
        &self,
        input_tokens: u32,
        output_tokens: u32,
        cost: Option<f64>,
    ) -> PyResult<()> {
        let step = self.step.lock().map_err(|_| step_is_over())?;
        let step = step.as_ref().ok_or_else(step_is_over)?;
        step.ctx()
            .record_usage(Usage::tokens(input_tokens, output_tokens).with_cost(cost));
        Ok(())
    }

    /// Stores the answer and returns it as later attempts will get it.
    fn succeed(&self, py: Python<'_>, answer: &str) -> PyResult<String> {
        let answer: Value = serde_json::from_str(answer)
            .map_err(|err| PyValueError::new_err(format!("the answer is not JSON: {err}")))?;
        let step = self.take()?;
        py.detach(|| self.runtime.block_on(step.succeed(answer)))
            .map(|stored| stored.to_string())
            .map_err(|err| PyRuntimeError::new_err(err.to_string()))
    }

    fn fail(&self, py: Python<'_>, error: &str) -> PyResult<()> {
        let step = self.take()?;
        py.detach(|| self.runtime.block_on(step.fail(error)))
            .map_err(|err| PyRuntimeError::new_err(err.to_string()))
    }
}

impl PyStep {
    fn take(&self) -> PyResult<OpenStep> {
        let mut step = self.step.lock().map_err(|_| step_is_over())?;
        step.take().ok_or_else(step_is_over)
    }
}

fn step_is_over() -> PyErr {
    PyRuntimeError::new_err("the step is over")
}

/// What a run returns to Python: run id, run state, the state of every task
/// and the outputs of the finished tasks as one JSON object in text.
type Report = (
    String,
    String,
    Vec<(String, String)>,
    String,
    BTreeMap<String, Option<String>>,
);

/// Starts a run, or continues `run_id`, and blocks until it ends. Ctrl-C stops
/// waiting and leaves the run to be resumed.
#[pyfunction]
#[pyo3(signature = (flow, params, store, run_id=None))]
fn run(
    py: Python<'_>,
    flow: FlowSpec,
    params: String,
    store: Option<PathBuf>,
    run_id: Option<String>,
) -> PyResult<Report> {
    let engine = Engine::new(store_or_default(store)?);
    let flow = build_flow(flow)?;
    let params: Value = serde_json::from_str(&params)
        .map_err(|err| PyValueError::new_err(format!("params are not JSON: {err}")))?;
    execute(py, start_or_resume(&engine, &flow, params, run_id))
}

/// Replays `run_id` as a new run and blocks until that one ends, like `run`.
#[pyfunction]
#[pyo3(signature = (flow, run_id, start, live, store))]
fn replay(
    py: Python<'_>,
    flow: FlowSpec,
    run_id: String,
    start: Option<String>,
    live: bool,
    store: Option<PathBuf>,
) -> PyResult<Report> {
    let engine = Engine::new(store_or_default(store)?);
    let flow = build_flow(flow)?;
    let mut how = Replay::new();
    if let Some(task) = start {
        how = how.from(task);
    }
    if live {
        how = how.live();
    }
    execute(py, engine.replay(&flow, &run_id, how))
}

/// The calls that a preview stopped before.
#[pyclass(frozen, module = "vetflow")]
struct ShownCalls(Vec<PreviewedCall>);

#[pymethods]
impl ShownCalls {
    fn to_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.0).map_err(not_json)
    }
}

/// How the run is, the calls that come next and those that were made, in JSON text.
type PreviewParts = (Report, ShownCalls, String);

/// Starts a run that stops before every call.
#[pyfunction]
fn preview(
    py: Python<'_>,
    flow: FlowSpec,
    params: &str,
    store: Option<PathBuf>,
) -> PyResult<PreviewParts> {
    let engine = Engine::new(store_or_default(store)?);
    let flow = build_flow(flow)?;
    let params: Value = serde_json::from_str(params)
        .map_err(|err| PyValueError::new_err(format!("params are not JSON: {err}")))?;
    preview_parts(interruptible(py, engine.preview(&flow, params))?)
}

/// Makes the calls of `shown` at `chosen` and stops before the next ones.
#[pyfunction]
fn preview_on(
    py: Python<'_>,
    flow: FlowSpec,
    run_id: &str,
    shown: &Bound<'_, ShownCalls>,
    chosen: Vec<usize>,
    store: Option<PathBuf>,
) -> PyResult<PreviewParts> {
    let engine = Engine::new(store_or_default(store)?);
    let flow = build_flow(flow)?;
    let shown = &shown.get().0;
    let calls: Vec<PreviewedCall> = (chosen.into_iter())
        .filter_map(|i| shown.get(i).cloned())
        .collect();
    preview_parts(interruptible(py, engine.preview_on(&flow, run_id, &calls))?)
}

/// Runs what is left of a preview, with every call.
#[pyfunction]
fn preview_rest(
    py: Python<'_>,
    flow: FlowSpec,
    run_id: &str,
    store: Option<PathBuf>,
) -> PyResult<Report> {
    let engine = Engine::new(store_or_default(store)?);
    let flow = build_flow(flow)?;
    execute(py, engine.preview_rest(&flow, run_id))
}

fn preview_parts(preview: Preview) -> PyResult<PreviewParts> {
    let made = serde_json::to_string(&preview.made).map_err(not_json)?;
    Ok((ended(preview.report)?, ShownCalls(preview.calls), made))
}

fn not_json(err: serde_json::Error) -> PyErr {
    PyValueError::new_err(err.to_string())
}

/// What `vf.trial` asks for. Without `runs` it takes the last ones.
#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct TrialSpec {
    task: String,
    last: usize,
    runs: Option<Vec<String>>,
    fresh: bool,
    with_the_rest: bool,
    budget: Option<BudgetSpec>,
    parallel: usize,
    only_look: bool,
}

/// Tries the code of a task against earlier runs, or only looks at which ones they are.
#[pyfunction]
fn trial(
    py: Python<'_>,
    flow: FlowSpec,
    spec: TrialSpec,
    store: Option<PathBuf>,
) -> PyResult<String> {
    let engine = Engine::new(store_or_default(store)?);
    let flow = build_flow(flow)?;
    let mut trial = Trial::of(spec.task)
        .last(spec.last)
        .runs(spec.runs.unwrap_or_default())
        .parallel(spec.parallel);
    if spec.fresh {
        trial = trial.fresh();
    }
    if spec.with_the_rest {
        trial = trial.with_the_rest();
    }
    if let Some(limits) = spec.budget {
        trial = trial.budget(budget(limits)?);
    }
    let report = match spec.only_look {
        true => py
            .detach(|| engine.look_at_trial(&flow, &trial))
            .map_err(to_py_err)?,
        false => interruptible(py, engine.trial(&flow, &trial))?,
    };
    serde_json::to_string(&report).map_err(not_json)
}

/// Sends an event with its data in JSON text.
#[pyfunction]
fn send_event(
    py: Python<'_>,
    project: &str,
    name: &str,
    key: Option<String>,
    data: &str,
    actor: &str,
    store: Option<PathBuf>,
) -> PyResult<()> {
    let store = store_or_default(store)?;
    let data: Value = serde_json::from_str(data)
        .map_err(|err| PyValueError::new_err(format!("data is not JSON: {err}")))?;
    let mut event = Event::new(name).data(data);
    if let Some(key) = key {
        event = event.key(key);
    }
    // The store may be busy for a moment.
    py.detach(|| vetflow_core::Store::open(store)?.send_event(project, &event, actor))
        .map_err(to_py_err)?;
    Ok(())
}

/// What `vf.backfill` asks for, with the params of every run in JSON text.
#[derive(FromPyObject)]
struct BackfillSpec {
    start: String,
    end: String,
    every: String,
    tz: String,
    params: String,
    parallel: usize,
    force: bool,
}

/// Runs each interval that has no succeeded run yet. Gives the start and the end
/// of every interval, with the id and the state of its run.
#[pyfunction]
fn backfill(
    py: Python<'_>,
    flow: FlowSpec,
    spec: BackfillSpec,
    store: Option<PathBuf>,
) -> PyResult<Vec<(String, String, String, String)>> {
    let engine = Engine::new(store_or_default(store)?);
    let flow = build_flow(flow)?;
    let params = serde_json::from_str(&spec.params)
        .map_err(|err| PyValueError::new_err(format!("params are not JSON: {err}")))?;
    let mut backfill = Backfill::new(&spec.start, &spec.end, &spec.every)
        .and_then(|backfill| backfill.time_zone(&spec.tz))
        .map_err(to_py_err)?
        .params(params)
        .parallel(spec.parallel);
    if spec.force {
        backfill = backfill.force();
    }
    let intervals = interruptible(py, engine.backfill(&flow, &backfill))?;
    Ok(intervals
        .into_iter()
        .filter_map(|covered| {
            let (run, state) = covered.run?;
            let interval = covered.interval;
            Some((interval.start, interval.end, run, state.to_string()))
        })
        .collect())
}

fn execute(
    py: Python<'_>,
    run: impl Future<Output = Result<RunReport, Error>> + Send,
) -> PyResult<Report> {
    ended(interruptible(py, run)?)
}

/// Waits for `work`, or for the exception of a signal, which leaves its runs to
/// be resumed.
fn interruptible<T: Send>(
    py: Python<'_>,
    work: impl Future<Output = Result<T, Error>> + Send,
) -> PyResult<T> {
    let outcome = block_on(py, async {
        tokio::select! {
            result = work => Ok(result),
            interrupt = interrupted() => Err(interrupt),
        }
    })?;
    outcome.map_err(to_py_err)
}

/// How a run ended, for Python.
fn ended(report: RunReport) -> PyResult<Report> {
    let outputs = serde_json::to_string(&report.outputs)
        .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
    let tasks = report
        .tasks
        .iter()
        .map(|(name, state)| (name.clone(), state.to_string()))
        .collect();
    let state = report.state.to_string();
    Ok((report.run_id, state, tasks, outputs, report.asked))
}

/// Runs the flows until a Python signal handler raises, usually
/// `KeyboardInterrupt`, then stops the daemon and raises that exception.
#[pyfunction]
#[pyo3(signature = (flows, store, max_runs, metrics, workers))]
fn serve(
    py: Python<'_>,
    flows: Vec<FlowSpec>,
    store: Option<PathBuf>,
    max_runs: Option<usize>,
    metrics: Option<String>,
    workers: Option<String>,
) -> PyResult<()> {
    log_to_stderr();
    let mut daemon = Daemon::new(Engine::new(store_or_default(store)?));
    if let Some(max_runs) = max_runs {
        daemon = daemon.max_runs(max_runs);
    }
    if let Some(address) = metrics {
        daemon = daemon.metrics(socket_address("metrics", &address)?);
    }
    if let Some(address) = workers {
        daemon = daemon.workers(Workers::at(socket_address("workers", &address)?));
    }
    for spec in flows {
        let schedules = spec
            .schedules
            .iter()
            .map(schedule)
            .collect::<PyResult<Vec<_>>>()?;
        daemon = daemon.flow(build_flow(spec)?, schedules);
    }
    let shutdown = CancellationToken::new();
    until_interrupted(py, &shutdown, daemon.run(shutdown.clone()))
}

/// Runs tasks for the daemon of another machine, until a signal like [`serve`].
#[pyfunction]
#[pyo3(signature = (flows, host, port, takes, slots))]
fn work(
    py: Python<'_>,
    flows: Vec<FlowSpec>,
    host: &str,
    port: Option<u16>,
    takes: Vec<String>,
    slots: usize,
) -> PyResult<()> {
    log_to_stderr();
    let known = Known::read().map_err(to_py_err)?;
    let mut host = known.host(host).map_err(to_py_err)?;
    if let Some(port) = port {
        host = host.at_port(port);
    }
    let mut worker = Worker::new(host.address, host.key)
        .takes(takes)
        .slots(slots);
    for spec in flows {
        worker = worker.flow(build_flow(spec)?);
    }
    let shutdown = CancellationToken::new();
    until_interrupted(py, &shutdown, worker.run(shutdown.clone()))
}

fn socket_address(option: &str, address: &str) -> PyResult<SocketAddr> {
    address.parse().map_err(|_| {
        PyValueError::new_err(format!(
            "{option} must be a port or an address such as '127.0.0.1:9464', not {address:?}"
        ))
    })
}

/// Runs `work` until a Python signal handler raises, and then lets it end before
/// raising that exception.
fn until_interrupted(
    py: Python<'_>,
    shutdown: &CancellationToken,
    work: impl Future<Output = Result<(), Error>> + Send,
) -> PyResult<()> {
    block_on(py, async {
        tokio::pin!(work);
        tokio::select! {
            result = &mut work => result.map_err(to_py_err),
            interrupt = interrupted() => {
                shutdown.cancel();
                work.await.map_err(to_py_err)?;
                Err(interrupt)
            }
        }
    })
}

/// The flow as a Mermaid graph, built by the same Rust code as
/// `Flow::to_mermaid`, so both languages give the same text.
#[pyfunction]
fn to_mermaid(flow: FlowSpec) -> PyResult<String> {
    Ok(build_flow(flow)?.to_mermaid())
}

/// Prints daemon events to stderr, since nothing else in the process listens.
/// Does nothing when a subscriber is already set.
fn log_to_stderr() {
    let _ = tracing_subscriber::fmt()
        .with_target(false)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .try_init();
}

/// Runs `work` on a new tokio runtime. Task bodies need the Python
/// interpreter from other threads, so this thread lets go of it meanwhile.
fn block_on<T: Send>(
    py: Python<'_>,
    work: impl Future<Output = PyResult<T>> + Send,
) -> PyResult<T> {
    py.detach(|| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|err| PyRuntimeError::new_err(format!("cannot start the runtime: {err}")))?;
        let outcome = runtime.block_on(work);
        // A body may still run Python after Ctrl-C, so it is left to end on its own.
        runtime.shutdown_background();
        outcome
    })
}

async fn start_or_resume(
    engine: &Engine,
    flow: &Flow,
    params: Value,
    run_id: Option<String>,
) -> Result<RunReport, Error> {
    match run_id {
        Some(run_id) => engine.resume(flow, &run_id).await,
        None => engine.run(flow, params).await,
    }
}

/// The Python exception a signal handler raises. Handlers only run inside the
/// interpreter, so this enters it every 100 ms.
async fn interrupted() -> PyErr {
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Err(err) = Python::attach(|py| py.check_signals()) {
            return err;
        }
    }
}

fn store_or_default(store: Option<PathBuf>) -> PyResult<PathBuf> {
    match store {
        Some(store) => Ok(store),
        None => vetflow_core::default_store().map_err(to_py_err),
    }
}

fn build_flow(spec: FlowSpec) -> PyResult<Flow> {
    let mut flow = Flow::new(spec.name)
        .in_project(spec.project)
        .max_parallel(spec.max_parallel)
        .max_instances(spec.max_instances);
    if let Some(limits) = spec.budget {
        flow = flow.budget(budget(limits)?);
    }
    for policy in spec.policies {
        let denied = Policy::deny(policy.label);
        flow = flow.policy(match policy.to {
            Some(to) => denied.to(to),
            None => denied,
        });
    }
    for task_spec in spec.tasks {
        flow = flow.task(task(task_spec)?);
    }
    if let Some(hook) = spec.on_success {
        flow = flow.on_success(call_hook(hook));
    }
    if let Some(hook) = spec.on_failure {
        flow = flow.on_failure(call_hook(hook));
    }
    if let Some(hook) = spec.on_waiting {
        flow = flow.on_waiting(call_hook(hook));
    }
    let limit = |option: &str, seconds: f64| {
        Duration::try_from_secs_f64(seconds)
            .map_err(|err| PyValueError::new_err(format!("invalid {option}: {err}")))
    };
    if let Some(every) = spec.succeeds_every {
        flow = flow.succeeds_every(limit("succeeds_every", every)?);
    }
    if let Some(at_most) = spec.takes_at_most {
        flow = flow.takes_at_most(limit("takes_at_most", at_most)?);
    }
    if let Some(hook) = spec.on_late {
        flow = flow.on_late(tell_late(hook));
    }
    Ok(flow)
}

/// A hook of a flow that calls the Python one, on a thread of its own.
fn call_hook(
    hook: Py<PyAny>,
) -> impl Fn(RunReport) -> Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send>> {
    let hook = Arc::new(hook);
    move |report| {
        let hook = Arc::clone(&hook);
        Box::pin(wait_for(
            move |py| hook.call1(py, ended(report)?),
            |_| Ok(()),
        ))
    }
}

/// Like `call_hook`, for what is late.
fn tell_late(
    hook: Py<PyAny>,
) -> impl Fn(Late) -> Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send>> {
    let hook = Arc::new(hook);
    move |late| {
        let hook = Arc::clone(&hook);
        let message = late.to_string();
        let news = (
            late.project,
            late.flow,
            late.run_id,
            late.since,
            late.limit.as_secs_f64(),
            late.is_over,
            late.ended.map(RunState::as_str),
            message,
        );
        Box::pin(wait_for(move |py| hook.call1(py, news), |_| Ok(())))
    }
}

fn pool(spec: PoolSpec) -> PyResult<Pool> {
    let every = Duration::try_from_secs_f64(spec.per)
        .map_err(|err| PyValueError::new_err(format!("invalid per: {err}")))?;
    match (spec.slots, spec.starts) {
        (Some(slots), None) => Ok(Pool::new(spec.name, slots)),
        (Some(slots), Some(starts)) => Ok(Pool::new(spec.name, slots).and_rate(starts, every)),
        (None, Some(starts)) => Ok(Pool::rate(spec.name, starts, every)),
        (None, None) => Err(PyValueError::new_err("a pool needs slots or starts")),
    }
}

fn budget(spec: BudgetSpec) -> PyResult<Budget> {
    let mut budget = Budget::new();
    if let Some(tokens) = spec.tokens {
        budget = budget.tokens(tokens);
    }
    if let Some(cost) = spec.cost {
        budget = budget.cost(cost);
    }
    if let Some(seconds) = spec.seconds {
        let time = Duration::try_from_secs_f64(seconds)
            .map_err(|err| PyValueError::new_err(format!("invalid seconds: {err}")))?;
        budget = budget.time(time);
    }
    if let Some(steps) = spec.steps {
        budget = budget.steps(steps);
    }
    Ok(budget)
}

fn duration(option: &str, seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .map_err(|err| PyValueError::new_err(format!("{option} of {seconds} seconds, {err}")))
}

fn schedule(spec: &ScheduleSpec) -> PyResult<Schedule> {
    let params: Value = serde_json::from_str(&spec.params)
        .map_err(|err| PyValueError::new_err(format!("params are not JSON: {err}")))?;
    let unknown = |option, value| Err(PyValueError::new_err(format!("unknown {option} {value:?}")));
    let schedule = if let Some(cron) = &spec.cron {
        Schedule::cron(cron, &spec.tz)
    } else if let Some(time) = &spec.at {
        Schedule::at(time, &spec.tz)
    } else if let Some(seconds) = spec.every {
        let every = duration("every", seconds)?;
        match spec.since.as_str() {
            "start" => Schedule::every(every).in_tz(&spec.tz),
            "end" => Schedule::every_after_end(every).in_tz(&spec.tz),
            other => return unknown("since", other),
        }
    } else if let Some(spec_after) = &spec.after {
        let outcome = match spec_after.outcome.as_str() {
            "succeeded" => Outcome::Succeeded,
            "failed" => Outcome::Failed,
            "ended" => Outcome::Ended,
            other => return unknown("outcome", other),
        };
        let mut after = After::new(&spec_after.flow, outcome)
            .count(spec_after.count)
            .delay(duration("delay", spec_after.delay)?);
        if let Some(project) = &spec_after.project {
            after = after.in_project(project);
        }
        Schedule::after(after).in_tz(&spec.tz)
    } else if let Some(event) = &spec.event {
        Schedule::on_event(event).in_tz(&spec.tz)
    } else if let Some(files) = &spec.files {
        let settle = duration("settle", spec.settle)?;
        Schedule::on_change(files).and_then(|changes| changes.settle(settle).in_tz(&spec.tz))
    } else {
        return Err(PyValueError::new_err("the schedule does not say when"));
    };
    let mut schedule = schedule.map_err(to_py_err)?.params(params);
    schedule = match spec.overlap.as_deref() {
        None => schedule,
        Some("skip") => schedule.on_overlap(Overlap::Skip),
        Some("wait") => schedule.on_overlap(Overlap::Wait),
        Some("allow") => schedule.on_overlap(Overlap::Allow),
        Some(other) => return unknown("on_overlap", other),
    };
    if spec.interval {
        schedule = schedule.interval();
    }
    if let Some(last) = &spec.until {
        schedule = schedule.until(last).map_err(to_py_err)?;
    }
    if let Some(runs) = spec.max_runs {
        schedule = schedule.max_runs(runs);
    }
    if let Some(times) = spec.until_succeeded {
        schedule = schedule.until_succeeded(times);
    }
    Ok(schedule)
}

/// A task whose work a program or a component does. `read_output` checks what it
/// gives against the return hint.
fn program_task(name: String, runner: RunnerSpec, read_output: Py<PyAny>) -> PyResult<Task> {
    let mut command = runner.command.into_iter();
    let program = command
        .next()
        .ok_or_else(|| PyValueError::new_err("a runner without a command"))?;
    let allow = runner.allow.map(allowed);
    let task = match runner.kind.as_str() {
        "process" => {
            let mut process = Process::new(program).args(command);
            for (name, value) in runner.env {
                process = process.env(name, value);
            }
            if let Some(folder) = runner.folder {
                process = process.dir(folder);
            }
            if let Some(allow) = allow {
                process = process.allow(allow);
            }
            Task::process(name, process)
        }
        "wasm" => {
            let mut wasm = Wasm::new(program);
            for arg in command {
                wasm = wasm.arg(arg);
            }
            for (name, value) in runner.env {
                wasm = wasm.env(name, value);
            }
            if let Some(allow) = allow {
                wasm = wasm.allow(allow);
            }
            if let Some(bytes) = runner.max_memory {
                wasm = wasm.max_memory(bytes);
            }
            Task::wasm(name, wasm)
        }
        other => return Err(PyValueError::new_err(format!("unknown runner {other:?}"))),
    };
    let read_output = Arc::new(read_output);
    Ok(task.map_output(move |output| {
        let read_output = Arc::clone(&read_output);
        async move {
            let output = output.to_string();
            let start = |py: Python<'_>| read_output.call1(py, (output,));
            let output: String = wait_for(start, |result| result.extract()).await?;
            Ok(serde_json::from_str(&output)?)
        }
    }))
}

fn allowed(spec: AllowSpec) -> Allow {
    let mut allow = Allow::new();
    for path in spec.read {
        allow = allow.read(path);
    }
    for path in spec.write {
        allow = allow.write(path);
    }
    for host in spec.hosts {
        allow = allow.host(host);
    }
    if spec.network {
        allow = allow.network();
    }
    allow
}

fn task(spec: TaskSpec) -> PyResult<Task> {
    let call = Arc::new(spec.call);
    let secret_names: Vec<String> = spec.secrets.iter().map(|(name, _)| name.clone()).collect();
    let secret_names = Arc::new(secret_names);
    let new_task = if let Some(inner) = spec.inner {
        flow_task(spec.name, inner)?
    } else if let Some(wait) = spec.wait {
        Task::wait_for(spec.name, event_to_wait_for(wait)?)
    } else if let Some(asks) = spec.asks {
        Task::wait_until(spec.name, how_to_ask(&asks)?, move |ctx| {
            let answer = call_python(Arc::clone(&call), Arc::clone(&secret_names), ctx);
            async move { Ok(Some(answer.await?).filter(|found| !found.is_null())) }
        })
    } else if let Some(shell) = spec.shell {
        Task::shell(spec.name, command_to_run(shell))
    } else if let Some(runner) = spec.runner {
        program_task(spec.name, runner, spec.read_output)?
    } else {
        Task::new(spec.name, move |ctx| {
            call_python(Arc::clone(&call), Arc::clone(&secret_names), ctx)
        })
    };
    let mut task = new_task
        .after(spec.after)
        .after_changed(spec.after_changed)
        .after_verified(spec.after_verified)
        .retries(spec.retries)
        .cache(spec.cache)
        .labels(spec.labels)
        .removes(spec.removes)
        .verifiers_send_to(spec.verifiers_send_to)
        .version(spec.version);
    let run_if = match spec.run_if.as_str() {
        "all_succeeded" => RunIf::AllSucceeded,
        "all_done" => RunIf::AllDone,
        "any_failed" => RunIf::AnyFailed,
        other => return Err(PyValueError::new_err(format!("unknown run_if {other:?}"))),
    };
    task = task.run_if(run_if);
    if let Some(sends_to) = spec.sends_to {
        task = task.sends_to(sends_to);
    }
    for group in spec.after_any {
        task = task.after_any(group);
    }
    if let Some(returns) = spec.returns {
        task = task.returns(schema(&returns)?);
    }
    for (input, reads) in spec.reads {
        task = task.reads(input, schema(&reads)?);
    }
    let holds = Arc::new(spec.holds);
    for (index, name) in spec.conditions.into_iter().enumerate() {
        let holds = Arc::clone(&holds);
        task = task.when(name, move |inputs, params| {
            let inputs = serde_json::to_string(inputs)?;
            let params = params.to_string();
            Python::attach(|py| {
                holds
                    .call1(py, (index, inputs, params))?
                    .extract::<bool>(py)
            })
            .map_err(|err: PyErr| TaskError::msg(err.to_string()))
        });
    }
    if let Some(seconds) = spec.retry_delay {
        let delay = Duration::try_from_secs_f64(seconds)
            .map_err(|err| PyValueError::new_err(format!("invalid retry_delay: {err}")))?;
        task = task.retry_delay(delay);
    }
    if let Some(seconds) = spec.timeout {
        let timeout = Duration::try_from_secs_f64(seconds)
            .map_err(|err| PyValueError::new_err(format!("invalid timeout: {err}")))?;
        task = task.timeout(timeout);
    }
    if let Some(label) = spec.on {
        task = task.on(label);
    }
    if let Some(pool) = spec.pool {
        task = task.pool(self::pool(pool)?);
    }
    if let Some(limits) = spec.budget {
        task = task.budget(budget(limits)?);
    }
    for (name, secret) in spec.secrets {
        task = task.secret(name, secret_ref(secret)?);
    }
    let verify = Arc::new(spec.verify);
    for (index, (name, timeout)) in spec.verifiers.into_iter().enumerate() {
        let verify = Arc::clone(&verify);
        let timeout = duration("timeout", timeout)?;
        task = task.verify_within(timeout, name, move |check| {
            let verify = Arc::clone(&verify);
            async move { verify_python(verify, index, check).await }
        });
    }
    let (policy, times) = spec.on_reject;
    let on_reject = match policy.as_str() {
        "retry" => OnReject::Retry(times),
        "repair" => OnReject::Repair(times),
        "abort" => OnReject::Abort,
        "escalate" => OnReject::Escalate,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown on_reject {other:?}"
            )));
        }
    };
    if let Some(by) = spec.approval {
        task = task.approve(by);
    }
    if let Some(spec_map) = spec.map {
        let mut map = Map::over(spec_map.over, spec_map.item).tolerate(spec_map.tolerate);
        if spec_map.keyed {
            let instance_key = spec.instance_key;
            map = map.key(move |element| {
                Python::attach(|py| {
                    instance_key
                        .call1(py, (element.to_string(),))?
                        .extract::<String>(py)
                })
                .map_err(|err: PyErr| TaskError::msg(err.to_string()))
            });
        }
        task = task.map(map);
    }
    if let Some(spawned) = spec.spawned {
        task = task.spawned(Spawned::by(spawned.by, spawned.item).tolerate(spawned.tolerate));
    }
    Ok(task.on_reject(on_reject))
}

fn event_to_wait_for(spec: WaitSpec) -> PyResult<WaitFor> {
    let mut wait = WaitFor::event(spec.event);
    if let Some(input) = spec.key {
        wait = wait.key(input);
    }
    if let Some(seconds) = spec.timeout {
        wait = wait.within(duration("timeout", seconds)?);
    }
    Ok(wait)
}

fn how_to_ask(spec: &AskSpec) -> PyResult<WaitUntil> {
    let wait = WaitUntil::every(duration("every", spec.every)?);
    Ok(match spec.timeout {
        Some(seconds) => wait.within(duration("timeout", seconds)?),
        None => wait,
    })
}

fn command_to_run(spec: ShellSpec) -> Shell {
    let mut shell = Shell::new(spec.command).reads(spec.reads);
    for (name, value) in spec.env {
        shell = shell.env(name, value);
    }
    match spec.folder {
        Some(folder) => shell.dir(folder),
        None => shell,
    }
}

fn flow_task(name: String, inner: InnerSpec) -> PyResult<Task> {
    let constants: serde_json::Map<String, Value> = serde_json::from_str(&inner.constants)
        .map_err(|err| PyValueError::new_err(format!("params are not JSON: {err}")))?;
    let task = Task::flow(name, build_flow(inner.flow)?, inner.result);
    Ok(task.params(move |inputs, outer| {
        let mut params = constants.clone();
        for (param, source) in &inner.sources {
            // One that is not given keeps its default.
            if let Some(value) = inputs.get(source).or_else(|| outer.get(source)) {
                params.insert(param.clone(), value.clone());
            }
        }
        Ok(Value::Object(params))
    }))
}

fn schema(text: &str) -> PyResult<Value> {
    serde_json::from_str(text)
        .map_err(|err| PyValueError::new_err(format!("a schema is not JSON: {err}")))
}

fn secret_ref(spec: SecretSpec) -> PyResult<SecretRef> {
    let reference = match spec.kind.as_str() {
        "env" => SecretRef::env(spec.location),
        "file" => SecretRef::file(spec.location),
        "keyring" => SecretRef::keyring(spec.location, spec.account.unwrap_or_default()),
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown secret kind {other}"
            )));
        }
    };
    Ok(match spec.version {
        Some(version) => reference.version(version),
        None => reference,
    })
}

/// Runs a Python body, which Python starts on a thread of its own and hands
/// back as a future. No engine thread is left inside the interpreter after a
/// timeout, so Python can still shut down cleanly while an abandoned body
/// runs. An exception fails the task as `Type: message`.
async fn call_python(
    call: Arc<Py<PyAny>>,
    secret_names: Arc<Vec<String>>,
    ctx: TaskCtx,
) -> Result<Value, TaskError> {
    let inputs = serde_json::to_string(&ctx.inputs)?;
    let params = ctx.params.to_string();
    let failures = serde_json::to_string(&ctx.failures)?;
    let feedback = serde_json::to_string(&ctx.feedback)?;
    let mut secrets = Vec::with_capacity(secret_names.len());
    for name in secret_names.iter() {
        let value = SecretString::from(ctx.secret(name)?.expose());
        secrets.push((name.clone(), PySecret { value }));
    }
    let log = TaskLog {
        logger: ctx.logger(),
    };
    let attempt = Attempt {
        spawner: ctx.spawner(),
        calls: Calls {
            journal: ctx.journal(),
            turns: ctx.turns(),
            earlier: ctx.earlier_runs(),
            run_id: ctx.run_id.clone(),
            task: ctx.task.clone(),
            runtime: tokio::runtime::Handle::current(),
        },
        cancel: ctx.cancel.clone(),
        run_id: ctx.run_id.clone(),
        task: ctx.task.clone(),
        number: ctx.attempt,
    };
    let start = |py: Python<'_>| {
        let secrets = secrets_dict(py, secrets)?;
        call.call1(
            py,
            (inputs, params, secrets, failures, feedback, log, attempt),
        )
    };
    let output: String = wait_for(start, |result| result.extract()).await?;
    Ok(serde_json::from_str(&output)?)
}

/// Runs the Python verifier at `index` on the output, on a thread of its own
/// like a body, which gives back whether it passes and what it says about it. An
/// exception in it fails the attempt.
async fn verify_python(
    verify: Arc<Py<PyAny>>,
    index: usize,
    check: VerifyCtx,
) -> Result<Verdict, TaskError> {
    let output = check.output.to_string();
    let inputs = serde_json::to_string(&*check.inputs)?;
    let calls = Calls {
        journal: check.journal(),
        turns: check.turns(),
        earlier: check.earlier_runs(),
        run_id: check.run_id.clone(),
        task: check.task.clone(),
        runtime: tokio::runtime::Handle::current(),
    };
    let start = |py: Python<'_>| verify.call1(py, (index, output, inputs, calls));
    let (passed, text): (bool, Option<String>) = wait_for(start, |result| result.extract()).await?;
    Ok(match text {
        Some(note) if passed => Verdict::Note(note),
        None if passed => Verdict::Pass,
        text => Verdict::Reject(text.unwrap_or_default()),
    })
}

fn secrets_dict(py: Python<'_>, secrets: Vec<(String, PySecret)>) -> PyResult<Bound<'_, PyDict>> {
    let given = PyDict::new(py);
    for (name, secret) in secrets {
        given.set_item(name, Py::new(py, secret)?)?;
    }
    Ok(given)
}

/// Gets a `concurrent.futures.Future` from `start` and waits for it without
/// holding a thread, turning its result into `T` with `extract`. Dropping
/// this cancels the future, which stops an `async def` body and leaves a
/// plain one to end on its own.
async fn wait_for<T: Send + 'static>(
    start: impl FnOnce(Python<'_>) -> PyResult<Py<PyAny>>,
    extract: fn(&Bound<'_, PyAny>) -> PyResult<T>,
) -> Result<T, TaskError> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let future = Python::attach(|py| -> PyResult<Py<PyAny>> {
        let future = start(py)?;
        let sender = Mutex::new(Some(sender));
        let done = PyCFunction::new_closure(
            py,
            None,
            None,
            move |args: &Bound<'_, PyTuple>, _: Option<&Bound<'_, PyDict>>| -> PyResult<()> {
                let py = args.py();
                let outcome = match args.get_item(0)?.call_method0("result") {
                    Ok(result) => extract(&result).map_err(|err| task_error(py, &err)),
                    Err(err) => Err(task_error(py, &err)),
                };
                if let Some(sender) = sender
                    .lock()
                    .map_err(|_| PyRuntimeError::new_err("poisoned"))?
                    .take()
                {
                    let _ = sender.send(outcome);
                }
                Ok(())
            },
        )?;
        future.call_method1(py, "add_done_callback", (done,))?;
        Ok(future)
    })
    .map_err(|err| TaskError::msg(err.to_string()))?;
    let _cancel = CancelOnDrop(future);
    receiver
        .await
        .map_err(|_| TaskError::msg("the event loop of async tasks stopped"))?
}

/// What an exception does to its task. No retry gives back a budget or fixes what
/// the task itself calls fatal.
fn task_error(py: Python<'_>, err: &PyErr) -> TaskError {
    if err.is_instance_of::<BudgetExceeded>(py) || err.is_instance_of::<Fatal>(py) {
        return TaskError::fatal(err.to_string());
    }
    match asked_delay(py, err) {
        Some(delay) => TaskError::retry_after(err.to_string(), delay),
        None => TaskError::msg(err.to_string()),
    }
}

/// How long a `vf.RetryAfter` asks to wait.
fn asked_delay(py: Python<'_>, err: &PyErr) -> Option<Duration> {
    let class = py.import("vetflow").ok()?.getattr("RetryAfter").ok()?;
    let err = err.value(py);
    if !err.is_instance(&class).ok()? {
        return None;
    }
    let seconds = err.getattr("seconds").ok()?.extract().ok()?;
    Duration::try_from_secs_f64(seconds).ok()
}

/// Cancels a `concurrent.futures.Future` when dropped. Once the future has
/// finished, cancelling it does nothing.
struct CancelOnDrop(Py<PyAny>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        Python::attach(|py| {
            let _ = self.0.call_method0(py, "cancel");
        });
    }
}

/// Runs the `vetflow` command with `args` and returns its exit code, for the
/// script the Python package installs.
#[pyfunction]
fn cli(py: Python<'_>, args: Vec<String>) -> u8 {
    py.detach(|| vetflow_cli::main_with_args(args))
}

/// Reads a secret, for code that runs outside a task body, such as a judge
/// that needs the key of its model provider.
#[pyfunction]
fn read_secret(py: Python<'_>, source: SecretSpec) -> PyResult<PySecret> {
    let source = secret_ref(source)?;
    // A locked keyring may wait for its password, and Python has to go on.
    let secret = py
        .detach(|| source.resolve())
        .map_err(PyRuntimeError::new_err)?;
    Ok(PySecret {
        value: SecretString::from(secret.expose()),
    })
}

fn to_py_err(err: Error) -> PyErr {
    match err {
        Error::InvalidFlow(_)
        | Error::InvalidSchedule(_)
        | Error::InvalidEvent(_)
        | Error::InvalidBackfill(_)
        | Error::TooDeep(_) => PyValueError::new_err(err.to_string()),
        Error::RunNotFound(_) | Error::AmbiguousRun(_) => PyLookupError::new_err(err.to_string()),
        Error::RunBusy(_) | Error::FlowBusy { .. } | Error::LeaseLost(_) => {
            RunBusy::new_err(err.to_string())
        }
        Error::Store(_)
        | Error::Corrupt(_)
        | Error::StoreFormat { .. }
        | Error::StoreLocation(_)
        | Error::Key(_)
        | Error::Decrypt
        | Error::RunKeyGone(_) => StoreError::new_err(err.to_string()),
        _ => PyRuntimeError::new_err(err.to_string()),
    }
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(run, m)?)?;
    m.add_function(wrap_pyfunction!(replay, m)?)?;
    m.add_function(wrap_pyfunction!(preview, m)?)?;
    m.add_function(wrap_pyfunction!(trial, m)?)?;
    m.add_function(wrap_pyfunction!(preview_on, m)?)?;
    m.add_function(wrap_pyfunction!(preview_rest, m)?)?;
    m.add_function(wrap_pyfunction!(backfill, m)?)?;
    m.add_function(wrap_pyfunction!(serve, m)?)?;
    m.add_function(wrap_pyfunction!(work, m)?)?;
    m.add_function(wrap_pyfunction!(send_event, m)?)?;
    m.add_function(wrap_pyfunction!(cli, m)?)?;
    m.add_function(wrap_pyfunction!(to_mermaid, m)?)?;
    m.add_function(wrap_pyfunction!(read_secret, m)?)?;
    m.add("BudgetExceeded", m.py().get_type::<BudgetExceeded>())?;
    m.add("Fatal", m.py().get_type::<Fatal>())?;
    m.add("RunBusy", m.py().get_type::<RunBusy>())?;
    m.add("StoreError", m.py().get_type::<StoreError>())?;
    m.add_class::<PySecret>()?;
    m.add_class::<TaskLog>()?;
    m.add_class::<Attempt>()?;
    m.add_class::<PyStep>()?;
    m.add_class::<PyUsual>()?;
    m.add_class::<ShownCalls>()?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
