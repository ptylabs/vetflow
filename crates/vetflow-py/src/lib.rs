//! Python bindings. The `vetflow` package declares tasks in Python and hands
//! them to this module, which builds a `vetflow_core::Flow` and runs it with
//! the Rust engine. Rust keeps all state, scheduling and hashing, and Python
//! only runs the task bodies.
//!
//! Values cross the boundary as JSON text, so the Python side decides how to
//! validate and convert them from the type hints. Secrets are the exception,
//! they reach a task body as a `Secret` object and never become JSON.

use std::future::Future;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pyo3::exceptions::{PyLookupError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCFunction, PyDict, PyTuple};
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use vetflow_core::{
    CancellationToken, Daemon, Engine, Error, Flow, Logger, Overlap, RunIf, RunReport, Schedule,
    SecretRef, Task, TaskCtx, TaskError,
};

/// A flow as declared in Python, read from the attributes of `vetflow.Flow`.
#[derive(FromPyObject)]
struct FlowSpec {
    project: String,
    name: String,
    max_parallel: usize,
    #[pyo3(attribute("_specs"))]
    tasks: Vec<TaskSpec>,
    #[pyo3(attribute("_schedules"))]
    schedules: Vec<ScheduleSpec>,
}

/// A task as declared in Python. `call` takes the inputs and the run
/// parameters as JSON objects in text, plus a dict of `Secret` objects, and
/// returns the output as JSON text.
#[derive(FromPyObject)]
struct TaskSpec {
    name: String,
    after: Vec<String>,
    retries: u32,
    retry_delay: Option<f64>,
    timeout: Option<f64>,
    cache: bool,
    version: String,
    secrets: Vec<(String, SecretSpec)>,
    run_if: String,
    is_async: bool,
    call: Py<PyAny>,
    call_async: Py<PyAny>,
}

/// Where a secret comes from, read from `vetflow.secret.SecretRef`.
#[derive(FromPyObject)]
struct SecretSpec {
    kind: String,
    location: String,
    version: Option<String>,
}

/// A cron schedule added with `Flow.schedule`, its parameters in JSON text.
#[derive(FromPyObject)]
struct ScheduleSpec {
    cron: String,
    tz: String,
    params: String,
    overlap: String,
}

/// A secret value given to a task body. Its `repr` and `str` are redacted,
/// and it cannot be turned into JSON, so it only leaves the object through
/// `expose()`.
#[pyclass(frozen, module = "vetflow", name = "Secret")]
struct PySecret {
    value: SecretString,
}

#[pymethods]
impl PySecret {
    /// The value itself, for handing it to the code that needs it.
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

/// What a run returns to Python: run id, run state, the state of every task
/// and the outputs of the finished tasks as one JSON object in text.
type Report = (String, String, Vec<(String, String)>, String);

/// Starts a new run of the flow, or continues `run_id` when given, and blocks
/// until it ends. Ctrl-C stops waiting and leaves the run to be resumed.
/// Without `store` it uses the default store of the machine.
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

    let outcome = block_on(py, async {
        tokio::select! {
            result = start_or_resume(&engine, &flow, params, run_id) => Ok(result),
            interrupt = interrupted() => Err(interrupt),
        }
    })?;
    let report = outcome.map_err(to_py_err)?;
    let outputs = serde_json::to_string(&report.outputs)
        .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
    let tasks = report
        .tasks
        .iter()
        .map(|(name, state)| (name.clone(), state.to_string()))
        .collect();
    Ok((report.run_id, report.state.to_string(), tasks, outputs))
}

/// Runs the flows on their schedules and continues their unfinished runs
/// until a Python signal handler raises, usually `KeyboardInterrupt` on
/// Ctrl-C. Then it stops the daemon, waits for its runs to let go and raises
/// that exception.
#[pyfunction]
#[pyo3(signature = (flows, store, max_runs))]
fn serve(
    py: Python<'_>,
    flows: Vec<FlowSpec>,
    store: Option<PathBuf>,
    max_runs: Option<usize>,
) -> PyResult<()> {
    log_to_stderr();
    let mut daemon = Daemon::new(Engine::new(store_or_default(store)?));
    if let Some(max_runs) = max_runs {
        daemon = daemon.max_runs(max_runs);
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
    block_on(py, async {
        let work = daemon.run(shutdown.clone());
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

/// Prints what the daemon does, such as a schedule that fired or was skipped
/// and a run it continues, to stderr. Nothing else in the process listens to
/// these events, so without it a served project says nothing. A second call,
/// or one after the program installed its own subscriber, changes nothing.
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
        // A task body may still be running Python code after Ctrl-C. Waiting
        // for it here could take as long as the task itself, so it is left to
        // end on its own.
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

/// Resolves with the Python exception (usually `KeyboardInterrupt`) once a
/// signal handler raises one. Python only runs its signal handlers when the
/// interpreter is entered, so this enters it every 100 ms.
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
        .max_parallel(spec.max_parallel);
    for task_spec in spec.tasks {
        flow = flow.task(task(task_spec)?);
    }
    Ok(flow)
}

fn schedule(spec: &ScheduleSpec) -> PyResult<Schedule> {
    let params: Value = serde_json::from_str(&spec.params)
        .map_err(|err| PyValueError::new_err(format!("params are not JSON: {err}")))?;
    let overlap = match spec.overlap.as_str() {
        "skip" => Overlap::Skip,
        "wait" => Overlap::Wait,
        "allow" => Overlap::Allow,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown on_overlap {other:?}"
            )));
        }
    };
    let schedule = Schedule::cron(&spec.cron, &spec.tz).map_err(to_py_err)?;
    Ok(schedule.params(params).on_overlap(overlap))
}

fn task(spec: TaskSpec) -> PyResult<Task> {
    let is_async = spec.is_async;
    let call = Arc::new(if is_async { spec.call_async } else { spec.call });
    let secret_names: Vec<String> = spec.secrets.iter().map(|(name, _)| name.clone()).collect();
    let secret_names = Arc::new(secret_names);
    let mut task = Task::new(spec.name, move |ctx| {
        call_python(Arc::clone(&call), is_async, Arc::clone(&secret_names), ctx)
    })
    .after(spec.after)
    .retries(spec.retries)
    .cache(spec.cache)
    .version(spec.version);
    let run_if = match spec.run_if.as_str() {
        "all_succeeded" => RunIf::AllSucceeded,
        "all_done" => RunIf::AllDone,
        "any_failed" => RunIf::AnyFailed,
        other => return Err(PyValueError::new_err(format!("unknown run_if {other:?}"))),
    };
    task = task.run_if(run_if);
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
    for (name, secret) in spec.secrets {
        task = task.secret(name, secret_ref(secret)?);
    }
    Ok(task)
}

fn secret_ref(spec: SecretSpec) -> PyResult<SecretRef> {
    let reference = match spec.kind.as_str() {
        "env" => SecretRef::env(spec.location),
        "file" => SecretRef::file(spec.location),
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

/// Runs a Python task body on a blocking thread, since it holds the
/// interpreter for as long as it runs. A Python exception fails the task with
/// its type and message, for example `ValueError: bad row`.
async fn call_python(
    call: Arc<Py<PyAny>>,
    is_async: bool,
    secret_names: Arc<Vec<String>>,
    ctx: TaskCtx,
) -> Result<Value, TaskError> {
    let inputs = serde_json::to_string(&ctx.inputs)?;
    let params = ctx.params.to_string();
    let failures = serde_json::to_string(&ctx.failures)?;
    let mut secrets = Vec::with_capacity(secret_names.len());
    for name in secret_names.iter() {
        let value = SecretString::from(ctx.secret(name)?.expose());
        secrets.push((name.clone(), PySecret { value }));
    }
    let log = TaskLog {
        logger: ctx.logger(),
    };
    let arguments = (inputs, params, secrets, failures, log);
    let output = if is_async {
        call_coroutine(&call, arguments).await
    } else {
        ctx.blocking(move || {
            Python::attach(|py| {
                let (inputs, params, secrets, failures, log) = arguments;
                let secrets = secrets_dict(py, secrets)?;
                call.call1(py, (inputs, params, secrets, failures, log))?
                    .extract::<String>(py)
            })
            .map_err(|err| err.to_string())
        })
        .await?
    }
    .map_err(TaskError::msg)?;
    Ok(serde_json::from_str(&output)?)
}

/// What a Python task body receives: inputs, run parameters and failed
/// dependencies as JSON text, its secrets, and the attempt's log.
type Arguments = (String, String, Vec<(String, PySecret)>, String, TaskLog);

fn secrets_dict(py: Python<'_>, secrets: Vec<(String, PySecret)>) -> PyResult<Bound<'_, PyDict>> {
    let given = PyDict::new(py);
    for (name, secret) in secrets {
        given.set_item(name, Py::new(py, secret)?)?;
    }
    Ok(given)
}

/// Starts an `async def` task with `call_async`, which returns a
/// `concurrent.futures.Future` running on the shared event loop, and waits
/// for it without holding a thread. Dropping this future, as a timeout or a
/// cancellation does, cancels the coroutine.
async fn call_coroutine(call: &Py<PyAny>, arguments: Arguments) -> Result<String, String> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let future = Python::attach(|py| -> PyResult<Py<PyAny>> {
        let (inputs, params, secrets, failures, log) = arguments;
        let secrets = secrets_dict(py, secrets)?;
        let future = call.call1(py, (inputs, params, secrets, failures, log))?;
        let sender = Mutex::new(Some(sender));
        let done = PyCFunction::new_closure(
            py,
            None,
            None,
            move |args: &Bound<'_, PyTuple>, _: Option<&Bound<'_, PyDict>>| -> PyResult<()> {
                let outcome = match args.get_item(0)?.call_method0("result") {
                    Ok(json) => json.extract::<String>().map_err(|err| err.to_string()),
                    Err(err) => Err(err.to_string()),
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
    .map_err(|err| err.to_string())?;
    let _cancel = CancelOnDrop(future);
    receiver
        .await
        .map_err(|_| "the event loop of async tasks stopped".to_string())?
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

/// Runs the `vetflow` command with `args`, the first being the program name,
/// and returns its exit code. It is what the `vetflow` script installed with
/// the Python package calls.
#[pyfunction]
fn cli(py: Python<'_>, args: Vec<String>) -> u8 {
    py.detach(|| vetflow_cli::main_with_args(args))
}

fn to_py_err(err: Error) -> PyErr {
    match err {
        Error::InvalidFlow(_) | Error::InvalidSchedule(_) => PyValueError::new_err(err.to_string()),
        Error::RunNotFound(_) | Error::AmbiguousRun(_) => PyLookupError::new_err(err.to_string()),
        _ => PyRuntimeError::new_err(err.to_string()),
    }
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(run, m)?)?;
    m.add_function(wrap_pyfunction!(serve, m)?)?;
    m.add_function(wrap_pyfunction!(cli, m)?)?;
    m.add_function(wrap_pyfunction!(to_mermaid, m)?)?;
    m.add_class::<PySecret>()?;
    m.add_class::<TaskLog>()?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
