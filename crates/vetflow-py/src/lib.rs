//! Python bindings. The `vetflow` package declares tasks in Python and hands
//! them to this module, which builds a `vetflow_core::Flow` and runs it with
//! the Rust engine. Rust keeps all state, scheduling and hashing, and Python
//! only runs the task bodies.
//!
//! Values cross the boundary as JSON text, so the Python side decides how to
//! validate and convert them from the type hints.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::{PyLookupError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use serde_json::Value;
use vetflow_core::{Engine, Error, Flow, RunReport, Task, TaskCtx, TaskError};

/// A task as declared in Python. `call` takes the inputs and the run
/// parameters as JSON objects in text, and returns the output as JSON text.
#[derive(FromPyObject)]
struct TaskSpec {
    name: String,
    after: Vec<String>,
    retries: u32,
    retry_delay: Option<f64>,
    timeout: Option<f64>,
    cache: bool,
    version: String,
    call: Py<PyAny>,
}

/// What a run returns to Python: run id, run state, the state of every task
/// and the outputs of the finished tasks as one JSON object in text.
type Report = (String, String, Vec<(String, String)>, String);

/// Starts a new run of the flow, or continues `run_id` when given, and blocks
/// until it ends. Ctrl-C stops waiting and leaves the run to be resumed.
/// Without `store` it uses the default store of the machine.
#[pyfunction]
#[pyo3(signature = (project, name, max_parallel, tasks, params, store, run_id=None))]
#[allow(clippy::too_many_arguments)]
fn run(
    py: Python<'_>,
    project: String,
    name: String,
    max_parallel: usize,
    tasks: Vec<TaskSpec>,
    params: String,
    store: Option<PathBuf>,
    run_id: Option<String>,
) -> PyResult<Report> {
    let store = match store {
        Some(store) => store,
        None => vetflow_core::default_store().map_err(to_py_err)?,
    };
    let mut flow = Flow::new(name)
        .in_project(project)
        .max_parallel(max_parallel);
    for spec in tasks {
        flow = flow.task(task(spec)?);
    }
    let params: Value = serde_json::from_str(&params)
        .map_err(|err| PyValueError::new_err(format!("params are not JSON: {err}")))?;
    let engine = Engine::new(store);

    // Task bodies need the Python interpreter from other threads, so this
    // thread lets go of it while the run goes on.
    let outcome = py.detach(|| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|err| PyRuntimeError::new_err(format!("cannot start the runtime: {err}")))?;
        let outcome = runtime.block_on(async {
            tokio::select! {
                result = start_or_resume(&engine, &flow, params, run_id) => Ok(result),
                interrupt = interrupted() => Err(interrupt),
            }
        });
        // A task body may still be running Python code after Ctrl-C. Waiting
        // for it here could take as long as the task itself, so it is left to
        // end on its own.
        runtime.shutdown_background();
        outcome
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

fn task(spec: TaskSpec) -> PyResult<Task> {
    let call = Arc::new(spec.call);
    let mut task = Task::new(spec.name, move |ctx| call_python(Arc::clone(&call), ctx))
        .after(spec.after)
        .retries(spec.retries)
        .cache(spec.cache)
        .version(spec.version);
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
    Ok(task)
}

/// Runs a Python task body on a blocking thread, since it holds the
/// interpreter for as long as it runs. A Python exception fails the task with
/// its type and message, for example `ValueError: bad row`.
async fn call_python(call: Arc<Py<PyAny>>, ctx: TaskCtx) -> Result<Value, TaskError> {
    let inputs = serde_json::to_string(&ctx.inputs)?;
    let params = ctx.params.to_string();
    let output = ctx
        .blocking(move || {
            Python::attach(|py| {
                call.call1(py, (inputs, params))
                    .and_then(|output| output.extract::<String>(py))
                    .map_err(|err| err.to_string())
            })
        })
        .await?
        .map_err(TaskError::msg)?;
    Ok(serde_json::from_str(&output)?)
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
    m.add_function(wrap_pyfunction!(cli, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
