//! The `wasm` runner: a task whose body is a WebAssembly component, compiled
//! as a command for WASI 0.2. It gets its input as JSON on stdin and prints
//! its output, like a program behind `vetflow shim`. It has no files and no
//! network but those it is given.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::AsyncWrite;
use tokio::sync::OnceCell;
use wasmtime::component::{Component, Linker, ResourceTable};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder};
use wasmtime_wasi::cli::{IsTerminal, StdoutStream};
use wasmtime_wasi::p2::bindings::{Command, LinkOptions};
use wasmtime_wasi::p2::pipe::{MemoryInputPipe, MemoryOutputPipe};
use wasmtime_wasi::{DirPerms, FilePerms, I32Exit, WasiCtx, WasiCtxView, WasiView};
use wasmtime_wasi_http::body::HyperOutgoingBody;
use wasmtime_wasi_http::types::{HostFutureIncomingResponse, OutgoingRequestConfig};
use wasmtime_wasi_http::{HttpResult, WasiHttpCtx, WasiHttpView};

use crate::component_steps::{self, Steps};
use crate::requests::Requests;
use crate::{Allow, Logger, Task, TaskCtx, TaskError};

/// The most a component may print as its output, as in a `process` task.
const MAX_OUTPUT: usize = 64 * 1024 * 1024;
/// How often a component that only computes lets other tasks go on.
const TURN: Duration = Duration::from_millis(10);

/// The component a `wasm` task runs. It needs the `wasm` feature.
///
/// ```no_run
/// use vetflow_core::{Allow, Task, Wasm};
///
/// let agent = Task::wasm(
///     "agent",
///     Wasm::new("agent.wasm").allow(Allow::new().read("data")).max_memory(64 << 20),
/// );
/// ```
#[derive(Debug, Clone)]
pub struct Wasm {
    file: PathBuf,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    allow: Allow,
    max_memory: usize,
}

impl Wasm {
    /// A component in a file, which is read when the task is made.
    pub fn new(file: impl Into<PathBuf>) -> Self {
        Self {
            file: file.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            allow: Allow::new(),
            max_memory: 512 << 20,
        }
    }

    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    /// Sets a variable in the component's environment, which is otherwise
    /// empty. Secrets never go here, they are in its input.
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(name.into(), value.into());
        self
    }

    /// What the component may reach, which is nothing by default. It finds
    /// each folder under the same path that is written here. A relative one
    /// starts at the current folder of this process. Files cannot be given
    /// one by one. It reaches the hosts on the list, and the network in general,
    /// with requests of `wasi:http`. Only the whole network also opens sockets.
    pub fn allow(mut self, allow: Allow) -> Self {
        self.allow = allow;
        self
    }

    /// The most memory it may use, in bytes. It is 512 MiB by default.
    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.max_memory = bytes;
        self
    }
}

impl Task {
    /// A task that runs a WebAssembly component. The component itself is part
    /// of the task's version, so a new build runs again instead of answering
    /// from the cache.
    pub fn wasm(name: impl Into<String>, wasm: Wasm) -> Self {
        let code = std::fs::read(&wasm.file);
        let version = json!({
            "code": code.as_ref().ok().map(|code| blake3::hash(code).to_hex().to_string()),
            "args": wasm.args,
            "env": wasm.env,
            "allow": wasm.allow,
            "max_memory": wasm.max_memory,
        });
        let version = blake3::hash(version.to_string().as_bytes()).to_hex();
        let shared = Arc::new(Shared {
            wasm,
            code: code.map_err(|err| err.to_string()),
            compiled: OnceCell::new(),
        });
        Task::new(name, move |ctx| {
            let shared = shared.clone();
            async move { shared.run(ctx).await }
        })
        .version(version.to_string())
    }
}

/// What every attempt of a task has in common.
struct Shared {
    wasm: Wasm,
    code: Result<Vec<u8>, String>,
    compiled: OnceCell<Component>,
}

impl Shared {
    async fn run(self: Arc<Self>, ctx: TaskCtx) -> Result<Value, TaskError> {
        let file = self.wasm.file.display();
        if let Some(why) = self.wasm.allow.unfit_host() {
            return Err(TaskError::fatal(why));
        }
        let component = self.component().await.map_err(TaskError::fatal)?;
        let output = MemoryOutputPipe::new(MAX_OUTPUT);
        let log = LogStream::new(ctx.logger());
        let state = State {
            wasi: self.wasi(&ctx, output.clone(), log.clone())?,
            http: WasiHttpCtx::new(),
            requests: Requests {
                allow: self.wasm.allow.clone(),
                logger: ctx.logger(),
            },
            steps: Steps::new(ctx.journal()),
            table: ResourceTable::new(),
            limits: StoreLimitsBuilder::new()
                .memory_size(self.wasm.max_memory)
                .build(),
        };
        let (ended, stopped) = execute(component, state).await;
        log.finish();
        if let Some(why) = stopped {
            return Err(why);
        }
        match ended {
            Ok(Ok(())) => {}
            Ok(Err(())) => return Err(TaskError::msg(format!("{file} ended with an error"))),
            Err(err) => {
                return Err(TaskError::msg(match err.downcast_ref::<I32Exit>() {
                    Some(I32Exit(0)) => return parse(&file.to_string(), &output.contents()),
                    Some(I32Exit(status)) => format!("{file} exited with status {status}"),
                    None => format!("{file} stopped: {err:#}"),
                }));
            }
        }
        parse(&file.to_string(), &output.contents())
    }

    /// The component ready to run. Compiling it can take seconds, so the
    /// first attempt does it, away from the threads that run tasks.
    async fn component(self: &Arc<Self>) -> Result<&Component, String> {
        let file = self.wasm.file.display();
        if let Err(err) = &self.code {
            return Err(format!("cannot read {file}: {err}"));
        }
        let shared = self.clone();
        self.compiled
            .get_or_try_init(|| async move {
                let compile = move || match &shared.code {
                    Ok(code) => Component::new(runtime(), code).map_err(|err| format!("{err:#}")),
                    Err(err) => Err(err.clone()),
                };
                let compiled = tokio::task::spawn_blocking(compile).await;
                compiled.unwrap_or_else(|err| Err(err.to_string()))
            })
            .await
            .map_err(|err| format!("{file} is not a component that can run: {err}"))
    }

    fn wasi(
        &self,
        ctx: &TaskCtx,
        output: MemoryOutputPipe,
        log: LogStream,
    ) -> Result<WasiCtx, TaskError> {
        let wasm = &self.wasm;
        let mut wasi = WasiCtx::builder();
        wasi.stdin(MemoryInputPipe::new(serde_json::to_vec(&input(ctx))?))
            .stdout(output)
            .stderr(log)
            .arg(wasm.file.to_string_lossy())
            .args(&wasm.args);
        for (name, value) in &wasm.env {
            wasi.env(name, value);
        }
        let Allow {
            read,
            write,
            network,
            ..
        } = &wasm.allow;
        let read = read
            .iter()
            .map(|path| (path, DirPerms::READ, FilePerms::READ));
        let write = write
            .iter()
            .map(|path| (path, DirPerms::all(), FilePerms::all()));
        for (path, folders, files) in read.chain(write) {
            wasi.preopened_dir(path, path.to_string_lossy(), folders, files)
                .map_err(|err| self.cannot(path, &err))?;
        }
        if *network {
            wasi.inherit_network().allow_ip_name_lookup(true);
        }
        Ok(wasi.build())
    }

    fn cannot(&self, path: &Path, err: &wasmtime::Error) -> TaskError {
        TaskError::fatal(format!(
            "cannot open the folder {} for {}: {}",
            path.display(),
            self.wasm.file.display(),
            err.root_cause()
        ))
    }
}

/// The same document that `vetflow shim` gives to a program.
fn input(ctx: &TaskCtx) -> Value {
    let secrets: BTreeMap<_, _> = ctx
        .secrets
        .iter()
        .map(|(name, secret)| (name, secret.expose()))
        .collect();
    json!({
        "run_id": ctx.run_id,
        "task": ctx.task,
        "attempt": ctx.attempt,
        "params": *ctx.params,
        "inputs": ctx.inputs,
        "failures": ctx.failures,
        "secrets": secrets,
    })
}

fn parse(file: &str, output: &[u8]) -> Result<Value, TaskError> {
    if output.iter().all(u8::is_ascii_whitespace) {
        return Ok(Value::Null);
    }
    serde_json::from_slice(output)
        .map_err(|err| TaskError::msg(format!("{file} printed something that is not JSON: {err}")))
}

/// Runs the component to its end. The error is there when vetflow stopped it in the
/// middle of a step.
async fn execute(
    component: &Component,
    state: State,
) -> (wasmtime::Result<Result<(), ()>>, Option<TaskError>) {
    let mut store = Store::new(runtime(), state);
    let ended = run_command(component, &mut store).await;
    (ended, store.into_data().steps.stopped)
}

async fn run_command(
    component: &Component,
    store: &mut Store<State>,
) -> wasmtime::Result<Result<(), ()>> {
    let mut linker = Linker::new(runtime());
    // WASI 0.2 has it by now and new components need it, but this version of
    // the runtime still leaves it out unless asked.
    let mut options = LinkOptions::default();
    options.cli_exit_with_code(true);
    wasmtime_wasi::p2::add_to_linker_with_options_async(&mut linker, &options)?;
    wasmtime_wasi_http::add_only_http_to_linker_async(&mut linker)?;
    component_steps::add_to_linker(&mut linker)?;
    store.limiter(|state| &mut state.limits);
    // Every turn it gives way, which is also when a timeout can stop it.
    store.set_epoch_deadline(1);
    store.epoch_deadline_async_yield_and_update(1);
    let command = Command::instantiate_async(&mut *store, component, &linker).await?;
    command.wasi_cli_run().call_run(&mut *store).await
}

/// The one that all components run on, with a thread that marks the turns.
fn runtime() -> &'static Engine {
    static RUNTIME: OnceLock<Engine> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        let mut config = Config::new();
        config.async_support(true).epoch_interruption(true);
        let engine = Engine::new(&config).expect("this configuration works on every system");
        let turns = engine.clone();
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(TURN);
                turns.increment_epoch();
            }
        });
        engine
    })
}

pub(crate) struct State {
    wasi: WasiCtx,
    http: WasiHttpCtx,
    requests: Requests,
    pub(crate) steps: Steps,
    pub(crate) table: ResourceTable,
    limits: StoreLimits,
}

impl WasiView for State {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasiHttpView for State {
    fn ctx(&mut self) -> &mut WasiHttpCtx {
        &mut self.http
    }

    fn table(&mut self) -> &mut ResourceTable {
        &mut self.table
    }

    fn send_request(
        &mut self,
        request: hyper::Request<HyperOutgoingBody>,
        config: OutgoingRequestConfig,
    ) -> HttpResult<HostFutureIncomingResponse> {
        self.requests.send(request, config)
    }
}

/// The stderr of a component, whose lines go to the log of the attempt.
#[derive(Clone)]
struct LogStream {
    logger: Logger,
    /// What came after the last whole line.
    rest: Arc<Mutex<Vec<u8>>>,
}

impl LogStream {
    fn new(logger: Logger) -> Self {
        Self {
            logger,
            rest: Arc::default(),
        }
    }

    fn write(&self, bytes: &[u8]) {
        let mut rest = self.rest.lock().unwrap_or_else(PoisonError::into_inner);
        rest.extend_from_slice(bytes);
        while let Some(end) = rest.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = rest.drain(..=end).collect();
            self.logger
                .log(String::from_utf8_lossy(&line[..end]).trim_end_matches('\r'));
        }
    }

    /// Logs a last line that has no end.
    fn finish(&self) {
        if !self
            .rest
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
        {
            self.write(b"\n");
        }
    }
}

impl IsTerminal for LogStream {
    fn is_terminal(&self) -> bool {
        false
    }
}

impl StdoutStream for LogStream {
    fn async_stream(&self) -> Box<dyn AsyncWrite + Send + Sync> {
        Box::new(self.clone())
    }
}

impl AsyncWrite for LogStream {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.write(bytes);
        Poll::Ready(Ok(bytes.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
