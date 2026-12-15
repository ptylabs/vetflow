//! The `process` runner: a task whose body is another program.
//!
//! The program starts with an empty environment, in a new empty folder that
//! is deleted when the attempt ends, with stdin closed. It finds the runner
//! channel on file descriptor 3 (see [`crate::channel`]), and everything it
//! writes to stdout or stderr goes to the attempt's log line by line.

use std::collections::BTreeMap;
use std::path::PathBuf;
#[cfg(unix)]
use std::time::Duration;

use serde_json::{Value, json};
#[cfg(unix)]
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};

#[cfg(unix)]
use crate::Logger;
#[cfg(unix)]
use crate::channel::{self, Message};
use crate::{Task, TaskCtx, TaskError};

/// How long the program has to complete the handshake once it starts.
#[cfg(unix)]
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the last output lines may take to arrive after the program ends.
#[cfg(unix)]
const OUTPUT_GRACE: Duration = Duration::from_secs(1);

/// The program a `process` task runs.
///
/// ```no_run
/// use vetflow_core::{Process, Task};
///
/// let notify = Task::process("notify", Process::new("node").arg("notify.js").dir("/srv/app"))
///     .after(["publish"]);
/// ```
#[derive(Debug, Clone, serde::Serialize)]
pub struct Process {
    program: String,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    dir: Option<PathBuf>,
}

impl Process {
    pub fn new(program: impl Into<String>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            dir: None,
        }
    }

    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    /// Sets a variable in the program's environment, which is otherwise
    /// empty. Secrets never go here, they travel on the channel.
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(name.into(), value.into());
        self
    }

    /// Runs the program in this folder instead of a new empty one.
    pub fn dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.dir = Some(dir.into());
        self
    }
}

impl Task {
    /// A task that runs `process`. The command is part of the task's version,
    /// so changing it runs the task again instead of answering from the
    /// cache.
    pub fn process(name: impl Into<String>, process: Process) -> Self {
        let version = blake3::hash(json!(process).to_string().as_bytes())
            .to_hex()
            .to_string();
        Task::new(name, move |ctx| {
            let process = process.clone();
            async move { run(&process, ctx).await }
        })
        .version(version)
    }
}

#[cfg(not(unix))]
async fn run(_: &Process, _: TaskCtx) -> Result<Value, TaskError> {
    Err(TaskError::fatal(
        "process tasks need Linux or macOS for now, since the channel is passed as a file descriptor",
    ))
}

#[cfg(unix)]
async fn run(process: &Process, ctx: TaskCtx) -> Result<Value, TaskError> {
    use std::process::Stdio;

    let (ours, theirs) = std::os::unix::net::UnixStream::pair()?;
    // Kept until the attempt ends, then deleted with what the program left.
    let scratch = tempfile::Builder::new().prefix("vetflow-task-").tempdir()?;
    let mut command = tokio::process::Command::new(&process.program);
    command
        .args(&process.args)
        .env_clear()
        .envs(&process.env)
        .current_dir(process.dir.as_deref().unwrap_or(scratch.path()))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    pass_as_fd_3(&mut command, theirs);
    let mut child = command
        .spawn()
        .map_err(|err| TaskError::fatal(format!("cannot start {}: {err}", process.program)))?;
    // The command still holds the program's end of the socket. Dropping it
    // means the channel ends as soon as the program does.
    drop(command);

    // The output is read all along, so a program that writes a lot never
    // blocks on a full pipe.
    let stdout = child.stdout.take().expect("stdout is piped");
    let stderr = child.stderr.take().expect("stderr is piped");
    let readers = [
        tokio::spawn(log_lines(stdout, ctx.logger())),
        tokio::spawn(log_lines(stderr, ctx.logger())),
    ];
    let result = talk(ours, &ctx).await;
    if result.is_err() {
        // The attempt is over, whatever the program meant to do next.
        let _ = child.start_kill();
    }
    let status = child.wait().await?;
    // The last lines are logged before the attempt ends. A program that left
    // something running in the background with its output open would keep
    // the readers going, so they get a moment and no more.
    let _ = tokio::time::timeout(OUTPUT_GRACE, wait_for_all(readers)).await;
    match result? {
        Some(value) if status.success() => Ok(value),
        Some(_) => Err(TaskError::msg(format!(
            "{} sent its output but then exited with {status}",
            process.program
        ))),
        None if status.success() => Err(TaskError::msg(format!(
            "{} exited without sending an output",
            process.program
        ))),
        None => Err(TaskError::msg(format!(
            "{} exited with {status}",
            process.program
        ))),
    }
}

/// Opens the channel and runs the attempt over it: `start` out, then log
/// lines until `output` or `error`. `None` means the program closed the
/// channel without a result, which the exit status then explains.
#[cfg(unix)]
async fn talk(
    socket: std::os::unix::net::UnixStream,
    ctx: &TaskCtx,
) -> Result<Option<Value>, TaskError> {
    socket.set_nonblocking(true)?;
    let socket = tokio::net::UnixStream::from_std(socket)?;
    let token = channel::new_token();
    let mut channel = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        channel::accept(socket, &ctx.run_key, &token),
    )
    .await
    .map_err(|_| TaskError::fatal(format!("handshake: no answer within {HANDSHAKE_TIMEOUT:?}")))?
    .map_err(|err| TaskError::fatal(format!("handshake: {err}")))?;

    let secrets = ctx
        .secrets
        .iter()
        .map(|(name, secret)| (name.clone(), secret.expose().to_string()))
        .collect();
    let start = Message::Start {
        run_id: ctx.run_id.clone(),
        task: ctx.task.clone(),
        attempt: ctx.attempt,
        params: (*ctx.params).clone(),
        inputs: ctx.inputs.clone(),
        failures: ctx.failures.clone(),
        secrets,
    };
    // A program may end without reading what it does not need, so a failed
    // send is left for the exit status to explain.
    if channel.send(&start).await.is_err() {
        return Ok(None);
    }
    drop(start);
    loop {
        match channel
            .recv()
            .await
            .map_err(|err| TaskError::msg(format!("channel: {err}")))?
        {
            None => return Ok(None),
            Some(Message::Log { line }) => ctx.log(line),
            Some(Message::Output { value }) => return Ok(Some(value)),
            Some(Message::Error { message }) => return Err(TaskError::msg(message)),
            Some(Message::Start { .. }) => {
                return Err(TaskError::msg("channel: the program sent a start message"));
            }
        }
    }
}

#[cfg(unix)]
async fn wait_for_all(readers: [tokio::task::JoinHandle<()>; 2]) {
    for reader in readers {
        let _ = reader.await;
    }
}

/// Sends every line of `stream` to the log until it ends.
#[cfg(unix)]
async fn log_lines<R: AsyncRead + Unpin>(stream: R, logger: Logger) {
    let mut lines = BufReader::new(stream).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        logger.log(line);
    }
}

/// Makes the program find `socket` as file descriptor 3.
#[cfg(unix)]
fn pass_as_fd_3(command: &mut tokio::process::Command, socket: std::os::unix::net::UnixStream) {
    use command_fds::{CommandFdExt, FdMapping};

    command
        .fd_mappings(vec![FdMapping {
            parent_fd: socket.into(),
            child_fd: 3,
        }])
        .expect("only descriptor 3 is mapped, so mappings cannot collide");
}
