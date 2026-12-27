//! Tasks whose body is a command of the shell, written as in a terminal. Unlike a
//! `process` task the command knows nothing about vetflow. It has the environment and
//! the folder of the flow, and what it prints is the output.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Stdio;

use serde_json::{Value, json};
use tokio::io::{AsyncRead, BufReader};

use crate::process::next_line;
use crate::{Logger, Task, TaskCtx, TaskError};

/// How much of the last line of stderr goes into the reason of a failure.
const REASON_CHARS: usize = 500;

/// The command a [`Task::shell`] runs.
///
/// ```no_run
/// use vetflow_core::{Shell, Task};
///
/// let backup = Task::shell("backup", "pg_dump shop | gzip > shop.gz");
/// let report = Task::shell("report", Shell::new(r#"python report.py --day "$day""#).reads(["day"]));
/// ```
#[derive(Debug, Clone, serde::Serialize)]
pub struct Shell {
    command: String,
    reads: Vec<String>,
    env: BTreeMap<String, String>,
    dir: Option<PathBuf>,
}

impl Shell {
    pub fn new(command: impl Into<String>) -> Self {
        Self {
            command: command.into(),
            reads: Vec::new(),
            env: BTreeMap::new(),
            dir: None,
        }
    }

    /// Gives the command the output of these earlier tasks, or these run parameters,
    /// each in an environment variable with its name. Text goes as it is, `null`
    /// leaves the variable unset and anything else goes as JSON. The task still says
    /// which tasks it runs after.
    pub fn reads<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.reads.extend(names.into_iter().map(Into::into));
        self
    }

    /// Sets a variable besides those the command inherits. It is no place for a secret.
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(name.into(), value.into());
        self
    }

    /// Runs the command in this folder instead of the current one.
    pub fn dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.dir = Some(dir.into());
        self
    }
}

impl<S: Into<String>> From<S> for Shell {
    fn from(command: S) -> Self {
        Shell::new(command)
    }
}

impl Task {
    /// A task that runs a command with `sh -e -c`, or with `cmd /C` on Windows. What
    /// it prints, without the line breaks at the end, is the output as text. An exit
    /// status other than 0 fails the attempt. The command is part of the task's
    /// version.
    /// Limit: the output is kept in memory until the command ends. A command that
    /// prints gigabytes should write them to a file and print its path.
    pub fn shell(name: impl Into<String>, shell: impl Into<Shell>) -> Self {
        let shell = shell.into();
        let version = blake3::hash(json!(shell).to_string().as_bytes())
            .to_hex()
            .to_string();
        Task::new(name, move |ctx| {
            let shell = shell.clone();
            async move { run(&shell, ctx).await }
        })
        .version(version)
    }
}

async fn run(shell: &Shell, ctx: TaskCtx) -> Result<Value, TaskError> {
    if !ctx.secrets.is_empty() {
        return Err(TaskError::fatal(
            "a shell command cannot receive secrets, since other programs can read its \
             environment. Use a process task",
        ));
    }
    let mut command = interpreter(&shell.command);
    command
        .envs(&shell.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for name in &shell.reads {
        match variable(name, &ctx)? {
            Some(value) => command.env(name, value),
            // One that the flow happens to have must not pass for the value.
            None => command.env_remove(name),
        };
    }
    if let Some(dir) = &shell.dir {
        command.current_dir(dir);
    }
    let mut child = command.spawn().map_err(cannot_start)?;
    #[cfg(unix)]
    let group = KilledOnDrop::group_of(&child);

    let stdout = child.stdout.take().expect("stdout is piped");
    let stderr = child.stderr.take().expect("stderr is piped");
    // Both end when nothing holds them any more, so no output is lost.
    let (output, last_error) = tokio::try_join!(
        read_output(stdout, ctx.logger()),
        read_errors(stderr, ctx.logger()),
    )?;
    let status = child.wait().await?;
    #[cfg(unix)]
    group.disarm();
    if status.success() {
        return Ok(Value::String(output));
    }
    let status = match status.code() {
        Some(code) => format!("exit status {code}"),
        None => status.to_string(),
    };
    Err(TaskError::msg(if last_error.is_empty() {
        format!("the command ended with {status}")
    } else {
        format!("the command ended with {status}: {last_error}")
    }))
}

#[cfg(unix)]
fn interpreter(command: &str) -> tokio::process::Command {
    let mut sh = tokio::process::Command::new("sh");
    // A group of its own, to stop with the shell the programs it started.
    sh.args(["-e", "-c", command]).process_group(0);
    sh
}

/// Limit: a timeout or a cancel stops `cmd` but not the programs it started, which
/// would need a job object.
#[cfg(windows)]
fn interpreter(command: &str) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new("cmd");
    // With /S it takes off the outer quotes and leaves the rest as it is written.
    cmd.args(["/D", "/S", "/C"])
        .raw_arg(format!("\"{command}\""));
    cmd
}

/// What the variable `name` holds, or `None` to leave it unset.
fn variable(name: &str, ctx: &TaskCtx) -> Result<Option<String>, TaskError> {
    let mut chars = name.chars();
    let starts_well = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    if !starts_well || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(TaskError::fatal(format!(
            "the command reads `{name}`, which cannot be the name of a variable"
        )));
    }
    let value = ctx.inputs.get(name).or_else(|| ctx.params.get(name));
    match value {
        None => Err(TaskError::fatal(format!(
            "the command reads `{name}`, which is neither a task it runs after nor a \
             run parameter"
        ))),
        Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(other) => Ok(Some(other.to_string())),
    }
}

fn cannot_start(err: std::io::Error) -> TaskError {
    TaskError::fatal(match err.kind() {
        std::io::ErrorKind::ArgumentListTooLong => {
            "what the command reads does not fit in its environment. Write it to a file \
             in the earlier task and return the path"
                .to_owned()
        }
        _ => format!("cannot start the shell: {err}"),
    })
}

/// Logs what the command prints and returns it whole.
async fn read_output(stream: impl AsyncRead + Unpin, logger: Logger) -> std::io::Result<String> {
    let mut stream = BufReader::new(stream);
    let (mut output, mut raw) = (Vec::new(), Vec::new());
    while let Some(line) = next_line(&mut stream, &mut raw).await? {
        logger.log(line);
        output.extend_from_slice(&raw);
    }
    let output = String::from_utf8_lossy(&output);
    Ok(output.trim_end_matches(['\r', '\n']).to_owned())
}

/// Logs what the command writes to stderr and returns the last line with text.
async fn read_errors(stream: impl AsyncRead + Unpin, logger: Logger) -> std::io::Result<String> {
    let mut stream = BufReader::new(stream);
    let (mut last, mut raw) = (String::new(), Vec::new());
    while let Some(line) = next_line(&mut stream, &mut raw).await? {
        if !line.trim().is_empty() {
            last = line.trim().chars().take(REASON_CHARS).collect();
        }
        logger.log(line);
    }
    Ok(last)
}

/// Kills the shell and the programs it started when the attempt is dropped, which is
/// how a timeout, a cancel and the end of the engine stop it.
#[cfg(unix)]
struct KilledOnDrop(Option<rustix::process::Pid>);

#[cfg(unix)]
impl KilledOnDrop {
    fn group_of(child: &tokio::process::Child) -> Self {
        let id = child.id().and_then(|id| i32::try_from(id).ok());
        Self(id.and_then(rustix::process::Pid::from_raw))
    }

    /// Once the shell has ended, what it left in the background goes on.
    fn disarm(mut self) {
        self.0 = None;
    }
}

#[cfg(unix)]
impl Drop for KilledOnDrop {
    fn drop(&mut self) {
        if let Some(group) = self.0 {
            let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
        }
    }
}
