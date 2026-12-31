//! The `process` runner: a task whose body is another program. It starts with
//! an empty environment, in a temporary folder, with the runner channel on file
//! descriptor 3 and stdin closed. Windows has no such descriptors, so there the
//! channel is its stdin, a named pipe that nobody else can open.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, BufReader};

use crate::channel::{self, Message};
use crate::{Logger, OpenStep, Step, Usage};
use crate::{Task, TaskCtx, TaskError};

/// How long the program has to complete the handshake once it starts.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the last output lines may take to arrive after the program ends.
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
    // Left out when unset, so that the version of the task stays the same.
    #[serde(skip_serializing_if = "Option::is_none")]
    allow: Option<Allow>,
}

/// What a program may reach besides its own temporary folder and the programs
/// and libraries of the system. See [`Process::allow`].
///
/// ```no_run
/// use vetflow_core::{Allow, Process};
///
/// let resize = Process::new("/srv/app/resize")
///     .dir("/srv/app")
///     .allow(Allow::new().read("photos").write("thumbnails"));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct Allow {
    pub(crate) read: Vec<PathBuf>,
    pub(crate) write: Vec<PathBuf>,
    pub(crate) network: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) hosts: Vec<String>,
}

impl Allow {
    pub fn new() -> Self {
        Self::default()
    }

    /// Lets the program read and run this file, or everything in this folder.
    /// A relative path starts at the folder the program runs in.
    pub fn read(mut self, path: impl Into<PathBuf>) -> Self {
        self.read.push(path.into());
        self
    }

    /// Lets the program read and change this file, or everything in this
    /// folder. It has to exist before the task starts.
    pub fn write(mut self, path: impl Into<PathBuf>) -> Self {
        self.write.push(path.into());
        self
    }

    /// Lets the program open https connections to `host`, written with its
    /// port as in `api.example.com:443`. They go through a proxy that the
    /// program finds in `HTTPS_PROXY`, and one that ignores it connects to
    /// nothing. Calling it again adds another host.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.hosts.push(host.into());
        self
    }

    /// Lets the program connect to any host, and to this machine, whatever
    /// the list of [`Allow::host`] says.
    pub fn network(mut self) -> Self {
        self.network = true;
        self
    }

    /// Why one of the hosts cannot be on the list, if one cannot.
    #[cfg(any(target_os = "linux", feature = "wasm"))]
    pub(crate) fn unfit_host(&self) -> Option<String> {
        let fits = |host: &&String| {
            host.rsplit_once(':')
                .is_some_and(|(name, port)| !name.is_empty() && port.parse::<u16>().is_ok())
        };
        let host = self.hosts.iter().find(|host| !fits(host))?;
        Some(format!(
            "`{host}` is not a host with its port, such as example.com:443"
        ))
    }
}

impl Process {
    pub fn new(program: impl Into<String>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            dir: None,
            allow: None,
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

    /// Denies the program, and those it starts, the files and the network
    /// that `allow` does not list. Without this it can reach whatever the
    /// user can. It needs Linux 6.2 or later, and where it cannot be enforced
    /// the task fails without starting the program.
    pub fn allow(mut self, allow: Allow) -> Self {
        self.allow = Some(allow);
        self
    }
}

impl Task {
    /// A task that runs `process`. The command is part of the task's version.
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

async fn run(process: &Process, ctx: TaskCtx) -> Result<Value, TaskError> {
    use std::process::Stdio;

    // Kept until the attempt ends, then deleted with what the program left.
    let scratch = tempfile::Builder::new().prefix("vetflow-task-").tempdir()?;
    let dir = process.dir.as_deref().unwrap_or(scratch.path());
    let mut command = tokio::process::Command::new(&process.program);
    command
        .args(&process.args)
        .env_clear()
        .envs(&process.env)
        .current_dir(dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(windows)]
    if let (false, Some(root)) = (
        process.env.contains_key("SystemRoot"),
        std::env::var_os("SystemRoot"),
    ) {
        // Without it Windows cannot load the libraries that nearly every program needs.
        command.env("SystemRoot", root);
    }
    let ours = open_channel(&mut command).await?;
    if process.allow.is_some() && !process.env.contains_key("TMPDIR") {
        command.env("TMPDIR", scratch.path());
    }
    // Dropping it when the attempt ends closes the connections it has open.
    let mut _egress = None;
    let spawned = match &process.allow {
        Some(allow) => {
            let limited = Limited {
                program: &process.program,
                allow,
                dir,
                scratch: scratch.path(),
            };
            let (spawned, egress) = limited.spawn(&mut command, ctx.logger()).await?;
            _egress = egress;
            spawned
        }
        None => command.spawn(),
    };
    let mut child = spawned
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
        let _ = child.start_kill();
    }
    let status = child.wait().await?;
    // The readers get a moment for the last lines and no more, since a program
    // that left a background child with its output open would keep them going.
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

/// A program to start with no more access than `allow` gives.
struct Limited<'a> {
    program: &'a str,
    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    allow: &'a Allow,
    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    dir: &'a Path,
    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    scratch: &'a Path,
}

/// What lets a program reach the hosts on its list and no others.
#[cfg(target_os = "linux")]
type Egress = (crate::proxy::Proxy, crate::divert::Diverted);
#[cfg(not(target_os = "linux"))]
type Egress = ();

type Spawned = (std::io::Result<tokio::process::Child>, Option<Egress>);

#[cfg(target_os = "linux")]
impl Limited<'_> {
    async fn spawn(
        &self,
        command: &mut tokio::process::Command,
        logger: Logger,
    ) -> Result<Spawned, TaskError> {
        let Allow { hosts, network, .. } = self.allow;
        if let Some(why) = self.allow.unfit_host() {
            return Err(self.cannot(&why));
        }
        if hosts.is_empty() || *network {
            let (child, _) = self.spawn_from_a_limited_thread(command)?;
            return Ok((child, None));
        }
        let proxy = crate::proxy::Proxy::start(hosts, logger).await?;
        let url = format!("http://{}", proxy.address);
        // Node looks at the proxy only when told to.
        command
            .env("HTTPS_PROXY", &url)
            .env("https_proxy", &url)
            .env("NODE_USE_ENV_PROXY", "1");
        let (child, connects) = self.spawn_from_a_limited_thread(command)?;
        let connects = connects.expect("a list of hosts stops the program at each connect");
        let diverted = crate::divert::divert(connects, proxy.address)?;
        Ok((child, Some((proxy, diverted))))
    }

    /// The limits go on a thread that only lives for this, since what it
    /// starts inherits them and nothing can lift them afterwards.
    fn spawn_from_a_limited_thread(
        &self,
        command: &mut tokio::process::Command,
    ) -> Result<LimitedChild, TaskError> {
        let runtime = tokio::runtime::Handle::current();
        std::thread::scope(|scope| {
            let limited = scope.spawn(|| {
                let _runtime = runtime.enter();
                let connects = crate::sandbox::limit_this_thread(
                    self.program,
                    self.allow,
                    self.dir,
                    self.scratch,
                )?;
                Ok((command.spawn(), connects))
            });
            limited.join().expect("limiting a thread does not panic")
        })
        .map_err(|why: String| self.cannot(&why))
    }
}

/// The program, and where its calls to `connect` are announced if it has a
/// list of hosts.
#[cfg(target_os = "linux")]
type LimitedChild = (
    std::io::Result<tokio::process::Child>,
    Option<std::os::fd::OwnedFd>,
);

#[cfg(not(target_os = "linux"))]
impl Limited<'_> {
    async fn spawn(
        &self,
        _: &mut tokio::process::Command,
        _: Logger,
    ) -> Result<Spawned, TaskError> {
        Err(self.cannot("only Linux can enforce what a program is allowed"))
    }
}

impl Limited<'_> {
    fn cannot(&self, why: &str) -> TaskError {
        TaskError::fatal(format!("cannot limit {}: {why}", self.program))
    }
}

/// Runs the attempt over the channel. `None` means the program closed it
/// without a result, which the exit status then explains.
async fn talk(
    socket: impl AsyncRead + AsyncWrite + Unpin,
    ctx: &TaskCtx,
) -> Result<Option<Value>, TaskError> {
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
    // A program may end without reading what it is sent, so a failed send is
    // left for the exit status to explain, here and below.
    if channel.send(&start).await.is_err() {
        return Ok(None);
    }
    drop(start);
    // The step whose call the program is making.
    let mut open: Option<OpenStep> = None;
    loop {
        match channel
            .recv()
            .await
            .map_err(|err| TaskError::msg(format!("channel: {err}")))?
        {
            None => return Ok(None),
            Some(Message::Log { line }) => ctx.log(line),
            Some(Message::Output { value }) => return Ok(Some(value)),
            Some(Message::Error {
                message,
                fatal: true,
                ..
            }) => return Err(TaskError::fatal(message)),
            Some(Message::Error {
                message,
                retry_after,
                ..
            }) => {
                // One that is no time at all is as if it said nothing.
                let delay = retry_after.and_then(|s| Duration::try_from_secs_f64(s).ok());
                return Err(match delay {
                    Some(delay) => TaskError::retry_after(message, delay),
                    None => TaskError::msg(message),
                });
            }
            Some(Message::Step { name, request }) => {
                if open.is_some() {
                    return Err(TaskError::msg(format!(
                        "channel: the program began step `{name}` inside another"
                    )));
                }
                let reply = match ctx.journal.begin(&name, request)? {
                    Step::Recorded(answer) => Message::Recorded { answer },
                    Step::New(step) => {
                        open = Some(step);
                        Message::Call
                    }
                };
                if channel.send(&reply).await.is_err() {
                    return Ok(None);
                }
            }
            Some(Message::Called { answer, usage }) => {
                let answer = ended(&mut open, usage)?.succeed(answer).await?;
                let reply = Message::Recorded { answer };
                if channel.send(&reply).await.is_err() {
                    return Ok(None);
                }
            }
            Some(Message::CallFailed { error, usage }) => {
                ended(&mut open, usage)?.fail(&error).await?;
            }
            Some(message @ (Message::Start { .. } | Message::Call | Message::Recorded { .. })) => {
                return Err(TaskError::msg(format!(
                    "channel: the program sent {message:?}, which only the engine sends"
                )));
            }
        }
    }
}

/// The step the program was making a call for, with what the call used.
fn ended(open: &mut Option<OpenStep>, usage: Option<Usage>) -> Result<OpenStep, TaskError> {
    let step = open
        .take()
        .ok_or_else(|| TaskError::msg("channel: the program answered a call it did not begin"))?;
    if let Some(usage) = usage {
        step.ctx().record_usage(usage);
    }
    Ok(step)
}

async fn wait_for_all(readers: [tokio::task::JoinHandle<()>; 2]) {
    for reader in readers {
        let _ = reader.await;
    }
}

async fn log_lines<R: AsyncRead + Unpin>(stream: R, logger: Logger) {
    let mut stream = BufReader::new(stream);
    let mut raw = Vec::new();
    while let Ok(Some(line)) = next_line(&mut stream, &mut raw).await {
        logger.log(line);
    }
}

/// The next line of what a program writes, or `None` at the end. `raw` receives its
/// bytes with the line break. What is not UTF-8 is replaced in the line, since a
/// program may write in any encoding.
pub(crate) async fn next_line(
    stream: &mut (impl AsyncBufRead + Unpin),
    raw: &mut Vec<u8>,
) -> std::io::Result<Option<String>> {
    raw.clear();
    if stream.read_until(b'\n', raw).await? == 0 {
        return Ok(None);
    }
    let line = raw.strip_suffix(b"\n").unwrap_or(raw);
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    Ok(Some(String::from_utf8_lossy(line).into_owned()))
}

/// Opens the channel, with one end for the program that `command` will start, which
/// finds it as file descriptor 3.
#[cfg(unix)]
async fn open_channel(
    command: &mut tokio::process::Command,
) -> std::io::Result<tokio::net::UnixStream> {
    use command_fds::{CommandFdExt, FdMapping};

    let (ours, theirs) = std::os::unix::net::UnixStream::pair()?;
    let channel = FdMapping {
        parent_fd: theirs.into(),
        child_fd: 3,
    };
    let mappings = std::iter::once(channel)
        .chain(crate::alive::inherited())
        .collect();
    command
        .stdin(std::process::Stdio::null())
        .fd_mappings(mappings)
        .expect("each descriptor is mapped once");
    ours.set_nonblocking(true)?;
    tokio::net::UnixStream::from_std(ours)
}

/// Opens the channel, with one end for the program that `command` will start, which
/// finds it as its stdin. Both ends are taken here, before anything goes through, so
/// nobody else can get in.
#[cfg(windows)]
async fn open_channel(
    command: &mut tokio::process::Command,
) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeServer> {
    use std::os::windows::fs::OpenOptionsExt;

    // The program reads and writes at the same time, which needs FILE_FLAG_OVERLAPPED.
    const OVERLAPPED: u32 = 0x4000_0000;
    let name = channel::to_hex(&channel::new_token());
    let name = format!(r"\\.\pipe\vetflow-{name}");
    let ours = tokio::net::windows::named_pipe::ServerOptions::new()
        .first_pipe_instance(true)
        .max_instances(1)
        .create(&name)?;
    let theirs = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(OVERLAPPED)
        .open(&name)?;
    ours.connect().await?;
    command.stdin(std::process::Stdio::from(theirs));
    Ok(ours)
}
