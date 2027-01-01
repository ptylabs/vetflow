//! The runner channel between the engine and a task in another process. The
//! handshake is described in `docs/security.md`. On the wire, the engine first
//! sends a plain JSON bootstrap,
//! `{"protocol": "vetflow-runner", "public_key": "<hex>", "token": "<hex>"}`.
//! The task opens a Noise `IK` handshake whose first message carries `hello`,
//! and the engine answers `welcome` or closes the socket. After that every
//! [`Message`] is JSON, encrypted and authenticated.
//!
//! Every frame is a 2-byte big-endian length and that many bytes. A message
//! longer than one frame is split, and the first plaintext byte of each frame
//! says whether more follows.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Instant;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use snow::params::NoiseParams;
use snow::{Builder, HandshakeState, TransportState};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zeroize::{Zeroize, Zeroizing};

use crate::flow::Retry;
use crate::journal::StepCtx;
use crate::{TaskError, Usage};

/// The protocol versions this build speaks, oldest first.
pub const PROTOCOL_VERSIONS: &[u32] = &[2];

const NOISE: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";
const BOOTSTRAP: &str = "vetflow-runner";
/// The most a Noise frame can hold, and the room its tag takes.
pub(crate) const MAX_FRAME: usize = 65535;
const TAG: usize = 16;
const CHUNK: usize = MAX_FRAME - TAG - 1;
/// Limit: one message may be up to 64 MiB, so a broken peer cannot make the
/// other side buffer without end. Bigger data travels as a file path.
const MAX_MESSAGE: usize = 64 * 1024 * 1024;

/// Why two ends of a channel could not talk.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ChannelError {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("noise: {0}")]
    Noise(String),
    #[error("invalid message: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Refused(String),
}

/// Only for this crate, so it is no part of what vetflow promises.
#[doc(hidden)]
impl From<snow::Error> for ChannelError {
    fn from(err: snow::Error) -> Self {
        Self::Noise(err.to_string())
    }
}

/// What travels once the handshake is done.
#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Message {
    /// Engine to task: everything the attempt needs.
    Start {
        run_id: String,
        task: String,
        attempt: u32,
        params: Value,
        inputs: BTreeMap<String, Value>,
        failures: BTreeMap<String, String>,
        /// Secret values by name. They only ever travel encrypted.
        secrets: BTreeMap<String, String>,
    },
    /// Task to engine: a line for the attempt's log.
    Log { line: String },
    /// Task to engine: it reached this step, see [`Channel::step`]. The engine
    /// answers `recorded` or `call`. One step at a time.
    Step { name: String, request: Value },
    /// Engine to task: no earlier attempt made this call, so make it.
    Call,
    /// Task to engine: the answer to the call. The engine stores it and then
    /// sends it back as `recorded`.
    Called { answer: Value, usage: Option<Usage> },
    /// Task to engine: the call failed. The engine stores why and says nothing.
    CallFailed { error: String, usage: Option<Usage> },
    /// Engine to task: the stored answer of the step.
    Recorded { answer: Value },
    /// Task to engine: the result, as the last message.
    Output { value: Value },
    /// Task to engine: the attempt failed, as the last message.
    #[non_exhaustive]
    Error {
        message: String,
        /// Another attempt would fail too, so there is none.
        #[serde(default)]
        fatal: bool,
        /// How many seconds to wait before the next one.
        #[serde(default)]
        retry_after: Option<f64>,
    },
}

impl From<TaskError> for Message {
    fn from(err: TaskError) -> Self {
        Self::Error {
            message: err.to_string(),
            fatal: err.retry == Retry::Never,
            retry_after: match err.retry {
                Retry::After(delay) => Some(delay.as_secs_f64()),
                _ => None,
            },
        }
    }
}

/// Never prints the content, since a `start` message holds secrets.
impl fmt::Debug for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            Self::Start { .. } => "start",
            Self::Log { .. } => "log",
            Self::Step { .. } => "step",
            Self::Call => "call",
            Self::Called { .. } => "called",
            Self::CallFailed { .. } => "call_failed",
            Self::Recorded { .. } => "recorded",
            Self::Output { .. } => "output",
            Self::Error { .. } => "error",
        };
        write!(f, "Message({kind})")
    }
}

#[derive(Serialize, Deserialize)]
struct Bootstrap {
    protocol: String,
    public_key: String,
    token: String,
}

#[derive(Serialize, Deserialize)]
struct Hello {
    token: String,
    versions: Vec<u32>,
    runner: String,
}

#[derive(Serialize, Deserialize)]
struct Welcome {
    version: u32,
}

/// The key pair of a run, made when the run starts executing and dropped
/// with it. The private half is zeroed on drop.
pub(crate) struct RunKey {
    private: Vec<u8>,
    public: Vec<u8>,
}

impl RunKey {
    pub(crate) fn generate() -> Self {
        let keypair = Builder::new(params())
            .generate_keypair()
            .expect("the default resolver generates X25519 keys");
        Self {
            private: keypair.private,
            public: keypair.public,
        }
    }
}

impl Drop for RunKey {
    fn drop(&mut self) {
        self.private.zeroize();
    }
}

/// A one-time token for one attempt.
pub(crate) fn new_token() -> [u8; 32] {
    let mut token = [0; 32];
    getrandom::fill(&mut token).expect("the system has a source of randomness");
    token
}

pub(crate) fn params() -> NoiseParams {
    NOISE.parse().expect("a valid Noise pattern")
}

/// An open channel with the engine, which a program that runs as a task answers through.
pub struct Channel<S> {
    stream: S,
    noise: TransportState,
    /// The protocol version both sides agreed on.
    pub version: u32,
    /// What has arrived and is not a whole frame yet, and the frames of a message
    /// that is not whole yet, so that a `recv` that is dropped loses nothing.
    arrived: Vec<u8>,
    message: Zeroizing<Vec<u8>>,
    /// When the last bytes arrived, also those of a message that is not whole yet.
    pub(crate) heard_at: Instant,
}

impl<S> Channel<S> {
    pub(crate) fn new(stream: S, noise: TransportState, version: u32) -> Self {
        Self {
            stream,
            noise,
            version,
            arrived: Vec::new(),
            message: Zeroizing::default(),
            heard_at: Instant::now(),
        }
    }
}

/// The engine side. Accepts only a task that presents `token` and speaks a
/// known version. The caller puts a time limit on it.
pub(crate) async fn accept<S>(
    mut stream: S,
    key: &RunKey,
    token: &[u8; 32],
) -> Result<Channel<S>, ChannelError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let bootstrap = Bootstrap {
        protocol: BOOTSTRAP.into(),
        public_key: to_hex(&key.public),
        token: to_hex(token),
    };
    let early_exit = || refused("the task closed the channel before saying hello");
    write_frame(&mut stream, &serde_json::to_vec(&bootstrap)?)
        .await
        .map_err(|err| {
            if closed(&err) {
                early_exit()
            } else {
                err.into()
            }
        })?;

    let mut noise = Builder::new(params())
        .local_private_key(&key.private)?
        .build_responder()?;
    let frame = read_frame(&mut stream).await?.ok_or_else(early_exit)?;
    let hello: Hello = serde_json::from_slice(&read_handshake(&mut noise, &frame)?)?;
    // The token is compared in constant time, as `blake3::Hash` does.
    let given = from_hex(&hello.token).unwrap_or_default();
    let matches = <[u8; 32]>::try_from(given.as_slice())
        .is_ok_and(|given| blake3::Hash::from_bytes(given) == blake3::Hash::from_bytes(*token));
    if !matches {
        return Err(refused("the token is not the one of this attempt"));
    }
    let version = PROTOCOL_VERSIONS
        .iter()
        .rev()
        .find(|v| hello.versions.contains(v))
        .copied()
        .ok_or_else(|| {
            refused(&format!(
                "no common protocol version, the task speaks {:?} and the engine {PROTOCOL_VERSIONS:?}",
                hello.versions
            ))
        })?;

    let welcome = serde_json::to_vec(&Welcome { version })?;
    let mut buf = vec![0; MAX_FRAME];
    let len = noise.write_message(&welcome, &mut buf)?;
    write_frame(&mut stream, &buf[..len]).await?;
    Ok(Channel::new(stream, noise.into_transport_mode()?, version))
}

/// The task side: reads the bootstrap and opens the channel to the engine.
/// A program that runs as a `process` task calls it on file descriptor 3.
pub async fn connect<S>(mut stream: S, runner: &str) -> Result<Channel<S>, ChannelError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let frame = read_frame(&mut stream)
        .await?
        .ok_or_else(|| refused("no bootstrap from the engine"))?;
    let bootstrap: Bootstrap = serde_json::from_slice(&frame)?;
    if bootstrap.protocol != BOOTSTRAP {
        return Err(refused("this is not a vetflow runner channel"));
    }
    let engine_key =
        from_hex(&bootstrap.public_key).ok_or_else(|| refused("the engine key is not hex"))?;
    hello_and_welcome(
        stream,
        &engine_key,
        &bootstrap.token,
        PROTOCOL_VERSIONS,
        runner,
    )
    .await
}

/// What a program that vetflow started has to talk to it.
#[cfg(unix)]
pub type Inherited = tokio::net::UnixStream;
#[cfg(windows)]
pub type Inherited = tokio::net::windows::named_pipe::NamedPipeClient;

/// Opens the channel from inside a program that vetflow started as a `process` task.
/// It is the socket that the program inherited as file descriptor 3 or, on Windows,
/// the pipe it has as stdin. Call it once, at the start of the program, before it opens
/// any file.
pub async fn connect_inherited(runner: &str) -> Result<Channel<Inherited>, ChannelError> {
    use std::sync::atomic::{AtomicBool, Ordering};

    static TAKEN: AtomicBool = AtomicBool::new(false);
    if !may_be_inherited() {
        return Err(refused(
            "there is no channel here, this program was not started by vetflow",
        ));
    }
    if TAKEN.swap(true, Ordering::SeqCst) {
        return Err(refused("the channel was already taken"));
    }
    connect(take_inherited()?, runner).await
}

/// `/dev/fd/3` exists exactly while descriptor 3 is open, on Linux as a link and on
/// macOS as a device.
#[cfg(unix)]
fn may_be_inherited() -> bool {
    std::fs::symlink_metadata("/dev/fd/3").is_ok()
}

#[cfg(windows)]
fn may_be_inherited() -> bool {
    use std::io::IsTerminal;

    !std::io::stdin().is_terminal()
}

#[cfg(unix)]
fn take_inherited() -> std::io::Result<Inherited> {
    use std::os::fd::{FromRawFd, OwnedFd};

    // SAFETY: descriptor 3 is open, as checked before, and it is the socket
    // vetflow handed to this program for the channel. The flag makes sure
    // only one owner ever takes it, so it is closed once.
    #[allow(unsafe_code)]
    let fd = unsafe { OwnedFd::from_raw_fd(3) };
    let socket = std::os::unix::net::UnixStream::from(fd);
    socket.set_nonblocking(true)?;
    tokio::net::UnixStream::from_std(socket)
}

#[cfg(windows)]
fn take_inherited() -> std::io::Result<Inherited> {
    use std::os::windows::io::{AsHandle, IntoRawHandle};

    let pipe = std::io::stdin().as_handle().try_clone_to_owned()?;
    // SAFETY: the handle is a copy that was just made, so this is its only owner.
    #[allow(unsafe_code)]
    unsafe {
        Inherited::from_raw_handle(pipe.into_raw_handle())
    }
}

/// The handshake itself, separate from the bootstrap so that tests can send
/// a wrong key, token or version.
async fn hello_and_welcome<S>(
    mut stream: S,
    engine_key: &[u8],
    token: &str,
    versions: &[u32],
    runner: &str,
) -> Result<Channel<S>, ChannelError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // The task has no identity of its own, its token is what proves it.
    let own = Builder::new(params()).generate_keypair()?;
    let mut noise = Builder::new(params())
        .local_private_key(&own.private)?
        .remote_public_key(engine_key)?
        .build_initiator()?;
    let hello = serde_json::to_vec(&Hello {
        token: token.into(),
        versions: versions.to_vec(),
        runner: runner.into(),
    })?;
    let mut buf = vec![0; MAX_FRAME];
    let len = noise.write_message(&hello, &mut buf)?;
    write_frame(&mut stream, &buf[..len]).await?;

    let frame = read_frame(&mut stream)
        .await?
        .ok_or_else(|| refused("the engine refused the handshake"))?;
    let welcome: Welcome = serde_json::from_slice(&read_handshake(&mut noise, &frame)?)?;
    if !versions.contains(&welcome.version) {
        return Err(refused(
            "the engine chose a version this task does not speak",
        ));
    }
    let noise = noise.into_transport_mode()?;
    Ok(Channel::new(stream, noise, welcome.version))
}

pub(crate) fn read_handshake(
    noise: &mut HandshakeState,
    frame: &[u8],
) -> Result<Vec<u8>, ChannelError> {
    let mut payload = vec![0; MAX_FRAME];
    let len = noise
        .read_message(frame, &mut payload)
        .map_err(|_| refused("the handshake message does not decrypt, the keys do not match"))?;
    payload.truncate(len);
    Ok(payload)
}

impl<S: AsyncRead + AsyncWrite + Unpin> Channel<S> {
    /// Sends one message. Its plaintext is zeroed once encrypted, since it
    /// may hold secrets.
    pub async fn send(&mut self, message: &Message) -> Result<(), ChannelError> {
        self.send_json(message).await
    }

    pub(crate) async fn send_json(&mut self, message: &impl Serialize) -> Result<(), ChannelError> {
        let mut plain = serde_json::to_vec(message)?;
        let result = self.send_bytes(&plain).await;
        plain.zeroize();
        result
    }

    /// [`crate::TaskCtx::step`] for a program that speaks the channel itself.
    /// The engine keeps the answer, so a later attempt gets it without running
    /// `call`.
    /// Limit: one step at a time, since the channel carries one conversation.
    pub async fn step<T, R, F, Fut>(
        &mut self,
        name: &str,
        request: R,
        call: F,
    ) -> Result<T, TaskError>
    where
        T: Serialize + DeserializeOwned,
        R: Serialize,
        F: FnOnce(R, StepCtx) -> Fut,
        Fut: Future<Output = Result<T, TaskError>>,
    {
        self.send(&Message::Step {
            name: name.to_owned(),
            request: serde_json::to_value(&request)?,
        })
        .await?;
        let mut reply = self.recv().await?;
        if let Some(Message::Call) = reply {
            let ctx = StepCtx::default();
            let answer = match call(request, ctx.clone()).await {
                Ok(answer) => serde_json::to_value(answer)?,
                Err(err) => {
                    self.send(&Message::CallFailed {
                        error: err.to_string(),
                        usage: ctx.usage(),
                    })
                    .await?;
                    return Err(err);
                }
            };
            self.send(&Message::Called {
                answer,
                usage: ctx.usage(),
            })
            .await?;
            reply = self.recv().await?;
        }
        match reply {
            Some(Message::Recorded { answer }) => Ok(T::deserialize(answer)?),
            other => Err(TaskError::msg(format!(
                "the engine did not answer step `{name}`, it sent {other:?}"
            ))),
        }
    }

    async fn send_bytes(&mut self, plain: &[u8]) -> Result<(), ChannelError> {
        if plain.len() > MAX_MESSAGE {
            return Err(refused("the message is over 64 MiB"));
        }
        let mut frame = vec![0; MAX_FRAME];
        let mut chunk = Vec::with_capacity(CHUNK + 1);
        let mut parts = plain.chunks(CHUNK).peekable();
        // An empty message still needs one frame.
        if parts.peek().is_none() {
            let len = self.noise.write_message(&[1], &mut frame)?;
            return Ok(write_frame(&mut self.stream, &frame[..len]).await?);
        }
        while let Some(part) = parts.next() {
            chunk.clear();
            chunk.push(u8::from(parts.peek().is_none()));
            chunk.extend_from_slice(part);
            let len = self.noise.write_message(&chunk, &mut frame)?;
            write_frame(&mut self.stream, &frame[..len]).await?;
        }
        chunk.zeroize();
        Ok(())
    }

    /// Receives the next message, or `None` once the other side has closed
    /// the channel between messages. Dropping it before it ends loses nothing.
    pub async fn recv(&mut self) -> Result<Option<Message>, ChannelError> {
        self.recv_json().await
    }

    pub(crate) async fn recv_json<T: DeserializeOwned>(
        &mut self,
    ) -> Result<Option<T>, ChannelError> {
        while !self.read_arrived_frames()? {
            match self.stream.read_buf(&mut self.arrived).await {
                Ok(0) => {}
                Ok(_) => {
                    self.heard_at = Instant::now();
                    continue;
                }
                Err(err) if closed(&err) => {}
                Err(err) => return Err(err.into()),
            }
            if self.arrived.is_empty() && self.message.is_empty() {
                return Ok(None);
            }
            return Err(refused("the channel closed in the middle of a message"));
        }
        let message = std::mem::take(&mut self.message);
        Ok(Some(serde_json::from_slice(&message)?))
    }

    /// Decrypts the whole frames that have arrived up to the end of a message, and
    /// says whether there was one.
    fn read_arrived_frames(&mut self) -> Result<bool, ChannelError> {
        let mut read = 0;
        let mut whole = false;
        let mut plain = vec![0; MAX_FRAME];
        while !whole {
            let Some(frame) = first_frame(&self.arrived[read..]) else {
                break;
            };
            let len = self.noise.read_message(frame, &mut plain)?;
            read += 2 + frame.len();
            let (&last, part) = plain[..len]
                .split_first()
                .ok_or_else(|| refused("an empty frame"))?;
            if self.message.len() + part.len() > MAX_MESSAGE {
                return Err(refused("the message is over 64 MiB"));
            }
            self.message.extend_from_slice(part);
            whole = last == 1;
        }
        plain.zeroize();
        self.arrived.drain(..read);
        Ok(whole)
    }
}

/// The first frame in `bytes`, once all of it is there.
fn first_frame(bytes: &[u8]) -> Option<&[u8]> {
    let (len, rest) = bytes.split_first_chunk()?;
    rest.get(..usize::from(u16::from_be_bytes(*len)))
}

pub(crate) fn refused(why: &str) -> ChannelError {
    ChannelError::Refused(why.into())
}

pub(crate) async fn write_frame<S: AsyncWrite + Unpin>(
    stream: &mut S,
    frame: &[u8],
) -> std::io::Result<()> {
    let len = u16::try_from(frame.len()).expect("frames fit in 64 KiB");
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(frame).await?;
    stream.flush().await
}

/// The next frame, or `None` when the stream ends before one begins.
pub(crate) async fn read_frame<S: AsyncRead + Unpin>(
    stream: &mut S,
) -> std::io::Result<Option<Vec<u8>>> {
    let mut len = [0; 2];
    match stream.read_exact(&mut len).await {
        Ok(_) => {}
        Err(err) if closed(&err) => return Ok(None),
        Err(err) => return Err(err),
    }
    let mut frame = vec![0; usize::from(u16::from_be_bytes(len))];
    stream.read_exact(&mut frame).await?;
    Ok(Some(frame))
}

/// Whether an error only means the other side has gone. A socket reports
/// that as a reset or a broken pipe when data was left unread.
fn closed(err: &std::io::Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionReset, UnexpectedEof};
    matches!(err.kind(), UnexpectedEof | ConnectionReset | BrokenPipe)
}

pub(crate) fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub(crate) fn from_hex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    fn start() -> Message {
        Message::Start {
            run_id: "run".into(),
            task: "t".into(),
            attempt: 1,
            params: Value::Null,
            inputs: BTreeMap::new(),
            failures: BTreeMap::new(),
            secrets: BTreeMap::from([("key".into(), "sk-1".into())]),
        }
    }

    #[tokio::test]
    async fn a_task_with_the_token_gets_a_channel_both_ways() {
        let (engine_end, task_end) = duplex(1 << 16);
        let key = RunKey::generate();
        let token = new_token();
        let engine = tokio::spawn(async move {
            let mut channel = accept(engine_end, &key, &token).await.unwrap();
            channel.send(&start()).await.unwrap();
            let mut got = Vec::new();
            while let Some(message) = channel.recv().await.unwrap() {
                got.push(message);
            }
            got
        });
        let mut channel = connect(task_end, "process").await.unwrap();
        assert_eq!(channel.version, 2);
        let Some(Message::Start { secrets, .. }) = channel.recv().await.unwrap() else {
            panic!("expected start");
        };
        assert_eq!(secrets["key"], "sk-1");
        channel
            .send(&Message::Log { line: "hi".into() })
            .await
            .unwrap();
        let big = "x".repeat(200_000);
        channel
            .send(&Message::Output { value: json(&big) })
            .await
            .unwrap();
        drop(channel);
        let got = engine.await.unwrap();
        assert!(matches!(&got[0], Message::Log { line } if line == "hi"));
        assert!(matches!(&got[1], Message::Output { value } if *value == json(&big)));
    }

    fn json(text: &str) -> Value {
        Value::String(text.into())
    }

    /// Runs the engine side against a task that answers the bootstrap with
    /// `task`, and returns why the engine refused.
    async fn refusal<F, Fut>(task: F) -> String
    where
        F: FnOnce(tokio::io::DuplexStream, Bootstrap) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        let (engine_end, mut task_end) = duplex(1 << 16);
        let key = RunKey::generate();
        let token = new_token();
        let task = tokio::spawn(async move {
            let frame = read_frame(&mut task_end).await.unwrap().unwrap();
            task(task_end, serde_json::from_slice(&frame).unwrap()).await;
        });
        let err = accept(engine_end, &key, &token)
            .await
            .err()
            .expect("the engine refuses");
        task.await.unwrap();
        err.to_string()
    }

    #[tokio::test]
    async fn a_token_of_another_attempt_is_refused() {
        // A token that was valid once, for an earlier attempt.
        let old = to_hex(&new_token());
        let why = refusal(|stream, boot| async move {
            let key = from_hex(&boot.public_key).unwrap();
            let err = hello_and_welcome(stream, &key, &old, PROTOCOL_VERSIONS, "process")
                .await
                .err()
                .unwrap();
            assert_eq!(err.to_string(), "the engine refused the handshake");
        })
        .await;
        assert_eq!(why, "the token is not the one of this attempt");
    }

    #[tokio::test]
    async fn a_wrong_run_key_is_refused() {
        let why = refusal(|stream, boot| async move {
            let other = RunKey::generate();
            let _ = hello_and_welcome(
                stream,
                &other.public,
                &boot.token,
                PROTOCOL_VERSIONS,
                "process",
            )
            .await;
        })
        .await;
        assert_eq!(
            why,
            "the handshake message does not decrypt, the keys do not match"
        );
    }

    #[tokio::test]
    async fn a_task_without_a_common_version_is_refused() {
        let why = refusal(|stream, boot| async move {
            let key = from_hex(&boot.public_key).unwrap();
            let _ = hello_and_welcome(stream, &key, &boot.token, &[1], "process").await;
        })
        .await;
        assert_eq!(
            why,
            "no common protocol version, the task speaks [1] and the engine [2]"
        );
    }

    #[tokio::test]
    async fn a_changed_message_is_refused() {
        // The engine and the task each talk to a relay in the middle, which
        // passes the handshake on and flips one bit of the first message.
        let (engine_end, relay_engine_side) = duplex(1 << 16);
        let (relay_task_side, task_end) = duplex(1 << 16);
        let key = RunKey::generate();
        let token = new_token();
        let engine = tokio::spawn(async move {
            let mut channel = accept(engine_end, &key, &token).await.unwrap();
            channel.recv().await
        });
        let relay = tokio::spawn(async move {
            let (mut from_engine, mut to_engine) = tokio::io::split(relay_engine_side);
            let (mut from_task, mut to_task) = tokio::io::split(relay_task_side);
            let bootstrap = read_frame(&mut from_engine).await.unwrap().unwrap();
            write_frame(&mut to_task, &bootstrap).await.unwrap();
            let hello = read_frame(&mut from_task).await.unwrap().unwrap();
            write_frame(&mut to_engine, &hello).await.unwrap();
            let welcome = read_frame(&mut from_engine).await.unwrap().unwrap();
            write_frame(&mut to_task, &welcome).await.unwrap();
            let mut message = read_frame(&mut from_task).await.unwrap().unwrap();
            message[3] ^= 1;
            write_frame(&mut to_engine, &message).await.unwrap();
        });
        let mut channel = connect(task_end, "process").await.unwrap();
        channel
            .send(&Message::Log { line: "hi".into() })
            .await
            .unwrap();
        relay.await.unwrap();
        assert!(engine.await.unwrap().is_err());
    }

    #[test]
    fn hex_round_trips_and_rejects_bad_text() {
        assert_eq!(from_hex(&to_hex(&[0, 15, 255])), Some(vec![0, 15, 255]));
        assert_eq!(from_hex("abc"), None);
        assert_eq!(from_hex("zz"), None);
    }

    #[test]
    fn debug_never_shows_secrets() {
        assert_eq!(format!("{:?}", start()), "Message(start)");
    }
}
