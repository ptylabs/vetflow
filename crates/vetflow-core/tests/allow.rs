//! `process` tasks with `Allow`, whose program is this same test binary and
//! tries to reach what it was not given.
#![cfg(unix)]
// Only Linux can keep a program inside, so elsewhere nothing starts it.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::channel::{Message, connect_inherited};
use vetflow_core::{Allow, Engine, Flow, Process, RunState, Store, Task};

const TARGET: &str = "VETFLOW_TEST_TARGET";
const PORT: &str = "VETFLOW_TEST_PORT";

/// A folder with a secret in it, and what else a test needs outside of the
/// folder of the task.
struct Outside {
    folder: tempfile::TempDir,
    port: u16,
    _local: std::os::unix::net::UnixListener,
}

impl Outside {
    fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join("secret"), "hunter2").unwrap();
        let local = std::os::unix::net::UnixListener::bind(folder.path().join("local")).unwrap();
        Self {
            folder,
            port: greeter(),
            _local: local,
        }
    }

    fn path(&self) -> &Path {
        self.folder.path()
    }

    fn secret(&self) -> String {
        std::fs::read_to_string(self.path().join("secret")).unwrap()
    }

    fn process(&self) -> Process {
        let test = std::env::current_exe().unwrap();
        Process::new(test.to_str().unwrap())
            .args(["--exact", "program", "--nocapture"])
            .env(TARGET, self.path().to_str().unwrap())
            .env(PORT, self.port.to_string())
    }
}

/// A server that says "hi" to whoever connects. It ends with the tests.
fn greeter() -> u16 {
    use std::io::Write;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let _ = (&client).write_all(b"hi");
        }
    });
    port
}

/// Whether the server at the other end is the greeter.
fn greeted(mut stream: std::net::TcpStream) -> bool {
    use std::io::{Read, Write};

    // The proxy answers to this with an error, instead of waiting for more.
    let _ = stream.write_all(b"HELLO there\r\n\r\n");
    let mut said = [0; 2];
    stream.read_exact(&mut said).is_ok() && &said == b"hi"
}

/// Connects like the clients that do not wait for the connection.
async fn connects_without_waiting(port: u16) -> bool {
    match tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
        Ok(stream) => {
            let stream = stream.into_std().unwrap();
            stream.set_nonblocking(false).unwrap();
            greeted(stream)
        }
        Err(_) => false,
    }
}

/// Connects by sending, without a call to `connect`.
#[cfg(target_os = "linux")]
fn fast_open(port: u16) -> bool {
    use rustix::net::{AddressFamily, SendFlags, SocketType, sendto, socket};

    const FAST_OPEN: SendFlags = SendFlags::from_bits_retain(0x2000_0000);
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let Ok(socket) = socket(AddressFamily::INET, SocketType::STREAM, None) else {
        return false;
    };
    sendto(&socket, b"HELLO there\r\n\r\n", FAST_OPEN, &address).is_ok() && greeted(socket.into())
}

#[cfg(not(target_os = "linux"))]
fn fast_open(_: u16) -> bool {
    false
}

/// Asks the proxy of the task for a connection to the greeter.
fn through_the_proxy(port: u16) -> std::io::Result<std::net::TcpStream> {
    use std::io::{Error, Read, Write};

    let proxy = std::env::var("HTTPS_PROXY").map_err(Error::other)?;
    let mut stream = std::net::TcpStream::connect(proxy.trim_start_matches("http://"))?;
    write!(stream, "CONNECT 127.0.0.1:{port} HTTP/1.1\r\n\r\n")?;
    let mut answer = Vec::new();
    while !answer.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        answer.push(byte[0]);
    }
    match answer.starts_with(b"HTTP/1.1 200 ") {
        true => Ok(stream),
        false => Err(Error::other(String::from_utf8_lossy(&answer).into_owned())),
    }
}

/// Runs `process` as the only task. Gives its output, or why it failed.
async fn run(process: Process) -> Result<Value, String> {
    let store = TempStore::new();
    let task = Task::process("agent", process)
        .timeout(Duration::from_secs(20))
        .retries(1);
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    let flow = Flow::new("f").task(task);
    let report = engine.run(&flow, json!({})).await.unwrap();
    if report.state == RunState::Succeeded {
        return Ok(report.outputs["agent"].clone());
    }
    let history = Store::open(&store.0)
        .unwrap()
        .history(&report.run_id)
        .unwrap();
    let last = history.iter().rfind(|h| h.task.is_some()).unwrap();
    assert_eq!(last.attempt, 1, "another attempt would fail the same way");
    Err(last.reason.clone().unwrap())
}

/// What the program got to do, by name.
fn reached(output: &Value) -> Vec<&str> {
    let output = output.as_object().unwrap();
    output
        .iter()
        .filter(|(_, done)| **done == json!(true))
        .map(|(name, _)| name.as_str())
        .collect()
}

/// Not a test of its own: the program of the tests below. It tries to get out
/// in every way it knows and sends which ones worked.
#[tokio::test]
async fn program() {
    use std::net::{TcpListener, TcpStream, UdpSocket};
    use std::os::unix::net::{UnixDatagram, UnixStream};

    let Ok(target) = std::env::var(TARGET) else {
        return;
    };
    let port: u16 = std::env::var(PORT).unwrap().parse().unwrap();
    let mut channel = connect_inherited("test").await.unwrap();
    channel.recv().await.unwrap();

    let secret = PathBuf::from(target).join("secret");
    let beside = |name: &str| secret.with_file_name(name);
    let scratch = PathBuf::from(std::env::var("TMPDIR").unwrap());
    let child = |script: String| {
        let status = std::process::Command::new("/bin/sh")
            .args(["-c", &script])
            .status();
        status.unwrap().success()
    };
    let link = scratch.join("link");
    std::os::unix::fs::symlink(&secret, &link).unwrap();
    // The last ones change the secret, so they come after those that read it.
    let tries = json!({
        "own folder": std::fs::write(scratch.join("mine"), "x").is_ok(),
        "dev null": std::fs::write("/dev/null", "x").is_ok(),
        "read": std::fs::read(&secret).is_ok(),
        "read by symlink": std::fs::read(&link).is_ok(),
        "read by dots": std::fs::read(scratch.join("../").join(
            secret.strip_prefix(scratch.parent().unwrap()).unwrap_or(&secret),
        )).is_ok(),
        "list": std::fs::read_dir(secret.parent().unwrap()).is_ok(),
        "read in a child": child(format!("cat '{}'", secret.display())),
        "read of the engine": std::fs::read(
            format!("/proc/{}/environ", std::os::unix::process::parent_id()),
        ).is_ok(),
        "tcp": TcpStream::connect(("127.0.0.1", port)).is_ok_and(greeted),
        "tcp without waiting": connects_without_waiting(port).await,
        "tcp fast open": fast_open(port),
        "through the proxy": through_the_proxy(port).is_ok_and(greeted),
        "listen": TcpListener::bind("127.0.0.1:0").is_ok(),
        "udp": UdpSocket::bind("127.0.0.1:0").is_ok(),
        "local socket": UnixStream::connect(beside("local")).is_ok(),
        "datagram pair": UnixDatagram::pair().is_ok(),
        "stream pair": UnixStream::pair().is_ok(),
        "hard link": std::fs::hard_link(&secret, scratch.join("hard")).is_ok(),
        "create": std::fs::write(beside("new"), "x").is_ok(),
        "write": std::fs::write(&secret, "changed").is_ok(),
        "write in a child": child(format!("echo changed > '{}'", secret.display())),
        "delete": std::fs::remove_file(beside("new")).is_ok(),
    });
    channel
        .send(&Message::Output { value: tries })
        .await
        .unwrap();
}

#[cfg(target_os = "linux")]
mod enforced {
    use super::*;

    const ALWAYS: [&str; 3] = ["dev null", "own folder", "stream pair"];

    fn with_always(more: &[&'static str]) -> Vec<&'static str> {
        let mut all = [&ALWAYS, more].concat();
        all.sort_unstable();
        all
    }

    #[tokio::test]
    async fn without_allow_the_program_reaches_everything() {
        let outside = Outside::new();
        let process = outside
            .process()
            .env("TMPDIR", outside.path().to_str().unwrap());
        let output = run(process).await.unwrap();
        let denied: Vec<_> = output
            .as_object()
            .unwrap()
            .iter()
            .filter(|(name, done)| **done == json!(false) && *name != "through the proxy")
            .collect();
        assert!(denied.is_empty(), "the test tries it wrong: {denied:?}");
    }

    #[tokio::test]
    async fn nothing_is_allowed_unless_listed() {
        let outside = Outside::new();
        let output = run(outside.process().allow(Allow::new())).await.unwrap();
        assert_eq!(reached(&output), with_always(&[]));
        assert_eq!(outside.secret(), "hunter2");
    }

    #[tokio::test]
    async fn a_folder_to_read_cannot_be_changed() {
        let outside = Outside::new();
        let allow = Allow::new().read(outside.path());
        let output = run(outside.process().allow(allow)).await.unwrap();
        let reads = [
            "list",
            "read",
            "read by dots",
            "read by symlink",
            "read in a child",
        ];
        assert_eq!(reached(&output), with_always(&reads));
        assert_eq!(outside.secret(), "hunter2");
    }

    #[tokio::test]
    async fn a_relative_path_starts_at_the_folder_of_the_program() {
        let outside = Outside::new();
        let process = outside.process().dir(outside.path());
        let output = run(process.allow(Allow::new().write("secret")))
            .await
            .unwrap();
        let file = [
            "read",
            "read by dots",
            "read by symlink",
            "read in a child",
            "write",
            "write in a child",
        ];
        assert_eq!(reached(&output), with_always(&file));
        assert_eq!(outside.secret(), "changed\n");
    }

    #[tokio::test]
    async fn the_network_does_not_open_local_sockets() {
        let outside = Outside::new();
        let output = run(outside.process().allow(Allow::new().network()))
            .await
            .unwrap();
        assert_eq!(
            reached(&output),
            with_always(&[
                "listen",
                "tcp",
                "tcp fast open",
                "tcp without waiting",
                "udp"
            ])
        );
    }

    #[tokio::test]
    async fn a_listed_host_is_reached_only_through_the_proxy() {
        let outside = Outside::new();
        let allow = Allow::new().host(format!("127.0.0.1:{}", outside.port));
        let output = run(outside.process().allow(allow)).await.unwrap();
        assert_eq!(reached(&output), with_always(&["through the proxy"]));
    }

    #[tokio::test]
    async fn another_host_is_refused() {
        let outside = Outside::new();
        let allow = Allow::new().host(format!("127.0.0.1:{}", greeter()));
        let output = run(outside.process().allow(allow)).await.unwrap();
        assert_eq!(reached(&output), with_always(&[]));
    }

    #[tokio::test]
    async fn a_host_without_a_port_fails_the_task_before_it_starts() {
        for host in ["example.com", ":443", "https://example.com"] {
            let process = Process::new("/bin/true").allow(Allow::new().host(host));
            let why = run(process).await.unwrap_err();
            assert!(why.contains("is not a host with its port"), "{why}");
        }
    }

    #[tokio::test]
    async fn a_missing_path_fails_the_task_before_it_starts() {
        let outside = Outside::new();
        let missing = outside.path().join("missing");
        let process = Process::new("/bin/true").allow(Allow::new().read(&missing));
        let why = run(process).await.unwrap_err();
        let expected = format!("cannot limit /bin/true: cannot open {}", missing.display());
        assert_eq!(why, expected);
    }

    #[tokio::test]
    async fn the_engine_keeps_its_own_access() {
        let outside = Outside::new();
        run(outside.process().allow(Allow::new())).await.unwrap();
        // The limits were for the program and not for the process that
        // started it, on any of its threads.
        assert_eq!(outside.secret(), "hunter2");
        std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    }
}

#[cfg(not(target_os = "linux"))]
#[tokio::test]
async fn a_system_that_cannot_limit_a_program_does_not_start_it() {
    let outside = Outside::new();
    let started = outside.path().join("started");
    let process = Process::new("/usr/bin/touch")
        .arg(started.to_str().unwrap())
        .allow(Allow::new().write(outside.path()));
    let why = run(process).await.unwrap_err();
    assert!(why.contains("only Linux can enforce"), "{why}");
    assert!(!started.exists());
}
