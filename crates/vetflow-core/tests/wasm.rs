//! `wasm` tasks, with a component that tries what it was not given. It is
//! built here from `fixtures/component.rs`.
#![cfg(feature = "wasm")]

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::{Allow, Budget, Engine, Flow, RunState, SecretRef, Store, Task, Wasm};

/// The compiled component. The tests of this file share it.
fn component() -> &'static Path {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT.get_or_init(|| {
        let file = Path::new(env!("CARGO_TARGET_TMPDIR")).join("component.wasm");
        let source = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/component.rs");
        let built = std::process::Command::new("rustc")
            .args(["--edition=2024", "--target=wasm32-wasip2", "-O", "-o"])
            .args([file.as_os_str(), source.as_ref()])
            .status()
            .unwrap();
        assert!(built.success(), "rustup target add wasm32-wasip2");
        file
    })
}

/// The component of a package of `fixtures`, which cargo builds.
fn package(name: &str) -> PathBuf {
    let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let package = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let built = std::process::Command::new("cargo")
        .args(["build", "--release", "--locked", "--target=wasm32-wasip2"])
        .arg("--target-dir")
        .arg(&target)
        .current_dir(package.join(name))
        .status()
        .unwrap();
    assert!(built.success(), "rustup target add wasm32-wasip2");
    target.join(format!("wasm32-wasip2/release/{name}.wasm"))
}

/// The one that makes requests.
fn requests(urls: &[&str]) -> Wasm {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    let wasm = Wasm::new(BUILT.get_or_init(|| package("requests")));
    urls.iter().fold(wasm, |wasm, url| wasm.arg(*url))
}

/// The one that makes steps.
fn steps(names: &[&str]) -> Wasm {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    let wasm = Wasm::new(BUILT.get_or_init(|| package("steps")));
    names.iter().fold(wasm, |wasm, name| wasm.arg(*name))
}

/// A server that answers every request with its path and its `Host`, and its address.
fn server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = String::new();
            let mut reader = BufReader::new(&stream);
            while !request.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut request).unwrap() > 0);
            }
            let line = |start| request.lines().find(|line| line.starts_with(start));
            let host = request
                .lines()
                .find(|line| line.to_ascii_lowercase().starts_with("host"));
            let body = format!("{} {}", line("GET").unwrap(), host.unwrap());
            let length = body.len();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\r\n{body}"
            )
            .unwrap();
        }
    });
    address
}

fn wasm(args: &[&str]) -> Wasm {
    let wasm = Wasm::new(component());
    args.iter().fold(wasm, |wasm, arg| wasm.arg(*arg))
}

struct Ran {
    store: TempStore,
    run_id: String,
    /// The output, or why it failed.
    result: Result<Value, String>,
}

impl Ran {
    fn log(&self) -> Vec<String> {
        let store = Store::open(&self.store.0).unwrap();
        let lines = store.logs(&self.run_id, "agent", None, 0).unwrap();
        lines.into_iter().map(|entry| entry.line).collect()
    }
}

async fn run_task(task: Task) -> Ran {
    let store = TempStore::new();
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    let flow = Flow::new("f").task(task);
    let report = engine.run(&flow, json!({"city": "Lugo"})).await.unwrap();
    let result = if report.state == RunState::Succeeded {
        Ok(report.outputs["agent"].clone())
    } else {
        let history = Store::open(&store.0).unwrap();
        let history = history.history(&report.run_id).unwrap();
        let last = history.iter().rfind(|h| h.task.is_some()).unwrap();
        Err(last.reason.clone().unwrap())
    };
    Ran {
        store,
        run_id: report.run_id,
        result,
    }
}

async fn run(wasm: Wasm) -> Result<Value, String> {
    run_task(Task::wasm("agent", wasm)).await.result
}

#[tokio::test]
async fn a_component_gets_its_input_and_its_lines_are_logged() {
    let folder = tempfile::tempdir().unwrap();
    let key = folder.path().join("key");
    std::fs::write(&key, "hunter2-hunter2").unwrap();
    let task = Task::wasm("agent", wasm(&["echo"])).secret("key", SecretRef::file(&key));
    let ran = run_task(task).await;
    let output = ran.result.as_ref().unwrap();
    assert_eq!(output["params"], json!({"city": "Lugo"}));
    assert_eq!(output["task"], json!("agent"));
    assert_eq!(output["attempt"], json!(1));
    assert_eq!(output["secrets"], json!({"key": "[redacted]"}));
    assert_eq!(ran.log(), ["first line", "no end"]);
}

#[tokio::test]
async fn it_starts_with_an_empty_environment() {
    assert_eq!(run(wasm(&["env"])).await, Ok(json!(0)));
    let given = wasm(&["env"]).env("GIVEN", "yes");
    assert_eq!(run(given).await, Ok(json!(1)));
}

#[tokio::test]
async fn it_reaches_only_the_folders_it_was_given() {
    let folder = tempfile::tempdir().unwrap();
    let path = |name: &str| folder.path().join(name).to_str().unwrap().to_string();
    for name in ["read", "write", "other"] {
        std::fs::create_dir(path(name)).unwrap();
        std::fs::write(path(name) + "/file", "x").unwrap();
    }
    #[cfg_attr(not(unix), expect(unused_mut, clippy::useless_vec))]
    let mut files = vec![
        path("read") + "/file",
        path("write") + "/file",
        path("other") + "/file",
        path("write") + "/../other/file",
    ];
    // A link that points out of a folder it can change. On Windows it takes
    // permission to make one.
    #[cfg(unix)]
    {
        files.push(path("write") + "/link");
        std::os::unix::fs::symlink(&files[2], &files[4]).unwrap();
    }
    let args: Vec<&str> = std::iter::once("files")
        .chain(files.iter().map(String::as_str))
        .collect();

    let allow = Allow::new().read(path("read")).write(path("write"));
    let denied = json!([false, false]);
    let mut reached = vec![denied.clone(); files.len()];
    reached[0] = json!([true, false]);
    reached[1] = json!([true, true]);
    assert_eq!(run(wasm(&args).allow(allow)).await, Ok(json!(reached)));
    assert_eq!(run(wasm(&args)).await, Ok(json!(vec![denied; files.len()])));
    let other = std::fs::read_to_string(path("other") + "/file").unwrap();
    assert_eq!(other, "x");
}

#[tokio::test]
async fn it_has_no_network_unless_it_is_given() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let args = ["connect", address.as_str()];
    assert_eq!(run(wasm(&args)).await, Ok(json!(false)));
    let allowed = wasm(&args).allow(Allow::new().network());
    assert_eq!(run(allowed).await, Ok(json!(true)));
    // A list of hosts lets it ask them for something, and never open a connection.
    let listed = wasm(&args).allow(Allow::new().host(&address));
    assert_eq!(run(listed).await, Ok(json!(false)));
}

#[tokio::test]
async fn it_makes_requests_only_to_the_hosts_on_its_list() {
    let (listed, other) = (server(), server());
    let port = listed.rsplit_once(':').unwrap().1;
    let urls = [
        format!("http://{listed}/path?a=1"),
        format!("http://{other}/"),
        format!("http://localhost:{port}/"),
        "https://127.0.0.1/".to_string(),
        format!("http://{listed}@{other}/"),
    ];
    let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
    let task = requests(&urls).allow(Allow::new().host(&listed));
    let ran = run_task(Task::wasm("agent", task)).await;
    let answers = ran.result.as_ref().unwrap();
    let body = format!("GET /path?a=1 HTTP/1.1 host: {listed}");
    assert_eq!(answers[0], json!([200, body]));
    for refused in &answers.as_array().unwrap()[1..] {
        assert_eq!(refused, "ErrorCode::HttpRequestDenied");
    }
    let refused = |to: &str| format!("refused a request to {to}, which the task does not allow");
    assert_eq!(
        ran.log(),
        [
            refused(&other),
            refused(&format!("localhost:{port}")),
            refused("127.0.0.1:443"),
            refused(&other),
        ]
    );

    let nothing = run(requests(&urls[..1])).await;
    assert_eq!(nothing, Ok(json!(["ErrorCode::HttpRequestDenied"])));
    let network = run(requests(&urls[1..2]).allow(Allow::new().network())).await;
    assert_eq!(network.unwrap()[0][0], 200);
}

#[tokio::test]
async fn a_request_that_fails_says_why() {
    let plain = server();
    let url = format!("https://{plain}/");
    let task = requests(&[&url]).allow(Allow::new().host(&plain));
    let ran = run_task(Task::wasm("agent", task)).await;
    assert_eq!(ran.result, Ok(json!(["ErrorCode::TlsProtocolError"])));
    let [line] = &ran.log()[..] else {
        panic!("one line")
    };
    assert!(
        line.starts_with(&format!("cannot connect to {plain}: ")),
        "{line}"
    );

    let why = run(requests(&[]).allow(Allow::new().host("example.com"))).await;
    let why = why.unwrap_err();
    assert!(why.contains("is not a host with its port"), "{why}");
}

#[tokio::test]
async fn it_cannot_use_more_memory_than_its_limit() {
    let small = wasm(&["memory", "40"]).max_memory(32 << 20);
    let why = run(small).await.unwrap_err();
    assert!(why.contains("component.wasm stopped"), "{why}");
    let enough = wasm(&["memory", "40"]).max_memory(64 << 20);
    assert_eq!(run(enough).await, Ok(json!(40)));
}

/// On a single thread, a component that never gives way would also stop the
/// clock of its timeout.
#[tokio::test]
async fn one_that_never_ends_stops_at_its_timeout() {
    let limit = Duration::from_secs(8);
    let start = Instant::now();
    let ran = run_task(Task::wasm("agent", wasm(&["loop"])).timeout(limit)).await;
    let why = ran.result.as_ref().unwrap_err();
    assert!(why.contains("time"), "{why}");
    assert!(start.elapsed() < Duration::from_secs(30));
    assert_eq!(ran.log(), ["computing"], "it did start");
}

#[tokio::test]
async fn a_failure_says_what_happened() {
    let exit = run_task(Task::wasm("agent", wasm(&["exit"]))).await;
    let why = exit.result.as_ref().unwrap_err();
    assert!(
        why.ends_with("component.wasm exited with status 3"),
        "{why}"
    );
    assert_eq!(exit.log(), ["giving up"]);

    let why = run(wasm(&["text"])).await.unwrap_err();
    assert!(why.contains("something that is not JSON"), "{why}");

    let why = run(Wasm::new("missing.wasm")).await.unwrap_err();
    assert!(why.starts_with("cannot read missing.wasm"), "{why}");

    let folder = tempfile::tempdir().unwrap();
    let text = folder.path().join("text.wasm");
    std::fs::write(&text, "hello").unwrap();
    let why = run(Wasm::new(&text)).await.unwrap_err();
    assert!(why.contains("is not a component that can run"), "{why}");

    let gone = folder.path().join("gone");
    let why = run(wasm(&["env"]).allow(Allow::new().read(&gone))).await;
    let why = why.unwrap_err();
    assert!(why.starts_with("cannot open the folder"), "{why}");
}

#[tokio::test]
async fn a_new_build_is_not_answered_from_the_cache() {
    let store = TempStore::new();
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("agent.wasm");
    std::fs::copy(component(), &file).unwrap();
    let engine = Engine::new(&store.0);
    let logged = async || {
        let task = Task::wasm("agent", Wasm::new(&file).arg("echo")).cache(true);
        let report = engine.run(&Flow::new("f").task(task), json!({})).await;
        let run_id = report.unwrap().run_id;
        let store = Store::open(&store.0).unwrap();
        store.logs(&run_id, "agent", None, 0).unwrap().len()
    };
    assert_eq!(logged().await, 2);
    assert_eq!(logged().await, 0, "the cache answers without running it");
    // An empty custom section changes the bytes and not what it does.
    let mut code = std::fs::read(&file).unwrap();
    code.extend([0, 2, 1, b'x']);
    std::fs::write(&file, code).unwrap();
    assert_eq!(logged().await, 2);
}

#[tokio::test]
async fn its_steps_are_not_repeated_by_a_retry() {
    let folder = tempfile::tempdir().unwrap();
    let key = folder.path().join("key");
    std::fs::write(&key, "hunter2-hunter2").unwrap();
    let task = Task::wasm("agent", steps(&["plan", "bad hotel"]))
        .secret("key", SecretRef::file(&key))
        .retries(1);
    let ran = run_task(task).await;
    assert_eq!(
        ran.result,
        Ok(json!(["plan [redacted]", "bad hotel [redacted]"]))
    );
    let store = Store::open(&ran.store.0).unwrap();
    let lines = |attempt| {
        let lines = store.logs(&ran.run_id, "agent", Some(attempt), 0).unwrap();
        lines
            .into_iter()
            .map(|entry| entry.line)
            .collect::<Vec<_>>()
    };
    assert_eq!(lines(1), ["calling plan", "calling bad hotel"]);
    assert_eq!(lines(2), ["calling bad hotel"]);

    let made = store.steps(&ran.run_id, "agent").unwrap();
    let made: Vec<_> = made
        .iter()
        .map(|step| (step.step.as_str(), step.attempt, step.error.as_deref()))
        .collect();
    let down = Some("the service is down");
    assert_eq!(
        made,
        [
            ("plan", 1, None),
            ("bad hotel", 1, down),
            ("bad hotel", 2, None)
        ]
    );
}

#[tokio::test]
async fn a_step_ends_the_attempt_when_vetflow_says_so() {
    let budget = Budget::new().steps(1);
    let ran = run_task(Task::wasm("agent", steps(&["one", "two"])).budget(budget)).await;
    let why = ran.result.as_ref().unwrap_err();
    assert!(why.starts_with("the task used up its budget"), "{why}");
    assert_eq!(ran.log(), ["calling one"]);

    let why = run(steps(&["text"])).await.unwrap_err();
    assert!(
        why.contains("step `text` got something that is not JSON"),
        "{why}"
    );
}
