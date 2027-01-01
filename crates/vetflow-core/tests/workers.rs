//! Tasks that run on another machine. Here both sides are in one process and talk
//! over the network of the machine.
//!
//! Each side makes its own copy of the flow, as two programs would, so what a body
//! touches tells where it ran.

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

mod common;

use common::TempStore;
use vetflow_core::remote::{self, Guest, Identity, Known, PublicKey, Role};
use vetflow_core::{
    CancellationToken, Control, Daemon, Engine, Error, Flow, Map, Pool, RunState, SecretRef,
    Spawned, Store, Task, TaskError, TaskState, Verdict, Worker, Workers,
};

/// A daemon and the keys of the machines that may work for it.
struct Shop {
    store: TempStore,
    address: SocketAddr,
    key: PublicKey,
    ann: Identity,
    bob: Identity,
    /// Allowed in for something else.
    eve: Identity,
    stop: CancellationToken,
    daemon: JoinHandle<Result<(), Error>>,
}

impl Shop {
    fn open(flow: Flow) -> Self {
        Self::with_silence(Duration::from_secs(2), flow)
    }

    fn with_silence(silence: Duration, flow: Flow) -> Self {
        let store = TempStore::new();
        let address = free_address();
        let [ann, bob, eve] = [(); 3].map(|()| Identity::generate().unwrap());
        let guest = |identity: &Identity, role| Guest {
            key: identity.public_key(),
            roles: vec![role],
            takes: None,
        };
        let known = Known {
            hosts: BTreeMap::new(),
            allowed: BTreeMap::from([
                ("ann".into(), guest(&ann, Role::Worker)),
                ("bob".into(), guest(&bob, Role::Worker)),
                ("eve".into(), guest(&eve, Role::Operator)),
            ]),
        };
        let identity = Identity::generate().unwrap();
        let key = identity.public_key();
        let workers = Workers::with_keys(address, identity, known).silence(silence);
        let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
        let stop = CancellationToken::new();
        let daemon = Daemon::new(engine)
            .tick(Duration::from_millis(20))
            .flow(flow, [])
            .workers(workers);
        Self {
            daemon: tokio::spawn(daemon.run(stop.clone())),
            store,
            address,
            key,
            ann,
            bob,
            eve,
            stop,
        }
    }

    /// Someone starts to work, until the result is aborted.
    fn hire(&self, who: &Identity, flow: Flow) -> JoinHandle<Result<(), Error>> {
        self.hire_for("gpu", who, flow)
    }

    fn hire_for(&self, label: &str, who: &Identity, flow: Flow) -> JoinHandle<Result<(), Error>> {
        let worker = Worker::new(self.address.to_string(), self.key)
            .identity(who.clone())
            .flow(flow)
            .takes([label]);
        tokio::spawn(worker.run(CancellationToken::new()))
    }

    fn see(&self) -> Store {
        Store::open(&self.store.0).unwrap()
    }

    async fn start(&self, params: Value) -> String {
        for _ in 0..500 {
            match self
                .see()
                .start("default", "models", &params, "tester", true)
            {
                Ok(run) => return run,
                Err(Error::NotServed { .. }) => {
                    assert!(!self.daemon.is_finished(), "the daemon stopped");
                    pause().await;
                }
                Err(err) => panic!("{err}"),
            }
        }
        panic!("the daemon never served the flow");
    }

    async fn until(&self, what: &str, done: impl Fn(&Store) -> bool) {
        for _ in 0..3_000 {
            if done(&self.see()) {
                return;
            }
            pause().await;
        }
        panic!("timed out waiting for {what}");
    }

    async fn end(&self, run: &str) -> RunState {
        let state = |s: &Store| s.run_state(run).unwrap().filter(|s| s.is_terminal());
        self.until("the end of the run", |s| state(s).is_some())
            .await;
        state(&self.see()).unwrap()
    }

    async fn until_logged(&self, run: &str, task: &str, text: &str) {
        self.until(text, |s| log(s, run, task).contains(text)).await;
    }

    /// Waits until the task is free again because of that.
    async fn until_lost(&self, run: &str, worker: &str) {
        let reason = format!("the worker {worker} was lost");
        self.until(&reason, |s| {
            let history = s.history(run).unwrap();
            let last = history.iter().rfind(|h| h.task.as_deref() == Some("train"));
            last.is_some_and(|h| h.state == "pending" && h.reason.as_ref() == Some(&reason))
        })
        .await;
    }

    async fn close(self) {
        self.stop.cancel();
        self.daemon.await.unwrap().unwrap();
    }
}

/// Where nothing listens. The system never gives these ports to a connection or to who
/// asks for any, so nobody takes it before the daemon does.
fn free_address() -> SocketAddr {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let first = 20_000 + u16::try_from(std::process::id() % 10_000).unwrap();
    loop {
        let port = first + NEXT.fetch_add(1, Ordering::Relaxed);
        let address = SocketAddr::from(([127, 0, 0, 1], port));
        if TcpListener::bind(address).is_ok() {
            return address;
        }
    }
}

async fn pause() {
    tokio::time::sleep(Duration::from_millis(10)).await;
}

fn log(store: &Store, run: &str, task: &str) -> String {
    let lines = store.logs(run, task, None, 0).unwrap();
    let lines: Vec<String> = lines.into_iter().map(|entry| entry.line).collect();
    lines.join("\n")
}

/// The workers that had each attempt.
fn ran_on(store: &Store, run: &str, task: &str) -> Vec<String> {
    let history = store.history(run).unwrap();
    let of_task = history.iter().filter(|h| h.task.as_deref() == Some(task));
    let names = of_task.filter_map(|h| h.actor.strip_prefix("worker:"));
    names.map(String::from).collect()
}

fn state_of(store: &Store, run: &str, task: &str) -> TaskState {
    let states = store.task_states(run).unwrap();
    states.iter().find(|t| t.task == task).unwrap().state
}

fn reason_of(store: &Store, run: &str, task: &str) -> String {
    let history = store.history(run).unwrap();
    let last = history.iter().rfind(|h| h.task.as_deref() == Some(task));
    last.unwrap().reason.clone().unwrap_or_default()
}

fn project(flow: Flow) -> Flow {
    flow.in_project("default")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_task_runs_there_and_everything_about_it_is_kept_here() {
    let secret = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(secret.path(), "sk-of-the-worker").unwrap();
    let flow = |place: &'static str, secret: &std::path::Path, ran: Arc<AtomicUsize>| {
        project(
            Flow::new("models")
                .task(Task::new("data", move |ctx| async move {
                    Ok(json!({ "rows": ctx.params["rows"], "at": place }))
                }))
                .task(
                    Task::new("train", move |ctx| {
                        let ran = Arc::clone(&ran);
                        async move {
                            ran.fetch_add(1, Ordering::Relaxed);
                            let data: Value = ctx.input("data")?;
                            ctx.log(format!("the key is {}", ctx.secret("key")?.expose()));
                            let score = ctx.step("ask", 7, async |_, _| Ok(0.9)).await?;
                            Ok(json!({ "at": place, "data": data, "score": score,
                                       "key": ctx.secret("key")?.expose() }))
                        }
                    })
                    .after(["data"])
                    .on("gpu")
                    .cache(true)
                    .secret("key", SecretRef::file(secret))
                    .verify("good", |check| async move {
                        Ok(match check.output["score"] == json!(0.9) {
                            true => Verdict::Pass,
                            false => Verdict::Reject("bad".into()),
                        })
                    }),
                )
                .task(
                    Task::new("review", |ctx| async move {
                        ctx.spawn("plot", "loss")?;
                        if ctx.attempt == 1 {
                            panic!("the key was {}", ctx.secret("key")?.expose());
                        }
                        Ok(Value::Null)
                    })
                    .on("gpu")
                    .secret("key", SecretRef::file(secret))
                    .retries(1)
                    .retry_delay(Duration::ZERO),
                )
                .task(
                    Task::new("plot", move |ctx| async move {
                        Ok(json!([ctx.inputs["what"], place]))
                    })
                    .spawned(Spawned::by(["review"], "what")),
                ),
        )
    };
    let ran = Arc::new(AtomicUsize::new(0));
    // The daemon has no such secret, and does not need it.
    let nowhere = std::path::Path::new("/nowhere/key");
    let shop = Shop::open(flow("here", nowhere, Arc::default()));
    let worker = shop.hire(&shop.ann, flow("there", secret.path(), Arc::clone(&ran)));

    let run = shop.start(json!({ "rows": 3 })).await;
    assert_eq!(
        shop.end(&run).await,
        RunState::Succeeded,
        "{}",
        reason_of(&shop.see(), &run, "train")
    );
    let store = shop.see();
    assert_eq!(state_of(&store, &run, "train"), TaskState::Verified);
    let output = store.output(&run, "train").unwrap().unwrap();
    assert_eq!(
        output,
        json!({ "at": "there", "data": { "rows": 3, "at": "here" }, "score": 0.9,
                "key": "[redacted]" })
    );
    let plots = store.output(&run, "plot").unwrap().unwrap();
    assert_eq!(plots, json!([["loss", "here"]]));
    let log = log(&store, &run, "train");
    assert_eq!(ran_on(&store, &run, "train"), ["ann"]);
    assert_eq!(ran_on(&store, &run, "data"), [""; 0]);
    assert!(log.contains("the key is [redacted]"), "{log}");
    let history = store.history(&run).unwrap();
    let reasons: Vec<String> = history.into_iter().filter_map(|h| h.reason).collect();
    let panicked = "panicked: the key was [redacted]";
    assert!(reasons.iter().any(|r| r.ends_with(panicked)), "{reasons:?}");
    let steps = store.steps(&run, "train").unwrap();
    assert_eq!((steps.len(), &steps[0].answer), (1, &Some(json!(0.9))));

    let again = shop.start(json!({ "rows": 3 })).await;
    assert_eq!(shop.end(&again).await, RunState::Succeeded);
    assert_eq!(ran.load(Ordering::Relaxed), 1, "the cache had the answer");
    worker.abort();
    shop.close().await;
}

/// The body makes a call, and then waits for ever in the first process that runs it.
fn half_done(calls: Arc<AtomicUsize>, stays: bool) -> Flow {
    project(
        Flow::new("models").task(
            Task::new("train", move |ctx| {
                let calls = Arc::clone(&calls);
                async move {
                    let call = async |_, _| Ok(calls.fetch_add(1, Ordering::Relaxed));
                    let answer: usize = ctx.step("ask", (), call).await?;
                    ctx.log("half done");
                    if stays {
                        std::future::pending::<()>().await;
                    }
                    Ok(json!(answer))
                }
            })
            .on("gpu"),
        ),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn turning_a_worker_off_halfway_starts_its_task_on_another() {
    let calls = Arc::new(AtomicUsize::new(0));
    let shop = Shop::open(half_done(Arc::default(), false));
    let first = shop.hire(&shop.ann, half_done(Arc::clone(&calls), true));
    let run = shop.start(json!({})).await;
    shop.until_logged(&run, "train", "half done").await;
    first.abort();
    shop.until_lost(&run, "ann").await;
    let second = shop.hire(&shop.bob, half_done(Arc::clone(&calls), false));
    assert_eq!(shop.end(&run).await, RunState::Succeeded);
    let store = shop.see();
    assert_eq!(store.output(&run, "train").unwrap(), Some(json!(0)));
    assert_eq!(calls.load(Ordering::Relaxed), 1, "the call was stored");
    assert_eq!(ran_on(&store, &run, "train"), ["ann", "bob"]);
    second.abort();
    shop.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_goes_quiet_is_taken_for_lost() {
    let shop = Shop::open(half_done(Arc::default(), false));
    // One that says what it takes, and then is cut off without closing anything.
    let run = shop.start(json!({})).await;
    let mut quiet = None;
    for _ in 0..500 {
        if let Ok(stream) = TcpStream::connect(shop.address).await {
            quiet = Some(remote::connect(stream, &shop.ann, &shop.key).await.unwrap());
            break;
        }
        pause().await;
    }
    let mut quiet = quiet.expect("the daemon never listened");
    let task = json!({ "project": "default", "flow": "models", "task": "train", "version": "1" });
    let join = json!({ "type": "join", "takes": ["gpu"], "tasks": [task] });
    quiet.send(&join).await.unwrap();
    shop.until_lost(&run, "ann").await;
    let worker = shop.hire(&shop.bob, half_done(Arc::default(), false));
    assert_eq!(shop.end(&run).await, RunState::Succeeded);
    worker.abort();
    shop.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_message_over_a_slow_line_is_not_silence() {
    let flow = || {
        let train = Task::new("train", |_| async { Ok(json!("x".repeat(1 << 20))) });
        project(Flow::new("models").task(train.on("gpu")))
    };
    let shop = Shop::with_silence(Duration::from_millis(600), flow());
    // A line that takes two seconds for the answer.
    let line = TcpListener::bind("127.0.0.1:0").unwrap();
    let slow_address = line.local_addr().unwrap();
    line.set_nonblocking(true).unwrap();
    let (line, daemon) = (
        tokio::net::TcpListener::from_std(line).unwrap(),
        shop.address,
    );
    let relay = tokio::spawn(async move {
        loop {
            let (worker, _) = line.accept().await.unwrap();
            let Ok(daemon) = TcpStream::connect(daemon).await else {
                continue;
            };
            let (mut from_worker, mut to_worker) = worker.into_split();
            let (mut from_daemon, mut to_daemon) = daemon.into_split();
            tokio::spawn(async move { tokio::io::copy(&mut from_daemon, &mut to_worker).await });
            tokio::spawn(async move {
                let mut bytes = vec![0; 32 << 10];
                while let Ok(len @ 1..) = from_worker.read(&mut bytes).await {
                    to_daemon.write_all(&bytes[..len]).await?;
                    if len > 10_000 {
                        tokio::time::sleep(Duration::from_millis(60)).await;
                    }
                }
                std::io::Result::Ok(())
            });
        }
    });
    let worker = Worker::new(slow_address.to_string(), shop.key)
        .identity(shop.ann.clone())
        .flow(flow())
        .takes(["gpu"]);
    let worker = tokio::spawn(worker.run(CancellationToken::new()));
    let run = shop.start(json!({})).await;
    assert_eq!(shop.end(&run).await, RunState::Succeeded);
    let log = log(&shop.see(), &run, "train");
    assert!(!log.contains("lost"), "{log}");
    relay.abort();
    worker.abort();
    shop.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_body_there_hears_a_cancel_and_the_worker_goes_on() {
    let heard = Arc::new(Mutex::new(Vec::new()));
    let flow = |heard: Arc<Mutex<Vec<String>>>| {
        project(
            Flow::new("models").task(
                Task::new("train", move |ctx| {
                    let heard = Arc::clone(&heard);
                    async move {
                        if ctx.params["quick"] == json!(true) {
                            return Ok(json!("quick"));
                        }
                        ctx.log("started");
                        let (cancel, run) = (ctx.cancel.clone(), ctx.run_id.clone());
                        let work = move || {
                            while !cancel.is_cancelled() {
                                std::thread::sleep(Duration::from_millis(5));
                            }
                            heard.lock().unwrap().push(run);
                        };
                        ctx.blocking(work).await?;
                        Ok(Value::Null)
                    }
                })
                .on("gpu"),
            ),
        )
    };
    let shop = Shop::open(flow(Arc::default()));
    let worker = shop.hire(&shop.ann, flow(Arc::clone(&heard)));
    let run = shop.start(json!({})).await;
    shop.until_logged(&run, "train", "started").await;
    shop.see()
        .request(&run, Control::Cancel, Some("train"), "tester", None)
        .unwrap();
    assert_eq!(shop.end(&run).await, RunState::Cancelled);
    shop.until("the body to hear it", |_| {
        *heard.lock().unwrap() == [run.clone()]
    })
    .await;

    let quick = shop.start(json!({ "quick": true })).await;
    assert_eq!(shop.end(&quick).await, RunState::Succeeded);
    worker.abort();
    shop.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_and_panics_there_are_like_those_here() {
    let flow = || {
        project(
            Flow::new("models")
                .task(
                    Task::new("flaky", |ctx| async move {
                        match ctx.attempt {
                            1 => Err(TaskError::msg("try again")),
                            2 => panic!("bad row 7"),
                            _ => Ok(json!(ctx.attempt)),
                        }
                    })
                    .on("gpu")
                    .retries(2)
                    .retry_delay(Duration::ZERO),
                )
                .task(
                    Task::new("never", |ctx| async move {
                        Err::<Value, _>(TaskError::fatal(format!("no way on {}", ctx.attempt)))
                    })
                    .on("gpu")
                    .retries(5),
                ),
        )
    };
    let shop = Shop::open(flow());
    let worker = shop.hire(&shop.ann, flow());
    let run = shop.start(json!({})).await;
    assert_eq!(shop.end(&run).await, RunState::Failed);
    let store = shop.see();
    assert_eq!(store.output(&run, "flaky").unwrap(), Some(json!(3)));
    let reasons: Vec<String> = store
        .history(&run)
        .unwrap()
        .into_iter()
        .filter(|h| h.task.as_deref() == Some("flaky"))
        .filter_map(|h| h.reason)
        .collect();
    let reasons = reasons.join("\n");
    assert!(reasons.contains("try again"), "{reasons}");
    assert!(reasons.contains("panicked: bad row 7"), "{reasons}");
    assert_eq!(reason_of(&store, &run, "never"), "no way on 1");
    worker.abort();
    shop.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_cannot_travel_fails_the_task_and_never_repeats_it() {
    let nested = |levels: usize| (1..levels).fold(json!([]), |value, _| json!([value]));
    let flow = || {
        let too_much = |name: &str, value: fn() -> Value| {
            Task::new(name, move |_| async move { Ok(value()) }).on("gpu")
        };
        project(
            Flow::new("models")
                .task(too_much("large", || json!("x".repeat(65 << 20))))
                .task(
                    Task::new("deep", move |ctx| async move {
                        ctx.step("ask", (), async |_, _| Ok(nested(125))).await
                    })
                    .on("gpu")
                    .retries(3),
                )
                .task(Task::new("source", move |_| async move { Ok(nested(125)) }))
                .task(
                    Task::new("reader", |_| async { Ok(Value::Null) })
                        .after(["source"])
                        .on("gpu"),
                ),
        )
    };
    let shop = Shop::with_silence(Duration::from_secs(30), flow());
    let worker = shop.hire(&shop.ann, flow());
    let run = shop.start(json!({})).await;
    assert_eq!(shop.end(&run).await, RunState::Failed);
    let store = shop.see();
    for (task, why) in [
        ("large", "over 64 MiB"),
        ("deep", "deeper than 120 levels"),
        ("reader", "deeper than 120 levels"),
    ] {
        let reason = reason_of(&store, &run, task);
        assert!(reason.contains(why), "{task}: {reason}");
        assert_eq!(ran_on(&store, &run, task), ["ann"], "{task}");
    }
    worker.abort();
    shop.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_task_that_brings_down_every_worker_ends_up_failing() {
    let shop = Shop::open(half_done(Arc::default(), false));
    let run = shop.start(json!({})).await;
    for turn in 1..=3 {
        let calls = Arc::new(AtomicUsize::new(0));
        let worker = shop.hire(&shop.ann, half_done(calls, true));
        let begun = |s: &Store| log(s, &run, "train").matches("half done").count();
        shop.until("the task to start", |s| begun(s) == turn).await;
        worker.abort();
        if turn < 3 {
            shop.until_lost(&run, "ann").await;
        }
    }
    assert_eq!(shop.end(&run).await, RunState::Failed);
    let reason = reason_of(&shop.see(), &run, "train");
    assert_eq!(reason, "the worker ann was lost");
    assert_eq!(ran_on(&shop.see(), &run, "train"), ["ann"; 3]);
    shop.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_task_waits_for_a_worker_with_the_same_code_and_a_key_that_may_work() {
    let flow = |version: &str| {
        let train = Task::new("train", |_| async { Ok(json!("done")) })
            .on("gpu")
            .version(version)
            // Which the wait does not use up.
            .timeout(Duration::from_millis(300));
        project(Flow::new("models").task(train))
    };
    let shop = Shop::open(flow("2"));
    let run = shop.start(json!({})).await;
    shop.until_logged(&run, "train", "waits for a worker with `gpu`")
        .await;
    let old = shop.hire(&shop.ann, flow("1"));
    shop.until_logged(
        &run,
        "train",
        "the same version of the task, which ann should get",
    )
    .await;
    let other_work = shop.hire_for("cpu", &shop.bob, flow("2"));
    // These two get no further than the door.
    let stranger = shop.hire(&Identity::generate().unwrap(), flow("2"));
    let operator = shop.hire(&shop.eve, flow("2"));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(shop.see().run_state(&run).unwrap(), Some(RunState::Running));
    let new = shop.hire(&shop.bob, flow("2"));
    assert_eq!(shop.end(&run).await, RunState::Succeeded);
    for worker in [old, other_work, stranger, operator, new] {
        worker.abort();
    }
    shop.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_instances_of_a_mapped_task_use_every_slot_and_no_more() {
    let (busy, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let flow = |busy: Arc<AtomicUsize>, most: Arc<AtomicUsize>| {
        let square = Task::new("square", move |ctx| {
            let (busy, most) = (Arc::clone(&busy), Arc::clone(&most));
            async move {
                most.fetch_max(busy.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(100)).await;
                busy.fetch_sub(1, Ordering::SeqCst);
                let n: u64 = ctx.input("n")?;
                Ok(json!(n * n))
            }
        });
        project(
            Flow::new("models")
                .task(Task::new("list", |_| async { Ok(json!([1, 2, 3, 4, 5])) }))
                .task(square.map(Map::over("list", "n")).on("gpu")),
        )
    };
    let shop = Shop::open(flow(Arc::default(), Arc::default()));
    let worker = Worker::new(shop.address.to_string(), shop.key)
        .identity(shop.ann.clone())
        .flow(flow(busy, Arc::clone(&most)))
        .takes(["gpu"])
        .slots(2);
    let worker = tokio::spawn(worker.run(CancellationToken::new()));
    let run = shop.start(json!({})).await;
    assert_eq!(shop.end(&run).await, RunState::Succeeded);
    let squares = shop.see().output(&run, "square").unwrap().unwrap();
    assert_eq!(squares, json!([1, 4, 9, 16, 25]));
    assert_eq!(most.load(Ordering::SeqCst), 2);
    worker.abort();
    shop.close().await;
}

#[tokio::test]
async fn without_workers_the_task_says_what_it_needs() {
    let store = TempStore::new();
    let task = Task::new("train", |_| async { Ok(Value::Null) }).on("gpu");
    let flow = Flow::new("models").task(task);
    let report = Engine::new(&store.0).run(&flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    let reason = reason_of(&Store::open(&store.0).unwrap(), &report.run_id, "train");
    assert!(reason.contains("a worker with `gpu`"), "{reason}");
}

#[tokio::test]
async fn the_store_says_which_workers_there_are_and_a_retired_one_gets_nothing_new() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let slow = Task::new("train", move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
        async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(json!("trained"))
        }
    });
    let flow = project(Flow::new("models").task(slow.on("gpu")));
    let shop = Shop::open(flow.clone());
    assert_eq!(shop.see().workers().unwrap(), []);
    let of = |s: &Store, name: &str| {
        let workers = s.workers().unwrap();
        workers.into_iter().find(|worker| worker.name == name)
    };
    let here = |s: &Store, name: &str| of(s, name).is_some_and(|worker| worker.slots == 1);

    let ann = shop.hire(&shop.ann, flow.clone());
    shop.until("ann", |s| here(s, "ann")).await;
    let first = shop.start(json!({})).await;
    let task = format!("{first}/train");
    shop.until("ann to be busy", |s| {
        of(s, "ann").unwrap().running == [task.clone()]
    })
    .await;

    // She finishes what she has, and nothing else is for her.
    assert!(shop.see().retire_worker("ann", "ops").unwrap());
    assert!(!shop.see().retire_worker("ann", "ops").unwrap());
    assert_eq!(shop.end(&first).await, RunState::Succeeded);
    let second = shop.start(json!({})).await;
    shop.until_logged(&second, "train", "waits for a worker")
        .await;
    let waits = shop.see().worker_waits(&second).unwrap();
    assert_eq!(
        (&*waits[0].task, &*waits[0].needs),
        ("train", "a worker with `gpu`")
    );
    let retired = of(&shop.see(), "ann").unwrap();
    assert!(retired.retired && retired.running.is_empty() && retired.slots == 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let bob = shop.hire(&shop.bob, flow);
    assert_eq!(shop.end(&second).await, RunState::Succeeded);
    assert_eq!(ran_on(&shop.see(), &second, "train"), ["bob"]);

    // One that waits and is cancelled does not wait any more.
    assert!(shop.see().retire_worker("bob", "ops").unwrap());
    let cancelled = shop.start(json!({})).await;
    shop.until("the third to wait", |s| {
        !s.worker_waits(&cancelled).unwrap().is_empty()
    })
    .await;
    shop.see()
        .request(&cancelled, Control::Cancel, Some("train"), "ops", None)
        .unwrap();
    shop.until("the third to be cancelled", |s| {
        s.worker_waits(&cancelled).unwrap().is_empty()
    })
    .await;
    assert_eq!(shop.end(&cancelled).await, RunState::Cancelled);

    // One that is turned off stays on the list, and one that returns works again.
    bob.abort();
    shop.until("bob to be gone", |s| of(s, "bob").unwrap().slots == 0)
        .await;
    assert!(shop.see().return_worker("ann").unwrap());
    assert!(!shop.see().return_worker("ann").unwrap());
    let third = shop.start(json!({})).await;
    assert_eq!(shop.end(&third).await, RunState::Succeeded);
    assert_eq!(ran_on(&shop.see(), &third, "train"), ["ann"]);
    ann.abort();
    shop.close().await;
}

/// Nothing happens for several times what the daemon waits to hear from a worker, first
/// without a task and then inside one.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_with_nothing_to_say_is_not_lost() {
    let quiet = Task::new("train", |_| async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        Ok(json!("trained"))
    });
    let flow = project(Flow::new("models").task(quiet.on("gpu")));
    let shop = Shop::with_silence(Duration::from_millis(600), flow.clone());
    let ann = shop.hire(&shop.ann, flow);
    shop.until("ann", |s| !s.workers().unwrap().is_empty())
        .await;
    for _ in 0..150 {
        assert_eq!(shop.see().workers().unwrap()[0].slots, 1);
        pause().await;
    }
    let run = shop.start(json!({})).await;
    assert_eq!(shop.end(&run).await, RunState::Succeeded);
    assert_eq!(ran_on(&shop.see(), &run, "train"), ["ann"]);
    ann.abort();
    shop.close().await;
}

#[tokio::test]
async fn waiting_for_a_worker_does_not_use_up_the_starts_of_a_pool() {
    let hour = Duration::from_secs(3600);
    let api = Pool::rate("api", 2, hour);
    let nothing = |_| async { Ok(Value::Null) };
    let flow = Flow::new("models")
        .task(Task::new("train", nothing).on("gpu").pool(api.clone()))
        .task(Task::new("first", |_| async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            Ok(Value::Null)
        }))
        .task(Task::new("ask", nothing).after(["first"]).pool(api));
    let shop = Shop::open(project(flow));
    let run = shop.start(json!({})).await;
    let done = |s: &Store| {
        let tasks = s.task_states(&run).unwrap();
        (tasks.iter()).any(|t| t.task == "ask" && t.state == TaskState::Done)
    };
    shop.until("the task that needs no worker", done).await;
    shop.close().await;
}
