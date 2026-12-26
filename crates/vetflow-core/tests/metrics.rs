//! The endpoint for Prometheus, read over HTTP while a daemon works.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
mod common;

use common::TempStore;
use vetflow_core::{
    CancellationToken, Daemon, Engine, Error, Flow, Map, Schedule, Store, Task, TaskError,
};

fn free_address() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

async fn ask(address: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer
}

async fn metrics(address: SocketAddr) -> String {
    let answer = ask(address, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert!(head.contains(&format!("Content-Length: {}", body.len())));
    body.to_owned()
}

fn daemon(store: &TempStore) -> Daemon {
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    Daemon::new(engine).tick(Duration::from_millis(20))
}

fn flow(tried: &'static AtomicU32) -> Flow {
    let list = Task::new("list", |_| async { Ok(json!([1, 2, 3])) });
    let each = Task::new("each", |ctx| async move { ctx.input::<Value>("item") });
    let flaky = Task::new("flaky", move |_| async move {
        match tried.fetch_add(1, Ordering::SeqCst) {
            0 => Err(TaskError::msg("a secret reason")),
            _ => Ok(Value::Null),
        }
    });
    Flow::new("report")
        .in_project("p\"1")
        .task(list)
        .task(each.map(Map::over("list", "item")))
        .task(flaky.retries(1).retry_delay(Duration::from_millis(1)))
}

#[tokio::test]
async fn prometheus_reads_what_the_flows_of_the_daemon_did() {
    static TRIED: AtomicU32 = AtomicU32::new(0);
    let (store, address) = (TempStore::new(), free_address());
    let engine = Engine::new(&store.0);
    // Neither what was there before nor another flow counts.
    static BEFORE: AtomicU32 = AtomicU32::new(1);
    engine.run(&flow(&BEFORE), json!({})).await.unwrap();

    let shutdown = CancellationToken::new();
    let once = Schedule::cron("0 0 1 1 *", "UTC").unwrap();
    let work = daemon(&store)
        .flow(flow(&TRIED), [once])
        .metrics(address)
        .run(shutdown.clone());
    let work = tokio::spawn(work);
    while TcpStream::connect(address).await.is_err() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let of_flow = r#"project="p\"1",flow="report""#;
    let has = |text: &str, line: String| {
        assert!(text.lines().any(|l| l == line), "no {line} in\n{text}");
    };
    let first = metrics(address).await;
    has(&first, format!("vetflow_runs_started_total{{{of_flow}}} 0"));
    has(
        &first,
        format!("vetflow_runs_ended_total{{{of_flow},state=\"failed\"}} 0"),
    );

    let other = Flow::new("other").task(Task::new("a", |_| async { Ok(Value::Null) }));
    engine.run(&other, json!({})).await.unwrap();
    engine.run(&flow(&TRIED), json!({})).await.unwrap();

    let text = metrics(address).await;
    has(&text, format!("vetflow_runs_started_total{{{of_flow}}} 1"));
    has(
        &text,
        format!("vetflow_runs_ended_total{{{of_flow},state=\"succeeded\"}} 1"),
    );
    let attempts = |task: &str, result: &str, count: u32| {
        format!(
            "vetflow_task_attempts_total{{{of_flow},task=\"{task}\",result=\"{result}\"}} {count}"
        )
    };
    has(&text, attempts("each", "succeeded", 3));
    has(&text, attempts("flaky", "retried", 1));
    has(&text, attempts("flaky", "succeeded", 1));
    let of_each = format!("{of_flow},task=\"each\"");
    has(
        &text,
        format!("vetflow_task_duration_seconds_bucket{{{of_each},le=\"+Inf\"}} 3"),
    );
    has(
        &text,
        format!("vetflow_task_duration_seconds_count{{{of_each}}} 3"),
    );
    has(&text, format!("vetflow_tasks_running{{{of_flow}}} 0"));
    let next = format!("vetflow_next_run_timestamp_seconds{{{of_flow}}} ");
    assert!(text.lines().any(|line| line.starts_with(&next)), "{text}");
    assert!(
        !text.contains("other") && !text.contains("secret"),
        "{text}"
    );
    // Reading does not count anything twice.
    assert_eq!(metrics(address).await, text);

    let missing = ask(address, "GET / HTTP/1.1\r\n\r\n").await;
    assert!(missing.starts_with("HTTP/1.1 404"), "{missing}");
    let post = ask(address, "POST /metrics HTTP/1.1\r\n\r\n").await;
    assert!(post.starts_with("HTTP/1.1 405"), "{post}");
    shutdown.cancel();
    work.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_running_task_shows_while_it_runs() {
    let (store, address) = (TempStore::new(), free_address());
    drop(Store::open(&store.0).unwrap());
    let shutdown = CancellationToken::new();
    let slow = Task::new("slow", |_| async {
        std::future::pending::<()>().await;
        Ok(Value::Null)
    });
    let flow = Flow::new("f").in_project("p").task(slow);
    let schedule = Schedule::every(Duration::from_secs(3_600));
    let work = daemon(&store)
        .flow(flow, [schedule])
        .metrics(address)
        .grace(Duration::ZERO)
        .run(shutdown.clone());
    let work = tokio::spawn(work);
    let running = async {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            if TcpStream::connect(address).await.is_ok()
                && metrics(address)
                    .await
                    .contains("vetflow_tasks_running{project=\"p\",flow=\"f\"} 1")
            {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .unwrap();
    shutdown.cancel();
    work.await.unwrap().unwrap();
}

#[tokio::test]
async fn an_address_in_use_stops_the_daemon() {
    let store = TempStore::new();
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap();
    let work = daemon(&store)
        .metrics(address)
        .run(CancellationToken::new());
    let refused = work.await;
    assert!(
        matches!(&refused, Err(Error::Metrics(why)) if why.contains(&address.to_string())),
        "{refused:?}"
    );
}
