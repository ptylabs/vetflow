//! `vetflow workers` on the store of a daemon that has one.

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use serde_json::{Value, json};
use vetflow_core::remote::{Guest, Identity, Known, Role};
use vetflow_core::{CancellationToken, Daemon, Engine, Flow, Store, Task, Worker, Workers};

fn vetflow(store: &Path, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_vetflow"))
        .arg("--store")
        .arg(store)
        .arg("workers")
        .args(args)
        .output()
        .unwrap();
    let text = [out.stdout, out.stderr].concat();
    (out.status.success(), String::from_utf8(text).unwrap())
}

/// The list once it says `state` of the only worker.
async fn until(store: &Path, state: &str) -> String {
    let mut list = String::new();
    for _ in 0..500 {
        list = vetflow(store, &[]).1;
        let row = list.lines().nth(1).unwrap_or_default();
        if row.split_whitespace().nth(1) == Some(state) {
            return list;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("never {state}: {list}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_is_listed_with_its_tasks_and_retired_before_it_is_turned_off() {
    let folder = tempfile::tempdir().unwrap();
    let store = folder.path().join("work.db");
    let go_on = CancellationToken::new();
    let waiting = go_on.clone();
    let train = Task::new("train", move |_| {
        let waiting = waiting.clone();
        async move {
            waiting.cancelled().await;
            Ok(json!("trained"))
        }
    });
    let flow = Flow::new("models")
        .in_project("models")
        .task(train.on("gpu"));

    let free = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap();
    drop(free);
    let [daemon_key, ann] = [(); 2].map(|()| Identity::generate().unwrap());
    let known = Known {
        hosts: BTreeMap::new(),
        allowed: BTreeMap::from([(
            "ann".into(),
            Guest {
                key: ann.public_key(),
                roles: vec![Role::Worker],
                takes: Some(vec!["gpu".into()]),
            },
        )]),
    };
    let worker = Worker::new(address.to_string(), daemon_key.public_key())
        .identity(ann)
        .flow(flow.clone())
        .takes(["gpu", "cpu"]);
    let stop = CancellationToken::new();
    let daemon = Daemon::new(Engine::new(&store).poll_interval(Duration::from_millis(10)))
        .tick(Duration::from_millis(20))
        .flow(flow, [])
        .workers(Workers::with_keys(address, daemon_key, known));
    Store::open(&store).unwrap();
    assert!(vetflow(&store, &[]).1.contains("no worker has connected"));
    let daemon = tokio::spawn(daemon.run(stop.clone()));
    let worker = tokio::spawn(worker.run(CancellationToken::new()));

    let list = until(&store, "free").await;
    assert!(list.contains(&address.to_string()), "{list}");
    assert!(!list.contains("cpu"), "nobody let it take those: {list}");
    let run = Store::open(&store)
        .unwrap()
        .start("models", "models", &json!({}), "tester", false)
        .unwrap();
    let list = until(&store, "busy").await;
    assert!(
        list.contains("1/1") && list.contains(&format!("{run}/train")),
        "{list}"
    );

    let (ok, said) = vetflow(&store, &["--retire", "anne"]);
    assert!(!ok && said.contains("there is ann"), "{said}");
    let (_, said) = vetflow(&store, &["--retire", "ann"]);
    assert!(said.contains(&format!("still has {run}/train")), "{said}");
    until(&store, "retiring").await;
    go_on.cancel();
    until(&store, "retired").await;
    let run = Store::open(&store)
        .unwrap()
        .start("models", "models", &json!({}), "tester", true)
        .unwrap();
    let mut shown = String::new();
    for _ in 0..500 {
        let out = Command::new(env!("CARGO_BIN_EXE_vetflow"))
            .arg("--store")
            .arg(&store)
            .args(["show", &run])
            .output()
            .unwrap();
        shown = String::from_utf8(out.stdout).unwrap();
        if shown.contains(" for a worker with `gpu`") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(shown.contains("train has waited "), "{shown}");
    let list: Value = serde_json::from_str(&vetflow(&store, &["--json"]).1).unwrap();
    assert_eq!(
        (&list[0]["retired"], &list[0]["running"]),
        (&json!(true), &json!([]))
    );
    let (_, said) = vetflow(&store, &["--return", "ann"]);
    assert!(said.contains("gets tasks again"), "{said}");
    until(&store, "free").await;

    worker.abort();
    until(&store, "gone").await;
    stop.cancel();
    daemon.await.unwrap().unwrap();
}
