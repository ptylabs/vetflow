//! Flows that start when someone sends an event.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use tokio::task::JoinHandle;
use vetflow_core::{
    CancellationToken, Daemon, Engine, Error, Event, Flow, Overlap, RunFilter, Schedule, Store,
    Task,
};

/// The data of the events whose run executed, in order.
type Got = Arc<Mutex<Vec<Value>>>;

fn flow(name: &str, got: &Got) -> Flow {
    let got = got.clone();
    Flow::new(name)
        .in_project("shop")
        .task(Task::new("note", move |ctx| {
            let got = got.clone();
            async move {
                got.lock().unwrap().push(ctx.params["event"].clone());
                Ok(Value::Null)
            }
        }))
}

struct Running(CancellationToken, JoinHandle<Result<(), Error>>);

impl Running {
    /// Starts a daemon and waits until it has its flows and schedules.
    async fn start(store: &TempStore, flows: Vec<(Flow, Schedule)>) -> Self {
        let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
        let mut daemon = Daemon::new(engine).tick(Duration::from_millis(20));
        for (flow, schedule) in flows {
            daemon = daemon.flow(flow, [schedule]);
        }
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(daemon.run(shutdown.clone()));
        let s = Store::open(&store.0).unwrap();
        until("the daemon to start", || {
            !s.served_flows().unwrap().is_empty()
        })
        .await;
        Self(shutdown, task)
    }

    async fn stop(self) {
        self.0.cancel();
        self.1.await.unwrap().unwrap();
    }
}

async fn until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..1_000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

fn send(store: &TempStore, project: &str, name: &str, data: Value) {
    let mut s = Store::open(&store.0).unwrap();
    s.send_event(project, &Event::new(name).data(data), "ana")
        .unwrap();
}

#[tokio::test]
async fn each_event_starts_one_run_of_each_flow_also_when_no_daemon_ran() {
    let store = TempStore::new();
    let (invoices, ledger) = (Got::default(), Got::default());
    let flows = || {
        let created = || Schedule::on_event("invoice.created");
        vec![
            (flow("invoices", &invoices), created()),
            (flow("ledger", &ledger), created()),
        ]
    };
    // Nobody was listening yet.
    send(&store, "shop", "invoice.created", json!(0));

    let daemon = Running::start(&store, flows()).await;
    for (project, name) in [("shop", "invoice.paid"), ("other", "invoice.created")] {
        send(&store, project, name, json!("not this one"));
    }
    for n in 1..=5 {
        send(&store, "shop", "invoice.created", json!({ "n": n }));
    }
    until("five runs of each", || {
        invoices.lock().unwrap().len() >= 5 && ledger.lock().unwrap().len() >= 5
    })
    .await;
    daemon.stop().await;

    send(&store, "shop", "invoice.created", json!({ "n": 6 }));
    let daemon = Running::start(&store, flows()).await;
    until("the sixth", || {
        invoices.lock().unwrap().len() >= 6 && ledger.lock().unwrap().len() >= 6
    })
    .await;
    // Time to start one more than it should.
    tokio::time::sleep(Duration::from_millis(100)).await;
    daemon.stop().await;

    let sent: Vec<Value> = (1..=6).map(|n| json!({ "n": n })).collect();
    assert_eq!(*invoices.lock().unwrap(), sent);
    assert_eq!(*ledger.lock().unwrap(), sent);
    let s = Store::open(&store.0).unwrap();
    let run = &s.runs(1, RunFilter::default()).unwrap()[0].id;
    let why = s.history(run).unwrap().remove(0).reason.unwrap();
    assert_eq!(why, "on event invoice.created {}");
}

#[tokio::test]
async fn an_event_schedule_skips_and_ends_like_any_other() {
    let store = TempStore::new();
    let got = Got::default();
    let order = Schedule::on_event("order")
        .params(json!({ "shop": "north" }))
        .on_overlap(Overlap::Allow)
        .max_runs(2);
    let past = Schedule::on_event("order").until("2020-01-01").unwrap();
    let late = Got::default();
    let flows = vec![(flow("orders", &got), order), (flow("late", &late), past)];
    let daemon = Running::start(&store, flows).await;
    for n in 0..4 {
        send(&store, "shop", "order", json!(n));
    }
    let s = Store::open(&store.0).unwrap();
    until("both to end", || {
        s.schedules()
            .unwrap()
            .iter()
            .all(|it| it.ended_at.is_some())
    })
    .await;
    until("two runs", || got.lock().unwrap().len() == 2).await;
    daemon.stop().await;

    assert!(late.lock().unwrap().is_empty());
    let runs = s.runs(10, RunFilter::default()).unwrap();
    assert_eq!(runs.len(), 2);
    // They may overlap, so either can be the first in the list.
    let params: Vec<_> = runs.iter().map(|run| s.params(&run.id).unwrap()).collect();
    for n in 0..2 {
        let of_event = json!({ "shop": "north", "event": n });
        assert!(params.contains(&of_event), "{params:?}");
    }
    let why: Vec<_> = s
        .schedules()
        .unwrap()
        .into_iter()
        .map(|it| it.ended_why.unwrap())
        .collect();
    assert_eq!(
        why,
        ["it was set until 2020-01-01", "it has started 2 runs"]
    );
}

#[tokio::test]
async fn the_data_of_an_event_is_sealed_and_goes_with_its_run() {
    let store = TempStore::in_file();
    let got = Got::default();
    let flows = vec![(flow("orders", &got), Schedule::on_event("order"))];
    let daemon = Running::start(&store, flows).await;
    send(&store, "shop", "order", json!("the secret of ana"));
    let mut s = Store::open(&store.0).unwrap();
    until("the run to end", || {
        let runs = s.runs(1, RunFilter::default()).unwrap();
        runs.first()
            .is_some_and(|run| run.state.is_some_and(|state| state.is_terminal()))
    })
    .await;
    daemon.stop().await;
    s.rotate_key().unwrap();
    send(&store, "shop", "order", json!("sent after the key changed"));

    let raw = rusqlite::Connection::open(&store.0).unwrap();
    let stored = |raw: &rusqlite::Connection| -> Vec<Vec<u8>> {
        let mut rows = raw.prepare("SELECT data FROM events ORDER BY seq").unwrap();
        rows.query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    let before = stored(&raw);
    assert_eq!(before.len(), 2);
    assert!(
        !before
            .iter()
            .any(|data| data.windows(6).any(|part| part == b"secret"))
    );

    let run = s.runs(1, RunFilter::default()).unwrap().remove(0).id;
    s.shred(&run).unwrap();
    assert_eq!(stored(&raw), before[1..]);

    let daemon = Running::start(
        &store,
        vec![(flow("orders", &got), Schedule::on_event("order"))],
    )
    .await;
    until("the second", || got.lock().unwrap().len() == 2).await;
    daemon.stop().await;
    let pruned = s.prune(i64::MAX, false).unwrap();
    assert_eq!(pruned.events, 1);
    assert!(stored(&raw).is_empty());
}

#[test]
fn an_event_that_cannot_be_kept_is_refused() {
    let store = TempStore::new();
    let mut s = Store::open(&store.0).unwrap();
    let nameless = s.send_event("shop", &Event::new(""), "ana");
    assert_eq!(
        nameless.unwrap_err().to_string(),
        "invalid event without a name"
    );
    let mut deep = Value::Null;
    for _ in 0..200 {
        deep = json!([deep]);
    }
    let refused = s.send_event("shop", &Event::new("deep").data(deep), "ana");
    assert!(matches!(refused, Err(Error::TooDeep(_))), "{refused:?}");
}
