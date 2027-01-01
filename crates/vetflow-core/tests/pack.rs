//! A finished run taken from the store where it ran to the one of someone else.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
mod common;

use common::TempStore;
use vetflow_core::remote::Identity;
use vetflow_core::{
    After, Backfill, Budget, CancellationToken, Control, Daemon, Engine, Error, Flow, OnReject,
    Outcome, Replay, RunState, Schedule, Signers, Store, Task, TaskError, TaskState, Usage,
    Verdict,
};

/// What only who may read the run should see.
const PRIVATE: [&str; 7] = [
    "private param",
    "private output",
    "private line",
    "private request",
    "private answer",
    "private feedback",
    "private reason",
];

/// It leaves something in every table: a log, a step, a rejection, a person who approves
/// and a task that fails. `fixed` is the same flow once its owner has found out why.
fn flow(fixed: bool) -> Flow {
    let read = Task::new("read", |ctx| async move {
        ctx.log("private line");
        // More than one message of the handshake can hold.
        Ok(json!(["private output", "x".repeat(200_000)]))
    })
    .version("1")
    .labels(["personal"])
    .cache(true);
    let ask = Task::new("ask", |ctx| async move {
        let round = ctx.feedback.len();
        let request = format!("private request {round}");
        let answer: String = ctx
            .step("model", request, |_, step| async move {
                step.record_usage(Usage::tokens(100, 20).with_cost(0.25));
                Ok(format!("private answer {round}"))
            })
            .await?;
        Ok(json!(answer))
    })
    .version("1")
    .after(["read"])
    .budget(Budget::new().steps(10))
    .verify("second", |ctx| async move {
        Ok(match ctx.output.as_str() {
            Some("private answer 1") => Verdict::Pass,
            _ => Verdict::Reject("private feedback".into()),
        })
    })
    .on_reject(OnReject::Repair(1))
    .approve("editors");
    let load = Task::new("load", move |ctx| async move {
        if fixed {
            return Ok(ctx.inputs["ask"].clone());
        }
        Err(TaskError::msg("private reason"))
    })
    .version("1")
    .after(["ask"]);
    Flow::new("report")
        .in_project("shop")
        .task(read)
        .task(ask)
        .task(load)
}

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

fn open(store: &TempStore) -> Store {
    Store::open(&store.0).unwrap()
}

/// A run of [`flow`] that failed.
async fn failed_run(store: &TempStore) -> String {
    let engine = engine(store);
    let params = json!({"day": "private param"});
    let waits = engine.run(&flow(false), params).await.unwrap();
    assert_eq!(waits.state, RunState::Waiting);
    open(store)
        .request(&waits.run_id, Control::Approve, Some("ask"), "ana", None)
        .unwrap();
    let ended = engine.resume(&flow(false), &waits.run_id).await.unwrap();
    assert_eq!(ended.state, RunState::Failed);
    waits.run_id
}

fn packed(store: &TempStore, run: &str, to: &Identity) -> String {
    let mut out = Vec::new();
    open(store)
        .pack(run, &to.public_key(), "ann", &mut out)
        .unwrap();
    String::from_utf8(out).unwrap()
}

/// The store of someone else, who knows who packs the runs.
fn unpack(store: &TempStore, own: &Identity, text: &str) -> Result<String, Error> {
    let known = Signers::of_user().unwrap();
    open(store)
        .signed_by(own.clone())
        .unpack(text.as_bytes(), &known)
}

fn without_seq(mut entries: Value) -> Value {
    for entry in entries.as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("seq");
    }
    entries
}

/// All that a store tells of a run, without the numbers of its rows.
fn all_of(store: &Store, run: &str) -> Value {
    let per_task = ["read", "ask", "load"].map(|task| {
        let logs: Vec<String> = store
            .logs(run, task, None, 0)
            .unwrap()
            .into_iter()
            .map(|log| log.line)
            .collect();
        let steps = without_seq(json!(store.steps(run, task).unwrap()));
        json!([store.output(run, task).unwrap(), logs, steps])
    });
    json!({
        "params": store.params(run).unwrap(),
        "history": without_seq(json!(store.history(run).unwrap())),
        "tasks": per_task,
        "verdicts": without_seq(json!(store.verdicts(run).unwrap())),
        "budgets": store.budgets(run).unwrap(),
        "dependencies": store.dependencies(run).unwrap(),
    })
}

#[tokio::test]
async fn a_run_arrives_whole_and_its_history_can_be_verified() {
    let (there, here) = (TempStore::new(), TempStore::new());
    let own = Identity::generate().unwrap();
    // So that the same row has another number in each store.
    engine(&here).run(&flow(false), json!({})).await.unwrap();
    let run = failed_run(&there).await;
    assert_eq!(
        unpack(&here, &own, &packed(&there, &run, &own)).unwrap(),
        run
    );

    let (there, here) = (open(&there), open(&here));
    let told = all_of(&here, &run);
    assert_eq!(told, all_of(&there, &run));
    for private in PRIVATE {
        assert!(told.to_string().contains(private), "{private}");
    }
    let known = Signers::of_user().unwrap();
    assert_eq!(here.verify(&run).unwrap(), None);
    assert_eq!(here.check_signatures(&run, &known).unwrap(), None);
    let pulled = here.run_info(&run).unwrap().pulled.unwrap();
    assert_eq!(pulled.from, Identity::of_user().unwrap().public_key());
    assert_eq!(there.run_info(&run).unwrap().pulled, None);

    let copies = there.copies(&run).unwrap();
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].actor, "ann");
    assert_eq!(copies[0].key, own.public_key());
    assert!(here.copies(&run).unwrap().is_empty());
}

#[tokio::test]
async fn what_travels_and_what_is_stored_say_nothing_of_the_content() {
    let (there, here) = (TempStore::in_file(), TempStore::in_file());
    let own = Identity::generate().unwrap();
    let run = failed_run(&there).await;
    let text = packed(&there, &run, &own);
    unpack(&here, &own, &text).unwrap();

    let mut lines = text.lines();
    assert_eq!(lines.next(), Some("vetflow run 1"));
    let bytes: Vec<u8> = lines
        .flat_map(|line| (0..line.len()).step_by(2).map(|i| &line[i..i + 2]))
        .map(|pair| u8::from_str_radix(pair, 16).unwrap())
        .collect();
    let mut stored = std::fs::read(&here.0).unwrap();
    stored.extend(std::fs::read(format!("{}-wal", here.0.display())).unwrap_or_default());
    let has = |bytes: &[u8], text: &str| bytes.windows(text.len()).any(|w| w == text.as_bytes());
    for secret in PRIVATE {
        assert!(!has(&bytes, secret), "`{secret}` travels");
        assert!(!has(&stored, secret), "`{secret}` is stored");
    }
    // Not even which run it is, or what its tasks are called.
    assert!(!has(&bytes, &run) && !has(&bytes, "shop"));
    assert!(has(&stored, &run), "the search finds what is there");
}

#[tokio::test]
async fn only_its_owner_opens_it_and_only_whole_and_from_someone_known() {
    let (there, here) = (TempStore::new(), TempStore::new());
    let (own, other) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let run = failed_run(&there).await;
    let text = packed(&there, &run, &own);
    let nothing_here = || open(&here).run_info(&run).is_err();

    let err = unpack(&here, &other, &text).unwrap_err().to_string();
    assert!(err.contains("cannot be read with your key"), "{err}");

    let lines: Vec<&str> = text.lines().collect();
    for end in 0..lines.len() {
        let cut = lines[..end].join("\n");
        assert!(unpack(&here, &own, &cut).is_err(), "cut at line {end}");
    }
    for i in 0..lines.len() {
        let mut changed = lines.clone();
        let flipped = match changed[i].strip_suffix('0') {
            Some(rest) => format!("{rest}1"),
            None => format!("{}0", &changed[i][..changed[i].len() - 1]),
        };
        changed[i] = &flipped;
        assert!(
            unpack(&here, &own, &changed.join("\n")).is_err(),
            "changed line {i}"
        );
    }
    let mut swapped = lines.clone();
    swapped.swap(3, 4);
    assert!(unpack(&here, &own, &swapped.join("\n")).is_err());
    assert!(unpack(&here, &own, "something else\n").is_err());

    let stranger = open(&there).signed_by(other.clone());
    let mut out = Vec::new();
    stranger
        .pack(&run, &own.public_key(), "ann", &mut out)
        .unwrap();
    let err = unpack(&here, &own, std::str::from_utf8(&out).unwrap()).unwrap_err();
    let key = other.public_key().to_string();
    assert!(err.to_string().contains(&key), "{err}");
    assert!(nothing_here());

    unpack(&here, &own, &text).unwrap();
    let err = unpack(&here, &own, &text).unwrap_err().to_string();
    assert!(err.contains("already here"), "{err}");
}

/// Its end is the newest one of the flow, so whatever looks at the last run would find it.
#[tokio::test]
async fn nothing_counts_it_as_a_run_of_this_store() {
    let (there, here) = (TempStore::new(), TempStore::new());
    let own = Identity::generate().unwrap();
    // How many earlier outputs its verifier sees each time.
    let seen: Arc<Mutex<Vec<usize>>> = Arc::default();
    let simple = || {
        let seen = seen.clone();
        let task = Task::new("t", |_| async { Ok(json!(1)) })
            .version("1")
            .cache(true)
            .verify("earlier", move |ctx| {
                let seen = seen.clone();
                async move {
                    let earlier = ctx.earlier(9, &[]).await?;
                    seen.lock().unwrap().push(earlier.len());
                    Ok(Verdict::Pass)
                }
            });
        let then = Task::new("then", |_| async { Ok(json!(2)) });
        Flow::new("day")
            .in_project("shop")
            .task(task)
            .task(then.after_changed(["t"]))
    };
    let after = After::new("day", Outcome::Succeeded);
    let follows = Flow::new("next")
        .in_project("shop")
        .task(Task::new("t", |_| async { Ok(json!(2)) }));
    let look = async || {
        let stop = CancellationToken::new();
        let end = stop.clone();
        let schedule = Schedule::after(after.clone());
        let daemon = Daemon::new(engine(&here)).flow(follows.clone(), [schedule]);
        let works = tokio::spawn(async move { daemon.run(end).await });
        tokio::time::sleep(Duration::from_millis(400)).await;
        stop.cancel();
        works.await.unwrap().unwrap();
    };
    // The schedule begins to look.
    look().await;

    let backfill = Backfill::new("2026-11-01", "2026-11-01", "1d").unwrap();
    let day = || backfill.intervals()[0].params.clone();
    let bring = async || {
        let run = engine(&there).run(&simple(), day()).await.unwrap().run_id;
        unpack(&here, &own, &packed(&there, &run, &own)).unwrap()
    };
    let run = bring().await;
    look().await;
    let store = open(&here);
    let runs = store.runs(10, Default::default()).unwrap();
    assert_eq!(runs.len(), 1, "the schedule started nothing");
    assert_eq!(runs[0].pulled, store.run_info(&run).unwrap().pulled);
    assert!(store.projects_of("day").unwrap().is_empty());
    assert_eq!(store.stats("shop", "day", None).unwrap().runs, 0);

    let covered = store.covered("shop", "day", &backfill).unwrap();
    assert!(covered[0].run.is_none());

    // The cache would have given its output.
    let first = engine(&here).run(&simple(), day()).await.unwrap();
    let history = store.history(&first.run_id).unwrap();
    assert!(
        history
            .iter()
            .any(|e| e.state == "running" && e.task.as_deref() == Some("t"))
    );
    assert_eq!(store.stats("shop", "day", None).unwrap().runs, 1);

    // The last run to compare with is still the one of here.
    bring().await;
    let second = engine(&here).run(&simple(), day()).await;
    assert_eq!(second.unwrap().tasks["then"], TaskState::Skipped);
    // Once there and once here, and then the cache had it.
    assert_eq!(*seen.lock().unwrap(), [0, 0]);
}

#[tokio::test]
async fn it_never_goes_on_but_it_can_be_replayed() {
    let (there, here) = (TempStore::new(), TempStore::new());
    let own = Identity::generate().unwrap();
    let run = failed_run(&there).await;
    unpack(&here, &own, &packed(&there, &run, &own)).unwrap();

    let retry = open(&here).request(&run, Control::Retry, Some("load"), "ana", None);
    let err = retry.unwrap_err().to_string();
    assert!(err.contains("ran on another machine"), "{err}");

    let from_load = Replay::new().from("load");
    let again = engine(&here).replay(&flow(true), &run, from_load).await;
    let again = again.unwrap();
    assert_eq!(again.state, RunState::Succeeded);
    assert_eq!(again.outputs["load"], "private answer 1");
    assert_eq!(open(&here).verify(&again.run_id).unwrap(), None);

    // From the beginning it takes the answer of the step, and waits for a person again.
    let whole = engine(&here).replay(&flow(true), &run, Replay::new()).await;
    let whole = whole.unwrap();
    assert_eq!(whole.state, RunState::Waiting);
}

#[tokio::test]
async fn only_a_run_that_ended_and_can_be_read_is_packed() {
    let store = TempStore::new();
    let to = Identity::generate().unwrap().public_key();
    let pack = |run: &str| open(&store).pack(run, &to, "ann", std::io::sink());

    let waits = engine(&store).run(&flow(false), json!({})).await.unwrap();
    assert!(matches!(pack(&waits.run_id), Err(Error::RunNotFinished(_))));
    let ended = failed_run(&store).await;
    open(&store).shred(&ended).unwrap();
    assert!(matches!(pack(&ended), Err(Error::RunKeyGone(_))));
    assert!(open(&store).copies(&ended).unwrap().is_empty());
}

/// Pruning a run takes the record of its copies with it.
#[tokio::test]
async fn both_sides_can_delete_it() {
    let (there, here) = (TempStore::new(), TempStore::new());
    let own = Identity::generate().unwrap();
    let run = failed_run(&there).await;
    unpack(&here, &own, &packed(&there, &run, &own)).unwrap();
    for store in [&there, &here] {
        assert_eq!(open(store).prune(i64::MAX, false).unwrap().runs, 1);
        assert!(open(store).run_info(&run).is_err());
    }
}

#[tokio::test]
async fn a_history_that_someone_changed_does_not_come_in() {
    let (there, here) = (TempStore::in_file(), TempStore::new());
    let own = Identity::generate().unwrap();
    let run = failed_run(&there).await;
    let changed = rusqlite::Connection::open(&there.0).unwrap();
    let sql = "UPDATE transitions SET actor = 'user:bob' WHERE actor = 'user:ana'";
    assert_eq!(changed.execute(sql, []).unwrap(), 1);

    let err = unpack(&here, &own, &packed(&there, &run, &own)).unwrap_err();
    assert!(err.to_string().contains("is not intact"), "{err}");
    assert!(open(&here).run_info(&run).is_err());
}
