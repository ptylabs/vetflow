mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{
    Content, Control, Engine, Error, Flow, OnReject, RunState, Store, Task, TaskError, Verdict,
};

const PARAM_MARK: &str = "param-mark-4f1c9e";
const OUTPUT_MARK: &str = "output-mark-8d27b0";
const LOG_MARK: &str = "log-mark-51ac03";
const ERROR_MARK: &str = "error-mark-c7e29d";
const FEEDBACK_MARK: &str = "feedback-mark-0b6f4a";
const PERSON_MARK: &str = "person-mark-93d1e8";

/// Every byte SQLite keeps for the store, including what still sits in the
/// write-ahead log.
fn raw_store(store: &TempStore) -> Vec<u8> {
    let mut bytes = std::fs::read(&store.0).unwrap();
    if let Ok(wal) = std::fs::read(format!("{}-wal", store.0.display())) {
        bytes.extend(wal);
    }
    bytes
}

fn contains(haystack: &[u8], needle: impl AsRef<[u8]>) -> bool {
    let needle = needle.as_ref();
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// The output hash a task's `done` transition points at.
fn output_of(store: &Store, run_id: &str, task: &str) -> String {
    store
        .history(run_id)
        .unwrap()
        .into_iter()
        .find(|e| e.task.as_deref() == Some(task) && e.state == "done")
        .and_then(|e| e.output)
        .unwrap()
}

/// A cached task that counts how many times its body ran.
fn counted(runs: &Arc<AtomicUsize>) -> Flow {
    let runs = runs.clone();
    Flow::new("f").task(
        Task::new("t", move |_| {
            runs.fetch_add(1, Ordering::SeqCst);
            async move { Ok(json!(OUTPUT_MARK)) }
        })
        .cache(true),
    )
}

#[tokio::test]
async fn params_and_outputs_are_not_in_the_store_file_in_plain_text() {
    let store = TempStore::in_file();
    let flow = Flow::new("f").task(Task::new("t", |_| async { Ok(json!(OUTPUT_MARK)) }));
    let report = Engine::new(&store.0)
        .run(&flow, json!({ "mark": PARAM_MARK }))
        .await
        .unwrap();

    let raw = raw_store(&store);
    assert!(!contains(&raw, PARAM_MARK), "params are sealed");
    assert!(!contains(&raw, OUTPUT_MARK), "outputs are sealed");
    let plain_id = blake3::hash(json!(OUTPUT_MARK).to_string().as_bytes()).to_hex();
    assert!(
        !contains(&raw, plain_id.as_str()),
        "an output's id does not tell what it holds"
    );

    // With the key they read back as they were.
    let s = Store::open(&store.0).unwrap();
    assert_eq!(
        s.params(&report.run_id).unwrap(),
        json!({ "mark": PARAM_MARK })
    );
    let hash = output_of(&s, &report.run_id, "t");
    assert_eq!(
        s.get_blob(&report.run_id, &hash).unwrap(),
        json!(OUTPUT_MARK)
    );
}

#[tokio::test]
async fn a_cache_hit_keeps_its_own_copy_under_the_new_runs_key() {
    let store = TempStore::in_file();
    let engine = Engine::new(&store.0);
    let runs = Arc::new(AtomicUsize::new(0));
    let first = engine.run(&counted(&runs), json!({})).await.unwrap();
    let second = engine.run(&counted(&runs), json!({})).await.unwrap();
    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "the second run is a cache hit"
    );
    assert_eq!(second.outputs["t"], json!(OUTPUT_MARK));

    let conn = rusqlite::Connection::open(&store.0).unwrap();
    let copies: Vec<(String, Vec<u8>)> = conn
        .prepare("SELECT run_id, data FROM blobs ORDER BY run_id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let owners: Vec<&str> = copies.iter().map(|(run, _)| run.as_str()).collect();
    assert_eq!(owners, [first.run_id.as_str(), second.run_id.as_str()]);
    assert_ne!(
        copies[0].1, copies[1].1,
        "each copy is sealed with its run's key"
    );
    let cached_in: String = conn
        .query_row("SELECT run_id FROM cache", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        cached_in, second.run_id,
        "the cache points at the newest copy"
    );

    // The first run can go without taking the cache with it.
    conn.execute("DELETE FROM run_keys WHERE run_id = ?1", [&first.run_id])
        .unwrap();
    engine.run(&counted(&runs), json!({})).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1, "still a cache hit");
}

#[tokio::test]
async fn a_cached_output_whose_run_key_is_gone_is_computed_again() {
    let store = TempStore::in_file();
    let engine = Engine::new(&store.0);
    let runs = Arc::new(AtomicUsize::new(0));
    let first = engine.run(&counted(&runs), json!({})).await.unwrap();

    let conn = rusqlite::Connection::open(&store.0).unwrap();
    conn.execute("DELETE FROM run_keys WHERE run_id = ?1", [&first.run_id])
        .unwrap();
    let s = Store::open(&store.0).unwrap();
    let hash = output_of(&s, &first.run_id, "t");
    assert!(matches!(
        s.get_blob(&first.run_id, &hash),
        Err(Error::RunKeyGone(_))
    ));

    let again = engine.run(&counted(&runs), json!({})).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2, "the task ran again");
    assert_eq!(again.outputs["t"], json!(OUTPUT_MARK));
}

#[tokio::test]
async fn an_output_moved_to_another_place_does_not_open() {
    let store = TempStore::in_file();
    let engine = Engine::new(&store.0);
    let flow = Flow::new("f")
        .task(Task::new("a", |_| async { Ok(json!("a")) }))
        .task(Task::new("b", |_| async { Ok(json!("b")) }));
    let one = engine.run(&flow, json!({})).await.unwrap();
    let two = engine.run(&flow, json!({})).await.unwrap();
    let s = Store::open(&store.0).unwrap();
    let a = output_of(&s, &one.run_id, "a");
    let b = output_of(&s, &one.run_id, "b");

    let conn = rusqlite::Connection::open(&store.0).unwrap();
    let copy = |from_run: &str, from: &str, to_run: &str, to: &str| {
        conn.execute(
            "UPDATE blobs SET data = (SELECT data FROM blobs WHERE run_id = ?1 AND hash = ?2)
             WHERE run_id = ?3 AND hash = ?4",
            [from_run, from, to_run, to],
        )
        .unwrap();
    };
    // Another output of the same run.
    copy(&one.run_id, &a, &one.run_id, &b);
    assert!(matches!(s.get_blob(&one.run_id, &b), Err(Error::Decrypt)));
    // The same output from another run.
    copy(&one.run_id, &a, &two.run_id, &a);
    assert!(matches!(s.get_blob(&two.run_id, &a), Err(Error::Decrypt)));
    assert_eq!(s.get_blob(&one.run_id, &a).unwrap(), Value::from("a"));
}

#[tokio::test]
async fn rotating_the_master_key_keeps_params_and_outputs_readable() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(Task::new("t", |_| async { Ok(json!(OUTPUT_MARK)) }));
    let report = Engine::new(&store.0)
        .run(&flow, json!({ "mark": PARAM_MARK }))
        .await
        .unwrap();

    Store::open(&store.0).unwrap().rotate_key().unwrap();
    let s = Store::open(&store.0).unwrap();
    assert_eq!(
        s.params(&report.run_id).unwrap(),
        json!({ "mark": PARAM_MARK })
    );
    let hash = output_of(&s, &report.run_id, "t");
    assert_eq!(
        s.get_blob(&report.run_id, &hash).unwrap(),
        json!(OUTPUT_MARK)
    );
}

#[tokio::test]
async fn logs_errors_feedback_and_reasons_are_not_in_the_store_file_in_plain_text() {
    let store = TempStore::in_file();
    let flow = Flow::new("f")
        .task(
            Task::new("logs", |ctx| {
                ctx.log(LOG_MARK);
                async move {
                    if ctx.attempt == 1 {
                        return Err(TaskError::msg(ERROR_MARK));
                    }
                    Ok(Value::Null)
                }
            })
            .retries(1),
        )
        .task(
            Task::new("checked", |ctx| async move { Ok(json!(ctx.attempt)) })
                .verify("second", |ctx| async move {
                    Ok(if *ctx.output == json!(1) {
                        Verdict::Reject(FEEDBACK_MARK.into())
                    } else {
                        Verdict::Pass
                    })
                })
                .on_reject(OnReject::Retry(1)),
        )
        .task(
            Task::new("gated", |ctx| async move { Ok(json!(ctx.attempt)) })
                .approve("ops")
                .on_reject(OnReject::Retry(1)),
        );
    let engine = Engine::new(&store.0).poll_interval(std::time::Duration::from_millis(10));
    let run = engine.run(&flow, json!({})).await.unwrap().run_id;
    let decide = |action, reason| {
        Store::open(&store.0)
            .unwrap()
            .request(&run, action, Some("gated"), "ana", reason)
            .unwrap();
    };
    decide(Control::Reject, Some(PERSON_MARK));
    let raw = raw_store(&store);
    assert!(
        !contains(&raw, PERSON_MARK),
        "a pending rejection is sealed"
    );
    engine.resume(&flow, &run).await.unwrap();
    decide(Control::Approve, None);
    let report = engine.resume(&flow, &run).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);

    let raw = raw_store(&store);
    for mark in [LOG_MARK, ERROR_MARK, FEEDBACK_MARK, PERSON_MARK] {
        assert!(!contains(&raw, mark), "{mark} is in the store file");
    }

    // With the key everything reads back.
    let s = Store::open(&store.0).unwrap();
    let reasons: Vec<String> = s
        .history(&run)
        .unwrap()
        .into_iter()
        .filter_map(|e| e.reason)
        .collect();
    for mark in [ERROR_MARK, FEEDBACK_MARK, PERSON_MARK] {
        assert!(
            reasons.iter().any(|r| r.contains(mark)),
            "{mark} not in {reasons:?}"
        );
    }
    let logs = s.logs(&run, "logs", None, 0).unwrap();
    assert!(logs.iter().all(|l| l.line == LOG_MARK) && logs.len() == 2);
    let feedback: Vec<Option<String>> = s
        .verdicts(&run)
        .unwrap()
        .into_iter()
        .map(|v| v.feedback)
        .collect();
    assert!(
        feedback.contains(&Some(FEEDBACK_MARK.into())),
        "{feedback:?}"
    );
    assert!(feedback.contains(&Some(PERSON_MARK.into())), "{feedback:?}");
    assert_eq!(s.verify(&run).unwrap(), None);
}

#[tokio::test]
async fn a_shredded_run_keeps_its_metadata_and_loses_its_content_for_good() {
    let store = TempStore::in_file();
    let engine = Engine::new(&store.0);
    let runs = Arc::new(AtomicUsize::new(0));
    let run = engine
        .run(&counted(&runs), json!({ "mark": PARAM_MARK }))
        .await
        .unwrap()
        .run_id;
    let sealed_key: Vec<u8> = {
        let conn = rusqlite::Connection::open(&store.0).unwrap();
        conn.query_row("SELECT key FROM run_keys WHERE run_id = ?1", [&run], |r| {
            r.get(0)
        })
        .unwrap()
    };
    assert!(contains(&raw_store(&store), &sealed_key));

    let mut s = Store::open(&store.0).unwrap();
    assert!(s.shred(&run).unwrap());
    assert!(
        !s.shred(&run).unwrap(),
        "a second shred finds nothing to do"
    );
    assert!(
        !contains(&raw_store(&store), &sealed_key),
        "the key is overwritten, not only unlinked"
    );

    assert_eq!(s.content(&run).unwrap(), Content::Shredded);
    assert!(matches!(s.params(&run), Err(Error::RunKeyGone(_))));
    let hash = output_of(&s, &run, "t");
    assert!(matches!(s.get_blob(&run, &hash), Err(Error::RunKeyGone(_))));
    let history = s.history(&run).unwrap();
    assert_eq!(history.last().unwrap().state, "succeeded");
    assert_eq!(s.verify(&run).unwrap(), None, "the history still verifies");
    assert!(
        matches!(
            s.request(&run, Control::Retry, Some("t"), "ana", None),
            Err(Error::RunKeyGone(_))
        ),
        "a shredded run cannot be reopened"
    );

    // Its cached output is gone with it, so the task runs again.
    engine.run(&counted(&runs), json!({})).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn only_a_finished_run_can_be_shredded() {
    let store = TempStore::new();
    let flow = Flow::new("f").task(Task::new("t", |_| async { Ok(Value::Null) }).approve("ops"));
    let run = Engine::new(&store.0)
        .run(&flow, json!({}))
        .await
        .unwrap()
        .run_id;
    let mut s = Store::open(&store.0).unwrap();
    assert!(matches!(s.shred(&run), Err(Error::RunNotFinished(_))));
    assert_eq!(s.content(&run).unwrap(), Content::Readable);
    assert!(matches!(s.shred("nope"), Err(Error::RunNotFound(_))));
}

#[tokio::test]
async fn without_the_master_key_the_metadata_still_reads_and_verifies() {
    let store = TempStore::in_file();
    let flow = Flow::new("f").task(
        Task::new("t", |ctx| {
            ctx.log(LOG_MARK);
            async move {
                if ctx.attempt == 1 {
                    return Err(TaskError::msg(ERROR_MARK));
                }
                Ok(json!(OUTPUT_MARK))
            }
        })
        .retries(1),
    );
    let run = Engine::new(&store.0)
        .run(&flow, json!({}))
        .await
        .unwrap()
        .run_id;
    let key_file = format!("{}.key", store.0.display());
    let saved = format!("{key_file}.saved");
    std::fs::rename(&key_file, &saved).unwrap();

    let mut s = Store::open(&store.0).unwrap();
    assert!(matches!(s.content(&run).unwrap(), Content::NoKey(_)));
    let history = s.history(&run).unwrap();
    assert_eq!(history.last().unwrap().state, "succeeded");
    assert!(history.iter().all(|e| e.reason.is_none()));
    assert_eq!(s.verify(&run).unwrap(), None);
    assert!(matches!(s.params(&run), Err(Error::Key(_))));
    assert!(s.logs(&run, "t", None, 0).is_err());
    // A pause carries no content, so it needs no key. A reason does.
    s.request(&run, Control::Pause, None, "ana", None).unwrap();
    assert!(
        s.request(&run, Control::Reject, Some("t"), "ana", Some("no"))
            .is_err()
    );

    std::fs::rename(&saved, &key_file).unwrap();
    let s = Store::open(&store.0).unwrap();
    assert_eq!(s.content(&run).unwrap(), Content::Readable);
    assert!(s.history(&run).unwrap().iter().any(|e| e.reason.is_some()));
}
