//! The hash chain over a run's history: an untouched store verifies, and
//! changing, removing or reordering any recorded row, or an output, names
//! where it broke.

mod common;

use std::time::Duration;

use common::TempStore;
use rusqlite::Connection;
use serde_json::json;
use vetflow_core::remote::Identity;
use vetflow_core::{
    Break, Control, Doubt, Engine, Error, Flow, OnReject, RunState, Signers, Store, Task,
    TaskError, Verdict,
};

/// A finished run with a rejected and a passed verdict, and a second task
/// that failed once and was retried after the run had ended, so its history
/// has every kind of write: the start, task steps, verdicts, the end of the
/// run and a reopening.
async fn recorded_run(store: &TempStore) -> String {
    let flow = Flow::new("f")
        .task(
            Task::new("draft", |ctx| async move { Ok(json!(ctx.attempt)) })
                .verify("enough", |ctx| async move {
                    Ok::<_, TaskError>(if *ctx.output == json!(1) {
                        Verdict::Reject("too short".into())
                    } else {
                        Verdict::Pass
                    })
                })
                .on_reject(OnReject::Repair(2)),
        )
        .task(
            Task::new("load", |ctx| async move {
                if ctx.attempt == 1 {
                    Err(TaskError::msg("source down"))
                } else {
                    Ok(json!("loaded"))
                }
            })
            .after(["draft"]),
        );
    let engine = Engine::new(&store.0).poll_interval(Duration::from_millis(10));
    let report = engine.run(&flow, json!({"day": 1})).await.unwrap();
    assert_eq!(report.state, RunState::Failed);
    Store::open(&store.0)
        .unwrap()
        .request(&report.run_id, Control::Retry, Some("load"), "ana", None)
        .unwrap();
    let resumed = engine.resume(&flow, &report.run_id).await.unwrap();
    assert_eq!(resumed.state, RunState::Succeeded);
    report.run_id
}

/// A plain connection to the store file, as someone editing it by hand would
/// open it, with nothing checking foreign keys.
fn tamper(store: &TempStore) -> Connection {
    let conn = Connection::open(&store.0).unwrap();
    conn.pragma_update(None, "foreign_keys", false).unwrap();
    conn
}

fn verify(store: &TempStore, run: &str) -> Option<Break> {
    Store::open(&store.0).unwrap().verify(run).unwrap()
}

/// The `seq` of every transition of the run, oldest first.
fn seqs(store: &TempStore, run: &str) -> Vec<i64> {
    let history = Store::open(&store.0).unwrap().history(run).unwrap();
    history.iter().map(|h| h.seq).collect()
}

/// The transition the verdicts of one task lead to, oldest first.
fn verdict_transitions(conn: &Connection, run: &str) -> Vec<(i64, i64)> {
    let mut stmt = conn
        .prepare("SELECT seq, transition FROM verdicts WHERE run_id = ?1 ORDER BY seq")
        .unwrap();
    stmt.query_map([run], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[tokio::test]
async fn an_untouched_history_verifies() {
    let store = TempStore::new();
    let first = recorded_run(&store).await;
    let second = recorded_run(&store).await;
    assert_eq!(verify(&store, &first), None);
    assert_eq!(verify(&store, &second), None);
}

#[tokio::test]
async fn changing_any_column_of_a_transition_breaks_the_chain_at_it() {
    let changes = [
        ("task", "'other'"),
        ("attempt", "attempt + 1"),
        ("state", "'failed'"),
        ("reason", "'edited'"),
        ("actor", "'user:mallory'"),
        ("output", "'0000'"),
        ("at", "at + 1"),
    ];
    for (column, value) in changes {
        let store = TempStore::in_file();
        let run = recorded_run(&store).await;
        let seq = seqs(&store, &run)[3];
        let conn = tamper(&store);
        conn.execute(
            &format!("UPDATE transitions SET {column} = {value} WHERE seq = ?1"),
            [seq],
        )
        .unwrap();
        assert_eq!(
            verify(&store, &run),
            Some(Break::Transition(seq)),
            "changing {column}"
        );
    }
}

#[tokio::test]
async fn a_transition_that_moves_to_another_run_breaks_both() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let other = recorded_run(&store).await;
    let moved = seqs(&store, &run)[3];
    let conn = tamper(&store);
    conn.execute(
        "UPDATE transitions SET run_id = ?2 WHERE seq = ?1",
        rusqlite::params![moved, other],
    )
    .unwrap();
    assert_eq!(
        verify(&store, &run),
        Some(Break::Transition(seqs(&store, &run)[3]))
    );
    assert!(verify(&store, &other).is_some());
}

#[tokio::test]
async fn a_new_hash_for_a_changed_transition_breaks_the_chain_at_it() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let seq = seqs(&store, &run)[2];
    let conn = tamper(&store);
    conn.execute(
        "UPDATE transitions SET state = 'failed', hash = 'made up' WHERE seq = ?1",
        [seq],
    )
    .unwrap();
    assert_eq!(verify(&store, &run), Some(Break::Transition(seq)));
}

#[tokio::test]
async fn removing_a_transition_breaks_the_chain_at_the_next_one() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let seqs = seqs(&store, &run);
    let conn = tamper(&store);
    conn.execute("DELETE FROM transitions WHERE seq = ?1", [seqs[4]])
        .unwrap();
    assert_eq!(verify(&store, &run), Some(Break::Transition(seqs[5])));
}

#[tokio::test]
async fn swapping_two_transitions_breaks_the_chain_at_the_first() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let seqs = seqs(&store, &run);
    let (a, b) = (seqs[3], seqs[6]);
    let conn = tamper(&store);
    // Every column but seq trades places, hash included, as if the rows
    // had been written in the other order.
    conn.execute_batch(&format!(
        "UPDATE transitions SET seq = -1 WHERE seq = {a};
         UPDATE transitions SET seq = {a} WHERE seq = {b};
         UPDATE transitions SET seq = {b} WHERE seq = -1;
         UPDATE verdicts SET transition = CASE transition
             WHEN {a} THEN {b} WHEN {b} THEN {a} ELSE transition END;"
    ))
    .unwrap();
    assert_eq!(verify(&store, &run), Some(Break::Transition(a)));
}

#[tokio::test]
async fn removing_the_newest_transitions_is_caught_by_the_head() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let last = *seqs(&store, &run).last().unwrap();
    let conn = tamper(&store);
    conn.execute("DELETE FROM transitions WHERE seq = ?1", [last])
        .unwrap();
    assert_eq!(verify(&store, &run), Some(Break::Head));
    conn.execute("DELETE FROM verdicts WHERE run_id = ?1", [&run])
        .unwrap();
    conn.execute("DELETE FROM transitions WHERE run_id = ?1", [&run])
        .unwrap();
    assert_eq!(verify(&store, &run), Some(Break::Head));
}

#[tokio::test]
async fn changing_or_removing_a_verdict_breaks_the_chain_at_its_transition() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let conn = tamper(&store);
    let verdicts = verdict_transitions(&conn, &run);
    let (rejected, rejection) = verdicts[0];

    conn.execute(
        "UPDATE verdicts SET passed = 1, feedback = NULL WHERE seq = ?1",
        [rejected],
    )
    .unwrap();
    assert_eq!(verify(&store, &run), Some(Break::Transition(rejection)));

    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let conn = tamper(&store);
    let (rejected, rejection) = verdict_transitions(&conn, &run)[0];
    conn.execute("DELETE FROM verdicts WHERE seq = ?1", [rejected])
        .unwrap();
    assert_eq!(verify(&store, &run), Some(Break::Transition(rejection)));
}

#[tokio::test]
async fn a_changed_or_missing_output_is_named_by_its_transition() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let history = Store::open(&store.0).unwrap().history(&run).unwrap();
    let done = history.iter().find(|h| h.output.is_some()).unwrap();
    let output = done.output.clone().unwrap();
    let conn = tamper(&store);
    conn.execute(
        "UPDATE blobs SET data = CAST('7' AS BLOB) WHERE hash = ?1",
        [&output],
    )
    .unwrap();
    assert_eq!(verify(&store, &run), Some(Break::Output(done.seq)));
    conn.execute("DELETE FROM blobs WHERE hash = ?1", [&output])
        .unwrap();
    assert_eq!(verify(&store, &run), Some(Break::Output(done.seq)));
}

#[tokio::test]
async fn a_verdict_of_no_transition_of_the_run_is_named() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let conn = tamper(&store);
    conn.execute(
        "INSERT INTO verdicts (run_id, transition, task, attempt, verifier, passed, took_ms, at)
         VALUES (?1, 999999, 'draft', 1, 'enough', 1, 0, 0)",
        [&run],
    )
    .unwrap();
    let stray = conn.last_insert_rowid();
    assert_eq!(verify(&store, &run), Some(Break::Verdict(stray)));
}

#[tokio::test]
async fn changing_the_run_record_breaks_the_chain_at_the_first_transition() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let conn = tamper(&store);
    conn.execute(
        "UPDATE runs SET params = CAST(params || x'00' AS BLOB) WHERE id = ?1",
        [&run],
    )
    .unwrap();
    assert_eq!(
        verify(&store, &run),
        Some(Break::Transition(seqs(&store, &run)[0]))
    );
}

#[test]
fn an_unknown_run_is_an_error() {
    let store = TempStore::new();
    let err = Store::open(&store.0).unwrap().verify("nope").unwrap_err();
    assert!(matches!(err, Error::RunNotFound(_)), "{err}");
}

/// What a person asked for is part of the history of what came of it.
#[tokio::test]
async fn changing_the_request_of_a_person_breaks_the_chain_where_it_was_applied() {
    let changes = [
        "UPDATE controls SET action = 'cancel'",
        "UPDATE controls SET task = 'draft'",
        "UPDATE controls SET output = '0000'",
        "UPDATE controls SET actor = 'mallory'",
        "UPDATE controls SET reason = x'00'",
        "UPDATE controls SET requested_at = requested_at + 1",
        "DELETE FROM controls",
        "UPDATE transitions SET request = NULL WHERE actor = 'user:ana'",
    ];
    for change in changes {
        let store = TempStore::in_file();
        let run = recorded_run(&store).await;
        let history = Store::open(&store.0).unwrap().history(&run).unwrap();
        let asked = history.iter().find(|h| h.actor == "user:ana").unwrap().seq;
        tamper(&store).execute(change, []).unwrap();
        assert_eq!(
            verify(&store, &run),
            Some(Break::Transition(asked)),
            "{change}"
        );
    }
}

/// What is wrong with the signatures of a run whose chain is right.
fn unproven(store: &TempStore, run: &str, known: &Signers) -> Option<Doubt> {
    let store = Store::open(&store.0).unwrap();
    assert_eq!(store.verify(run).unwrap(), None);
    let found = store.check_signatures(run, known).unwrap()?;
    Some(found.why)
}

/// A run that waits for ana to decide, which she did with the key of `ana`.
async fn decided_run(store: &TempStore, flow: &Flow, ana: &Identity) -> String {
    let report = Engine::new(&store.0).run(flow, json!({})).await.unwrap();
    assert_eq!(report.state, RunState::Waiting);
    Store::open(&store.0)
        .unwrap()
        .signed_by(ana.clone())
        .request(
            &report.run_id,
            Control::Reject,
            Some("draft"),
            "ana",
            Some("too short"),
        )
        .unwrap();
    report.run_id
}

fn draft_for_ana() -> Flow {
    let draft = Task::new("draft", |_| async { Ok(json!("text")) });
    Flow::new("f").task(draft.approve("ana"))
}

#[tokio::test]
async fn what_people_did_and_the_end_of_a_run_are_signed() {
    let store = TempStore::in_file();
    let run = recorded_run(&store).await;
    let of_user = Signers::of_user().unwrap();
    assert_eq!(unproven(&store, &run, &of_user), None);
    let nobody = unproven(&store, &run, &Signers::default());
    assert!(matches!(nobody, Some(Doubt::UnknownKey(_))), "{nobody:?}");

    let conn = tamper(&store);
    conn.execute("UPDATE runs SET signature = NULL", [])
        .unwrap();
    assert_eq!(unproven(&store, &run, &of_user), Some(Doubt::Unsigned));
}

#[tokio::test]
async fn a_key_counts_for_its_owner_also_after_they_get_another() {
    let (store, flow) = (TempStore::new(), draft_for_ana());
    let (old, new) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let run = decided_run(&store, &flow, &old).await;
    Engine::new(&store.0).resume(&flow, &run).await.unwrap();

    let of_user = || {
        Signers::of_user()
            .unwrap()
            .with(new.public_key(), Some("ana"))
    };
    let unknown = Some(Doubt::UnknownKey(old.public_key()));
    assert_eq!(unproven(&store, &run, &of_user()), unknown);
    let of_eva = of_user().with(old.public_key(), Some("eva"));
    assert_eq!(unproven(&store, &run, &of_eva), unknown);
    let of_ana = of_user().with(old.public_key(), Some("ana"));
    assert_eq!(unproven(&store, &run, &of_ana), None);
}

/// Somebody changes the request before the engine sees it, so the chain has it right.
#[tokio::test]
async fn a_request_changed_before_it_was_applied_is_a_forgery() {
    for change in [
        "UPDATE controls SET action = 'approve'",
        "UPDATE controls SET actor = 'eva'",
        "UPDATE controls SET requested_at = requested_at + 1",
        "UPDATE controls SET reason_id = NULL",
    ] {
        let (store, flow) = (TempStore::in_file(), draft_for_ana());
        let ana = Identity::generate().unwrap();
        let run = decided_run(&store, &flow, &ana).await;
        tamper(&store).execute(change, []).unwrap();
        Engine::new(&store.0).resume(&flow, &run).await.unwrap();
        let known = Signers::of_user().unwrap().with(ana.public_key(), None);
        assert_eq!(
            unproven(&store, &run, &known),
            Some(Doubt::Forged),
            "{change}"
        );
    }
}
