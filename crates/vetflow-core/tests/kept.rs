//! Stores that an earlier vetflow wrote, which every later one has to open and go on
//! with. Each format that was ever released since the first one that is kept has its store
//! in `fixtures/stores`, with its master key and the public key of who signed.
//!
//! A new format needs a new store, which this writes and nothing ever changes again.
//!
//! ```sh
//! XDG_DATA_HOME=$(mktemp -d) cargo test -p vetflow-core --test kept -- --ignored
//! ```

mod common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use common::TempStore;
use serde_json::json;
use vetflow_core::remote::Identity;
use vetflow_core::{
    Budget, Control, Engine, Event, Flow, OnReject, RunFilter, RunState, STORE_FORMAT, Signers,
    Store, Task, TaskError, TaskState, Usage, Verdict,
};

fn stores() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/stores")
}

/// It fails once, asks a model in a step, is rejected once and then waits for a person.
fn flow() -> Flow {
    let extract = Task::new("extract", |ctx| async move {
        ctx.log("reading the rows");
        if ctx.attempt == 1 {
            return Err(TaskError::msg("the source is down"));
        }
        Ok(json!([4, 8, 15]))
    })
    .version("1")
    .labels(["internal"])
    .cache(true)
    .retries(1);
    let summary = Task::new("summary", |ctx| async move {
        let round = ctx.feedback.len();
        let answer: String = ctx
            .step("ask", round, |_, step| async move {
                step.record_usage(Usage::tokens(100, 20).with_cost(0.25));
                Ok(format!("draft {round}"))
            })
            .await?;
        Ok(json!({"text": answer, "rows": ctx.inputs["extract"]}))
    })
    .version("1")
    .after(["extract"])
    .budget(Budget::new().steps(10))
    .verify("second draft", |ctx| async move {
        Ok(if ctx.output["text"] == "draft 1" {
            Verdict::Pass
        } else {
            Verdict::Reject("too short".into())
        })
    })
    .on_reject(OnReject::Repair(1))
    .approve("editors");
    let publish = Task::new("publish", |ctx| async move {
        Ok(ctx.inputs["summary"]["text"].clone())
    })
    .version("1")
    .after(["summary"]);
    Flow::new("report")
        .in_project("kept")
        .task(extract)
        .task(summary)
        .task(publish)
}

fn engine(store: &Path) -> Engine {
    Engine::new(store).poll_interval(Duration::from_millis(10))
}

fn approve(store: &Path, run: &str) {
    let mut store = Store::open(store).unwrap();
    store
        .request(run, Control::Approve, Some("summary"), "ana", None)
        .unwrap();
}

#[tokio::test]
#[ignore = "writes the store of a new format"]
async fn write_the_store_of_this_format() {
    let file = stores().join(format!("v{STORE_FORMAT}.store"));
    assert!(!file.exists(), "{} is never written again", file.display());
    let work = TempStore::in_file();
    let started = engine(&work.0).run(&flow(), json!({"city": "Lugo"})).await;
    let run = started.unwrap().run_id;
    approve(&work.0, &run);
    let ended = engine(&work.0).resume(&flow(), &run).await;
    assert_eq!(ended.unwrap().state, RunState::Succeeded);
    let waits = engine(&work.0).run(&flow(), json!({"city": "Vigo"})).await;
    assert_eq!(waits.unwrap().state, RunState::Waiting);
    let sent = Event::new("orders").data(json!({"order": 7}));
    Store::open(&work.0)
        .unwrap()
        .send_event("kept", &sent, "ana")
        .unwrap();

    let path = |suffix: &str| PathBuf::from(format!("{}{suffix}", file.display()));
    let db = rusqlite::Connection::open(&work.0).unwrap();
    db.execute("VACUUM INTO ?1", [file.to_str().unwrap()])
        .unwrap();
    std::fs::copy(format!("{}.key", work.0.display()), path(".key")).unwrap();
    let signer = Identity::of_user().unwrap().public_key();
    std::fs::write(path(".signer"), format!("{signer}\n")).unwrap();
}

/// A copy of a kept store with its key, and who signed in it.
fn copy_of(kept: &Path) -> (TempStore, Signers) {
    let copy = TempStore::in_file();
    let with = |path: &Path, suffix: &str| format!("{}{suffix}", path.display());
    for suffix in ["", ".key"] {
        std::fs::copy(with(kept, suffix), with(&copy.0, suffix)).unwrap();
    }
    let signer = std::fs::read_to_string(with(kept, ".signer")).unwrap();
    let signers = Signers::default().with(signer.trim().parse().unwrap(), Some("ana"));
    (copy, signers)
}

#[tokio::test]
async fn every_kept_store_still_opens_and_goes_on() {
    let kept: Vec<PathBuf> = std::fs::read_dir(stores())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|kind| kind == "store"))
        .collect();
    let own = stores().join(format!("v{STORE_FORMAT}.store"));
    assert!(kept.contains(&own), "write the store of this format");
    for file in kept {
        println!("{}", file.display());
        let (copy, signers) = copy_of(&file);
        read(&copy.0, &signers);
        go_on(&copy.0).await;
    }
}

/// The history, the content and the signatures are as they were.
fn read(file: &Path, signers: &Signers) {
    let store = Store::open(file).unwrap();
    let runs = store.runs(10, RunFilter::default()).unwrap();
    let states: Vec<_> = runs.iter().map(|run| run.state).collect();
    assert_eq!(states, [Some(RunState::Waiting), Some(RunState::Succeeded)]);
    for run in &runs {
        assert_eq!(store.verify(&run.id).unwrap(), None);
        assert_eq!(store.check_signatures(&run.id, signers).unwrap(), None);
    }

    let run = &runs[1].id;
    assert_eq!(store.params(run).unwrap(), json!({"city": "Lugo"}));
    let summary = json!({"text": "draft 1", "rows": [4, 8, 15]});
    assert_eq!(store.output(run, "summary").unwrap(), Some(summary));
    let log = store.logs(run, "extract", None, 0).unwrap();
    assert_eq!(log[0].line, "reading the rows");
    let steps = store.steps(run, "summary").unwrap();
    assert_eq!(steps[1].answer, Some(json!("draft 1")));
    assert_eq!(steps[1].usage.unwrap().cost, Some(0.25));
    let verdicts = store.verdicts(run).unwrap();
    assert_eq!(verdicts[0].feedback.as_deref(), Some("too short"));
    assert_eq!(store.budgets(run).unwrap().len(), 1);
    let history = store.history(run).unwrap();
    let down = |reason: &String| reason.contains("the source is down");
    assert!(
        history
            .iter()
            .any(|entry| entry.reason.as_ref().is_some_and(down))
    );
    let extracted = history
        .iter()
        .rfind(|entry| entry.task.as_deref() == Some("extract"));
    assert_eq!(extracted.unwrap().labels, ["internal"]);
}

/// The run that waited goes on, a new one uses the cache, and both verify.
async fn go_on(file: &Path) {
    let latest = |file| {
        let runs = Store::open(file).unwrap().runs(1, RunFilter::default());
        runs.unwrap().remove(0).id
    };
    let waited = latest(file);
    approve(file, &waited);
    let ended = engine(file).resume(&flow(), &waited).await.unwrap();
    assert_eq!(ended.state, RunState::Succeeded);
    assert_eq!(ended.outputs["publish"], json!("draft 1"));

    let new = engine(file).run(&flow(), json!({"city": "Lugo"})).await;
    let new = new.unwrap();
    assert_eq!(new.tasks["summary"], TaskState::Waiting);
    let store = Store::open(file).unwrap();
    let ran = store.logs(&new.run_id, "extract", None, 0).unwrap();
    assert!(ran.is_empty(), "the cache answered");
    for run in [&waited, &new.run_id] {
        assert_eq!(store.verify(run).unwrap(), None);
    }
}

/// The tables of a store without their comments and spaces.
fn tables(file: &Path) -> Vec<String> {
    let db = rusqlite::Connection::open(file).unwrap();
    let mut stmt = db
        .prepare("SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY name")
        .unwrap();
    let written = stmt.query_map([], |r| r.get::<_, String>(0)).unwrap();
    written
        .map(|sql| {
            let sql = sql.unwrap();
            let lines = sql.lines().map(|line| line.split("--").next().unwrap());
            lines.flat_map(str::split_whitespace).collect()
        })
        .collect()
}

#[test]
fn the_tables_only_change_with_a_new_format() {
    let kept = stores().join(format!("v{STORE_FORMAT}.store"));
    let new = TempStore::in_file();
    drop(Store::open(&new.0).unwrap());
    let (kept, _) = copy_of(&kept);
    assert_eq!(tables(&new.0), tables(&kept.0));
}

#[test]
fn the_page_of_the_format_has_every_table() {
    let page = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/store-format.md");
    let page = std::fs::read_to_string(page).unwrap();
    assert!(page.contains(&format!("describes format {STORE_FORMAT}")));
    let new = TempStore::in_file();
    drop(Store::open(&new.0).unwrap());
    let db = rusqlite::Connection::open(&new.0).unwrap();
    let mut stmt = db
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        .unwrap();
    let names = stmt.query_map([], |r| r.get::<_, String>(0)).unwrap();
    for name in names.map(Result::unwrap) {
        assert!(page.contains(&format!("`{name}`")), "`{name}` is not there");
    }
}
