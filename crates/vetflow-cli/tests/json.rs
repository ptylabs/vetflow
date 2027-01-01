//! What the commands print with `--json` is what `docs/json.md` says, field by field.
#![cfg(unix)]

use std::collections::{BTreeMap, BTreeSet};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use serde_json::{Value, json};
use vetflow_core::remote::{Guest, Identity, Known, Role};
use vetflow_core::{
    Budget, CancellationToken, Daemon, Engine, Flow, Map, OnReject, Overlap, Pool, Schedule,
    Spawned, StepCtx, Task, TaskError, Usage, Verdict, WaitUntil, Worker, Workers,
};

/// Needs a collector to send to, so `test_traces.py` runs it.
const NOT_HERE: &str = "vetflow export";

struct Field {
    kind: String,
    optional: bool,
}

/// The tables of the page, by the title over each one.
struct Page(BTreeMap<String, BTreeMap<String, Field>>);

impl Page {
    fn read() -> Self {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/json.md");
        let text = std::fs::read_to_string(path).unwrap();
        let mut sections: BTreeMap<String, BTreeMap<String, Field>> = BTreeMap::new();
        let mut title = "";
        for line in text.lines() {
            if let Some(found) = line.strip_prefix("### ") {
                title = found;
            }
            let Some(row) = line.strip_prefix("| `") else {
                continue;
            };
            let (name, rest) = row.split_once("` | ").unwrap();
            let kind = rest.split(" | ").next().unwrap();
            let bare = kind.trim_end_matches(" or null");
            let field = Field {
                kind: bare.trim_end_matches(" or missing").into(),
                optional: !kind.ends_with(bare) || bare.ends_with(" or missing"),
            };
            let section = sections.entry(title.into()).or_default();
            section.insert(name.into(), field);
        }
        Self(sections)
    }
}

/// Compares what is printed with the page, and remembers which fields had a value.
struct Checker {
    page: Page,
    seen: BTreeSet<(String, String)>,
}

impl Checker {
    fn check(&mut self, section: &str, value: &Value) {
        let object = value
            .as_object()
            .unwrap_or_else(|| panic!("{section} is not an object: {value}"));
        let fields = self.page.0.get(section);
        let fields = fields.unwrap_or_else(|| panic!("the page has no {section}"));
        let mut kinds = Vec::new();
        for (name, field) in fields {
            match object.get(name) {
                Some(value) if !value.is_null() => {
                    kinds.push((field.kind.clone(), value));
                    self.seen.insert((section.into(), name.clone()));
                }
                _ => assert!(field.optional, "{section} has no {name}: {value}"),
            }
        }
        for name in object.keys() {
            assert!(fields.contains_key(name), "{section} has {name} too");
        }
        for (kind, value) in kinds {
            self.check_kind(section, &kind, value);
        }
    }

    fn check_kind(&mut self, section: &str, kind: &str, value: &Value) {
        if let Some(kind) = kind.strip_prefix("list of ") {
            for item in value.as_array().expect(section) {
                self.check_kind(section, kind, item);
            }
            return;
        }
        if let Some(kind) = kind.strip_prefix("text to ") {
            for item in value.as_object().expect(section).values() {
                self.check_kind(section, kind, item);
            }
            return;
        }
        if let Some((_, anchor)) = kind.split_once("](#") {
            let anchor = anchor.trim_end_matches(')');
            let mut titles = self.page.0.keys();
            let title = titles
                .find(|title| title.to_lowercase().replace(' ', "-") == anchor)
                .unwrap_or_else(|| panic!("the page has no {anchor}"))
                .clone();
            self.check(&title, value);
            return;
        }
        let right = match kind {
            "any" => true,
            "text" => value.is_string(),
            "number" => value.is_number(),
            "boolean" => value.is_boolean(),
            other => panic!("{section} has a field of type {other}"),
        };
        assert!(right, "a {kind} of {section} is {value}");
    }

    fn check_list(&mut self, section: &str, list: &Value) {
        for item in list.as_array().expect(section) {
            self.check(section, item);
        }
    }

    /// The fields of the page that no command gave a value to.
    fn never_seen(&self) -> Vec<String> {
        let mut missing = Vec::new();
        for (section, fields) in &self.page.0 {
            for name in fields.keys() {
                let field = (section.clone(), name.clone());
                if section != NOT_HERE && !self.seen.contains(&field) {
                    missing.push(format!("{section}: {name}"));
                }
            }
        }
        missing
    }
}

/// A store, and a folder for the keys of a user that is not the one of the tests.
struct Setup {
    folder: tempfile::TempDir,
    store: PathBuf,
}

impl Setup {
    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_vetflow"));
        command
            .arg("--store")
            .arg(&self.store)
            .arg("--json")
            .args(args)
            .current_dir(self.folder.path())
            .env("XDG_DATA_HOME", self.folder.path())
            .env("HOME", self.folder.path())
            .env("USER", "tester");
        command
    }

    fn lines(&self, args: &[&str]) -> Vec<Value> {
        let out = self.command(args).output().unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(!text.is_empty(), "{args:?} printed nothing: {out:?}");
        let values = serde_json::Deserializer::from_str(&text).into_iter();
        values.map(|value| value.expect("valid JSON")).collect()
    }

    fn json(&self, args: &[&str]) -> Value {
        let mut lines = self.lines(args);
        assert_eq!(lines.len(), 1, "{args:?}");
        lines.remove(0)
    }

    /// The answer once `ready` accepts it.
    async fn until(&self, args: &[&str], ready: impl Fn(&Value) -> bool) -> Value {
        let mut last = Value::Null;
        for _ in 0..500 {
            last = self.json(args);
            if ready(&last) {
                return last;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{args:?} never got there: {last}");
    }
}

/// A run with something of everything: steps, a failed attempt, a rejection, budgets,
/// mapped and spawned tasks, labels and a person.
fn everything() -> Flow {
    let limits = || {
        Budget::new()
            .tokens(1_000)
            .cost(5.0)
            .time(Duration::from_secs(60))
            .steps(50)
    };
    let ask = |ctx: vetflow_core::TaskCtx| async move {
        ctx.log("asking");
        let attempt = ctx.attempt;
        let call = |_, step: StepCtx| async move {
            step.record_usage(Usage::tokens(7, 3).with_cost(0.01));
            match attempt {
                1 => Err(TaskError::msg("too busy")),
                _ => Ok(json!("a plan")),
            }
        };
        let answer: Value = ctx.step("model", "a question", call).await?;
        ctx.spawn("act", json!({ "do": "it" }))?;
        Ok(answer)
    };
    let polite = |check: vetflow_core::VerifyCtx| async move {
        Ok(match check.attempt {
            2 => Verdict::Reject("say please".into()),
            _ => Verdict::Pass,
        })
    };
    Flow::new("everything")
        .in_project("shop")
        .budget(limits())
        .task(
            Task::new("ask", ask)
                .retries(1)
                .retry_delay(Duration::from_millis(1))
                .budget(limits())
                .labels(["personal"])
                .verify("polite", polite)
                .on_reject(OnReject::Retry(1)),
        )
        .task(Task::new("act", |_| async { Ok(json!(1)) }).spawned(Spawned::by(["ask"], "what")))
        .task(Task::new("list", |_| async { Ok(json!([1, 2])) }).cache(true))
        .task(Task::new("each", |_| async { Ok(json!(1)) }).map(Map::over("list", "n")))
        .task(
            Task::new("offer", |_| async { Ok(json!("an offer")) })
                .after(["ask", "each"])
                .approve("the sales desk"),
        )
}

#[tokio::test(flavor = "multi_thread")]
async fn every_field_is_on_the_page_and_the_page_has_no_other() {
    let folder = tempfile::tempdir().unwrap();
    let store = folder.path().join("runs.db");
    let it = Setup { folder, store };
    let mut checker = Checker {
        page: Page::read(),
        seen: BTreeSet::new(),
    };

    // A daemon with that flow, one that begins on its own and one for workers.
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
                takes: None,
            },
        )]),
    };
    let go_on = CancellationToken::new();
    let waiting = go_on.clone();
    let hold = move |_| {
        let waiting = waiting.clone();
        async move {
            waiting.cancelled().await;
            Ok(json!(1))
        }
    };
    let models = Flow::new("models")
        .in_project("shop")
        .task(Task::new("train", hold.clone()).on("gpu"))
        .task(Task::new("draw", hold.clone()).on("tpu"))
        .task(Task::wait_until(
            "stock",
            WaitUntil::every(Duration::from_secs(3600)).within(Duration::from_secs(7200)),
            |_| async { Ok(None) },
        ))
        .task(Task::new("one", hold.clone()).pool(Pool::new("api", 1)))
        .task(Task::new("two", hold.clone()).pool(Pool::new("api", 1)));
    let daily = Flow::new("daily")
        .in_project("shop")
        .succeeds_every(Duration::from_millis(1))
        .task(Task::new("day", |_| async { Ok(json!(1)) }));
    let schedules = [
        Schedule::cron("0 3 * * *", "UTC").unwrap(),
        Schedule::every(Duration::from_secs(3600)).max_runs(1),
    ];
    let busy = Flow::new("busy")
        .in_project("shop")
        .task(Task::new("wait", hold));
    let often = Schedule::every(Duration::from_millis(50)).on_overlap(Overlap::Skip);
    let stop = CancellationToken::new();
    let engine = Engine::new(&it.store).poll_interval(Duration::from_millis(10));
    let daemon = Daemon::new(engine)
        .tick(Duration::from_millis(20))
        .flow(everything(), [])
        .flow(models.clone(), [])
        .flow(daily, schedules)
        .flow(busy, [often])
        .workers(Workers::with_keys(address, daemon_key.clone(), known));
    let daemon = tokio::spawn(daemon.run(stop.clone()));
    let worker = Worker::new(address.to_string(), daemon_key.public_key())
        .identity(ann)
        .flow(models)
        .takes(["gpu"]);
    let worker = tokio::spawn(worker.run(CancellationToken::new()));
    while !it.store.exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let flows = it
        .until(&["flows"], |all| all.as_array().unwrap().len() == 4)
        .await;
    checker.check_list("vetflow flows", &flows);
    let ended = |all: &Value| {
        let all = all.as_array().unwrap();
        let has = |field: &str| all.iter().any(|one| one[field].is_number());
        has("ended_at") && has("skipped_at")
    };
    let schedules = it.until(&["schedules"], ended).await;
    checker.check_list("vetflow schedules", &schedules);

    // A run that waits for a person.
    let asked = it.json(&["run", "everything", "--param", "day=1"]);
    checker.check("vetflow run", &asked);
    let run = asked["id"].as_str().unwrap();
    let is = |state: &'static str| move |shown: &Value| shown["run"]["state"] == state;
    let shown = it.until(&["show", run], is("waiting")).await;
    checker.check("vetflow show", &shown);
    let task = |name: &str| format!("{run}/{name}");
    for name in ["ask", "act[0]", "each[1]"] {
        checker.check("vetflow task", &it.json(&["task", &task(name)]));
    }
    for line in it.lines(&["logs", &task("ask")]) {
        checker.check("vetflow logs", &line);
    }
    let no = ["reject", &task("offer"), "--reason", "too dear"];
    checker.check("vetflow pause", &it.json(&no));
    it.until(&["show", run], is("failed")).await;
    for line in it.lines(&["watch", run]) {
        checker.check("Change", &line);
    }
    checker.check("vetflow timeline", &it.json(&["timeline", run]));
    checker.check("vetflow stats", &it.json(&["stats", "everything"]));

    let replay = it.json(&["replay", run, "--from", "offer"]);
    checker.check("vetflow replay", &replay);
    let replay = replay["id"].as_str().unwrap();
    checker.check("vetflow show", &it.json(&["show", replay]));
    another_machine(&it, &mut checker, run);
    let failed = |status: &Value| {
        let mut flows = status["flows"].as_array().unwrap().iter();
        flows.any(|flow| flow["flow"] == "everything" && flow["failed"] == 1)
    };
    checker.check(
        "vetflow status",
        &it.until(&["status", "--since", "1h"], failed).await,
    );

    // What waits for a pool and for a worker.
    let models = it.json(&["run", "models"]);
    let models = models["id"].as_str().unwrap();
    let both = |shown: &Value| {
        let waits = |what: &str| !shown[what].as_array().unwrap().is_empty();
        let trains = |t: &Value| t["worker"].is_string();
        waits("pool_waits")
            && waits("worker_waits")
            && waits("asks")
            && shown["tasks"].as_array().unwrap().iter().any(trains)
    };
    checker.check("vetflow show", &it.until(&["show", models], both).await);
    // The daemon writes what each worker runs a moment later.
    let train = json!([format!("{models}/train")]);
    let runs_it = |workers: &Value| workers[0]["running"] == train;
    let workers = it.until(&["workers"], runs_it).await;
    checker.check_list("vetflow workers", &workers);
    let retired = it.json(&["workers", "--retire", "ann"]);
    checker.check("vetflow workers --retire", &retired);
    let back = it.json(&["workers", "--return", "ann"]);
    checker.check("vetflow workers --return", &back);
    checker.check("vetflow pause", &it.json(&["cancel", models]));

    let range = ["--from", "2026-12-01", "--to", "2026-12-02"];
    let days = it.json(&[&["backfill", "daily"], &range[..]].concat());
    checker.check_list("vetflow backfill", &days);
    let event = it.json(&["event", "sale", "--data", "1", "--project", "shop"]);
    checker.check("vetflow event", &event);

    go_on.cancel();
    worker.abort();
    stop.cancel();
    daemon.await.unwrap().unwrap();
    checker.check_list("vetflow runs", &it.json(&["runs"]));

    stuck(&it, &mut checker).await;
    projects(&it, &mut checker).await;
    keys(&it, &mut checker, run);

    let missing = checker.never_seen();
    assert!(missing.is_empty(), "never printed: {missing:#?}");
}

/// A run whose flow lost its task before a daemon took it.
async fn stuck(it: &Setup, checker: &mut Checker) {
    let flow = |task| Flow::new("moved").task(Task::new(task, |_| std::future::pending()));
    let before = flow("before");
    let engine = Engine::new(&it.store).lease(Duration::from_millis(100));
    let left = engine.run(&before, json!({}));
    let left = tokio::time::timeout(Duration::from_millis(200), left).await;
    assert!(left.is_err());
    let run = it.json(&["runs", "--flow", "moved"])[0]["id"].clone();
    let stop = CancellationToken::new();
    let daemon = Daemon::new(engine)
        .tick(Duration::from_millis(20))
        .flow(flow("after"), []);
    let daemon = tokio::spawn(daemon.run(stop.clone()));
    let is_stuck = |shown: &Value| shown["run"]["state"] == "stuck";
    let show = ["show", run.as_str().unwrap()];
    checker.check("vetflow show", &it.until(&show, is_stuck).await);
    stop.cancel();
    daemon.await.unwrap().unwrap();
}

/// A project whose process runs, and one whose process always fails.
async fn projects(it: &Setup, checker: &mut Checker) {
    let shop = ["register", "--name", "shop", "--", "sleep", "60"];
    checker.check("vetflow register", &it.json(&shop));
    it.json(&["register", "--name", "bad", "--", "false"]);
    let mut supervisor = it.command(&["supervise"]).spawn().unwrap();
    let state = |all: &Value, name: &str, state: &str| {
        let mut all = all.as_array().unwrap().iter();
        all.any(|one| one["name"] == name && one["state"] == state)
    };
    let both = |all: &Value| state(all, "shop", "running") && state(all, "bad", "restarting");
    checker.check_list("vetflow ps", &it.until(&["ps"], both).await);
    let pid = i32::try_from(supervisor.id()).unwrap();
    let pid = rustix::process::Pid::from_raw(pid).unwrap();
    rustix::process::kill_process(pid, rustix::process::Signal::TERM).unwrap();
    supervisor.wait().unwrap();
    let gone = it.json(&["unregister", "bad"]);
    checker.check("vetflow unregister", &gone);
}

/// A run taken to the store of someone else.
fn another_machine(it: &Setup, checker: &mut Checker, run: &str) {
    let folder = tempfile::tempdir().unwrap();
    let store = folder.path().join("store.db");
    let other = Setup { folder, store };
    let key = |who: &Setup| who.json(&["remote"])["key"].as_str().unwrap().to_owned();
    let packed = it.command(&["pack", run, "--for", &key(&other)]).output();
    std::fs::write(other.folder.path().join("run"), packed.unwrap().stdout).unwrap();
    // The one that signed is the user of the tests, and the one that packs is of `it`.
    let trust = ["remote", "trust", "it", &key(it)];
    assert!(other.command(&trust).status().unwrap().success());
    checker.check("vetflow pull", &other.json(&["unpack", "run"]));
    checker.check_list("vetflow runs", &other.json(&["runs"]));
    checker.check("vetflow show", &other.json(&["show", run]));
    checker.check("vetflow show", &it.json(&["show", run]));
}

/// The keys of the store and of people, and what is left without them.
fn keys(it: &Setup, checker: &mut Checker, run: &str) {
    checker.check("vetflow key", &it.json(&["key"]));
    let backup = it.json(&["key", "backup", "copy"]);
    checker.check("vetflow key backup", &backup);
    let rotated = it.json(&["key", "rotate"]);
    checker.check("vetflow key backup", &rotated);

    let [minipc, ann, bob] =
        [(); 3].map(|()| Identity::generate().unwrap().public_key().to_string());
    let gpu_only = ["--role", "worker", "--takes", "gpu"];
    for args in [
        &["remote", "add", "minipc", "minipc.lan:8401", &minipc][..],
        &["remote", "allow", "ann", &ann, "--role", "worker"],
        &[&["remote", "allow", "bob", &bob], &gpu_only[..]].concat(),
    ] {
        assert!(it.command(args).status().unwrap().success(), "{args:?}");
    }
    checker.check("vetflow remote", &it.json(&["remote"]));

    // Signed with the key of who runs the tests, which nobody knows here.
    checker.check_list("vetflow verify", &it.json(&["verify", "--all"]));
    // Somebody else does not know who turned down the offer either.
    let home = it.folder.path().join("else");
    let mut elsewhere = it.command(&["verify", run]);
    elsewhere.env("XDG_DATA_HOME", &home).env("HOME", &home);
    let out = elsewhere.output().unwrap();
    let list = serde_json::from_slice(&out.stdout).unwrap();
    checker.check_list("vetflow verify", &list);
    let store = rusqlite::Connection::open(&it.store).unwrap();
    let change = "UPDATE transitions SET at = at + 1 WHERE run_id = ?1 AND task = 'ask'";
    assert!(store.execute(change, [run]).unwrap() > 0);
    drop(store);
    checker.check_list("vetflow verify", &it.json(&["verify", run]));

    let kept = it.folder.path().join("runs.db.key");
    std::fs::rename(&kept, it.folder.path().join("away")).unwrap();
    checker.check("vetflow show", &it.json(&["show", run]));
    checker.check("vetflow key", &it.json(&["key"]));
    std::fs::rename(it.folder.path().join("away"), &kept).unwrap();

    checker.check("vetflow shred", &it.json(&["shred", run]));
    let prune = it.json(&["prune", "--older-than", "1d", "--dry-run"]);
    checker.check("vetflow prune", &prune);
}
