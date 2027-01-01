//! `vetflow --host`: two users with folders of their own, where one runs commands
//! on the store of the other over the network.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;
use vetflow_core::{Engine, Flow, OnReject, Task, TaskError};

/// Someone with their own folder, as on a machine of their own.
struct User(TempDir);

impl User {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn vetflow(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_vetflow"));
        command.args(args).env_remove("VETFLOW_STORE");
        for folder in ["XDG_DATA_HOME", "HOME", "LOCALAPPDATA"] {
            command.env(folder, self.0.path());
        }
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.vetflow(args).output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(out.status.success(), "{args:?}: {}", error(&out));
        String::from_utf8(out.stdout).unwrap()
    }

    fn json(&self, args: &[&str]) -> Value {
        serde_json::from_str(&self.ok(&[args, &["--json"]].concat())).unwrap()
    }

    fn key(&self) -> String {
        self.json(&["remote"])["key"].as_str().unwrap().to_owned()
    }
}

fn error(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

struct Server {
    process: Child,
    address: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn serve(owner: &User, store: &Path) -> Server {
    let store = store.to_str().unwrap();
    let mut process = owner
        .vetflow(&["--store", store, "remote", "serve", "--listen", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let stdout = process.stdout.take().unwrap();
    BufReader::new(stdout).read_line(&mut line).unwrap();
    let address = line.split(' ').nth(2).unwrap().to_owned();
    Server { process, address }
}

/// A run with an output, a task that failed and one that waits for a person.
async fn a_run(owner: &User) -> (PathBuf, String) {
    let store = owner.0.path().join("work.db");
    let flow = Flow::new("letters")
        .task(Task::new("read", |_| async {
            Ok(json!("a private letter"))
        }))
        .task(Task::new("broken", |ctx| async move {
            ctx.log("a private line");
            Err::<Value, _>(TaskError::msg("a private reason"))
        }))
        .task(
            Task::new("answer", |ctx| async move { Ok(json!(ctx.feedback.len())) })
                .after(["read"])
                .approve("editors")
                .on_reject(OnReject::Repair(1)),
        );
    let report = Engine::new(&store).run(&flow, json!({})).await.unwrap();
    (store, report.run_id)
}

#[tokio::test(flavor = "multi_thread")]
async fn each_one_does_on_the_other_machine_what_they_were_allowed() {
    let (owner, guest) = (User::new(), User::new());
    let (store, run) = a_run(&owner).await;
    let server = serve(&owner, &store);
    guest.ok(&["remote", "add", "work", &server.address, &owner.key()]);
    let key = guest.key();

    let out = guest.run(&["--host", "work", "runs"]);
    assert!(!out.status.success());
    assert!(
        error(&out).contains("does not know your key"),
        "{}",
        error(&out)
    );

    owner.ok(&["remote", "allow", "ann", &key]);
    let runs = guest.json(&["runs", "--host", "work"]);
    assert_eq!(runs[0]["id"], run);
    for command in ["show", "logs", "task", "watch"] {
        let target = match command {
            "show" | "watch" => run.clone(),
            _ => format!("{run}/broken"),
        };
        let out = guest.run(&["--host", "work", command, &target]);
        let seen = format!("{}{}", String::from_utf8_lossy(&out.stdout), error(&out));
        assert!(!seen.is_empty(), "{command}");
        assert!(!seen.contains("private"), "{command}: {seen}");
    }
    let answer = format!("{run}/answer");
    let approve = ["--host", "work", "approve", &answer];
    let out = guest.run(&approve);
    assert_eq!(out.status.code(), Some(1));
    let why = error(&out);
    assert!(
        why.contains("needs the role approver, and yours there is viewer"),
        "{why}"
    );

    guest.ok(&["--host", "work", "workers"]);
    let out = guest.run(&["--host", "work", "workers", "--retire", "bob"]);
    assert!(
        error(&out).contains("needs the role operator"),
        "{}",
        error(&out)
    );

    owner.ok(&["remote", "allow", "ann", &key, "--role", "reader"]);
    let shown = guest.json(&["--host", "work", "task", &format!("{run}/read")]);
    assert_eq!(shown["output"], "a private letter");
    assert!(!guest.run(&approve).status.success());

    owner.ok(&["remote", "allow", "ann", &key, "--role", "approver"]);
    guest.ok(&approve);
    let retry = guest.run(&["--host", "work", "retry", &format!("{run}/broken")]);
    assert!(
        error(&retry).contains("needs the role operator"),
        "{}",
        error(&retry)
    );
    let controls = rusqlite::Connection::open(&store).unwrap();
    let (who, signer): (String, String) = controls
        .query_row("SELECT actor, signer FROM controls", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(who, "ann");
    assert_eq!(signer, key, "she signs it herself and not the server");

    // What cannot be asked for is not signed either, and says why.
    let again = guest.run(&[
        "--host",
        "work",
        "reject",
        &format!("{run}/read"),
        "--reason",
        "no",
    ]);
    assert_eq!(again.status.code(), Some(1));
    assert!(error(&again).contains("only waiting tasks"), "{again:?}");
    guest.ok(&[
        "--host",
        "work",
        "reject",
        &answer,
        "--reason",
        "too \"short\"",
    ]);

    owner.ok(&["remote", "deny", "ann"]);
    assert!(!guest.run(&["--host", "work", "runs"]).status.success());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_that_goes_on_ends_when_its_owner_is_denied() {
    let (owner, guest) = (User::new(), User::new());
    let store = owner.0.path().join("work.db");
    let engine = Engine::new(&store);
    let long = Flow::new("long").task(Task::new("wait", |_| async {
        tokio::time::sleep(Duration::from_secs(120)).await;
        Ok(Value::Null)
    }));
    tokio::spawn(async move { engine.run(&long, json!({})).await });
    let server = serve(&owner, &store);
    guest.ok(&["remote", "add", "work", &server.address, &owner.key()]);
    owner.ok(&["remote", "allow", "ann", &guest.key(), "--role", "reader"]);
    while guest.json(&["--host", "work", "runs"]) == json!([]) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut watch = guest
        .vetflow(&["--host", "work", "watch"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert!(watch.try_wait().unwrap().is_none(), "the run has not ended");
    owner.ok(&["remote", "deny", "ann"]);
    let limit = Instant::now() + Duration::from_secs(40);
    while watch.try_wait().unwrap().is_none() {
        assert!(
            Instant::now() < limit,
            "it went on after the owner denied it"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let out = watch.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(error(&out).contains("has changed"), "{}", error(&out));
}

#[test]
fn a_name_and_a_key_are_checked_before_they_are_kept() {
    let user = User::new();
    let key = user.key();
    assert_eq!(user.key(), key, "the key has to stay the same");
    for bad in [
        vec!["remote", "allow", "ann", "not a key"],
        vec!["remote", "allow", "an/n", &key],
        vec!["remote", "allow", "ann", &key, "--role", "king"],
        vec!["remote", "allow", "ann", &key, "--takes", "gpu"],
        vec!["remote", "deny", "nobody"],
        vec!["--host", "nowhere", "runs"],
        vec!["--host", "nowhere", "prune", "--older-than", "1d"],
    ] {
        assert!(!user.run(&bad).status.success(), "{bad:?}");
    }
    user.ok(&[
        "remote", "allow", "ann", &key, "--role", "worker", "--takes", "gpu",
    ]);
    let ann = &user.json(&["remote"])["allowed"]["ann"];
    assert_eq!(ann["takes"], json!(["gpu"]));
    let twice = user.run(&["remote", "allow", "bob", &key]);
    assert!(error(&twice).contains("ann already has that key"));
}

/// Someone who gets a copy of a store sees whose signatures it has, once they know them.
#[tokio::test]
async fn a_signature_counts_for_whoever_knows_the_key_also_after_a_denial() {
    let folder = tempfile::tempdir().unwrap();
    let store = folder.path().join("store.db");
    let flow = Flow::new("f").task(Task::new("t", |_| async { Ok(json!(1)) }));
    Engine::new(&store).run(&flow, json!({})).await.unwrap();

    let auditor = User::new();
    let verify = || {
        let store = store.to_str().unwrap();
        auditor.run(&["--store", store, "verify", "--all", "--json"])
    };
    let seen = verify();
    assert!(!seen.status.success());
    assert!(error(&seen).contains("1 run has a signature"), "{seen:?}");
    let seen: Value = serde_json::from_slice(&seen.stdout).unwrap();
    assert_eq!(seen[0]["intact"], true);
    assert_eq!(seen[0]["unproven"]["why"], "unknown_key");

    let key = seen[0]["unproven"]["key"].as_str().unwrap();
    auditor.ok(&["remote", "allow", "ana", key, "--role", "viewer"]);
    assert!(verify().status.success());
    auditor.ok(&["remote", "deny", "ana"]);
    assert!(verify().status.success(), "what ana signed is still hers");
}

/// A run that failed, whose content nobody else should see.
async fn a_failed_run(owner: &User) -> (PathBuf, String) {
    let store = owner.0.path().join("work.db");
    let flow = Flow::new("letters").task(Task::new("broken", |_| async {
        Err::<Value, _>(TaskError::msg("a private reason"))
    }));
    let report = Engine::new(&store).run(&flow, json!({})).await.unwrap();
    (store, report.run_id)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_is_pulled_by_who_may_read_it() {
    let (owner, guest) = (User::new(), User::new());
    let (store, run) = a_failed_run(&owner).await;
    let server = serve(&owner, &store);
    guest.ok(&["remote", "add", "work", &server.address, &owner.key()]);
    let key = guest.key();
    let pull = ["--host", "work", "pull", &run[..20]];

    owner.ok(&["remote", "allow", "ann", &key]);
    let out = guest.run(&pull);
    assert!(
        error(&out).contains("needs a role that reads content"),
        "{}",
        error(&out)
    );
    owner.ok(&["remote", "allow", "ann", &key, "--role", "reader"]);
    let out = guest.ok(&pull);
    assert!(out.contains(&run) && !out.contains("private"), "{out}");
    assert!(error(&guest.run(&pull)).contains("already here"));
    let out = guest.run(&["pull", &run]);
    assert!(error(&out).contains("with --host"), "{}", error(&out));

    // All of this is of the store of the guest.
    drop(server);
    let shown = guest.ok(&["show", &run]);
    assert!(shown.contains("a private reason"), "{shown}");
    assert!(shown.contains("pulled from work"), "{shown}");
    let runs = guest.ok(&["runs"]);
    assert!(runs.contains("PULLED FROM"), "{runs}");
    assert_eq!(
        guest.json(&["show", &run])["pulled"]["from"],
        json!(owner.key())
    );
    let replay = guest.json(&["replay", &run]);
    assert_eq!(replay["replay"]["run"], run);

    let store = store.to_str().unwrap();
    let taken = owner.ok(&["--store", store, "show", &run]);
    assert!(taken.contains("ann took a copy"), "{taken}");
    let shredded = owner.ok(&["--store", store, "shred", &run]);
    assert!(shredded.contains("2 copies of it went"), "{shredded}");
}

#[tokio::test]
async fn a_run_goes_in_a_file_to_a_machine_that_cannot_reach_this_one() {
    let (owner, guest, other) = (User::new(), User::new(), User::new());
    let (store, run) = a_failed_run(&owner).await;
    let store = store.to_str().unwrap();
    let pack = |to: &str| owner.run(&["--store", store, "pack", &run, "--for", to]);
    assert!(error(&pack("ann")).contains("neither a key nor a name"));
    owner.ok(&["remote", "allow", "ann", &guest.key()]);
    let file = owner.0.path().join("run.vetflow");
    std::fs::write(&file, pack("ann").stdout).unwrap();
    let file = file.to_str().unwrap();

    assert!(error(&other.run(&["unpack", file])).contains("with your key"));
    let out = error(&guest.run(&["unpack", file]));
    assert!(
        out.contains(&format!("vetflow remote trust <NAME> {}", owner.key())),
        "{out}"
    );
    guest.ok(&["remote", "trust", "bob", &owner.key()]);
    assert_eq!(guest.json(&["unpack", file])["run"], run);
    assert!(guest.ok(&["show", &run]).contains("a private reason"));
}
