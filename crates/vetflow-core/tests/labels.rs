//! Labels on data, how far they reach, and the policies that refuse a flow
//! which would send labelled data where it must not go.

mod common;

use std::time::Duration;

use common::TempStore;
use rusqlite::Connection;
use serde_json::{Value, json};
use vetflow_core::{
    Break, Control, Engine, Flow, Map, OnReject, Policy, RunIf, RunState, Spawned, Store, Task,
    TaskError, Verdict,
};

fn task(name: &str) -> Task {
    Task::new(name, |_| async { Ok(json!([1])) })
}

fn customers() -> Task {
    task("customers").labels(["pii"])
}

/// Takes the personal data out of what it reads, and a verifier agrees.
fn anonymise() -> Task {
    task("anonymise")
        .after(["customers"])
        .removes(["pii"])
        .sends_to([] as [&str; 0])
        .verify("no_names", |_| async { Ok(Verdict::Pass) })
}

fn flow(tasks: impl IntoIterator<Item = Task>) -> Flow {
    tasks.into_iter().fold(Flow::new("crm"), Flow::task)
}

/// Why a flow is refused, or an empty text when it is not.
fn refused(flow: Flow) -> String {
    flow.check()
        .map_or_else(|err| err.to_string(), |()| String::new())
}

fn no_pii_to_openai(tasks: impl IntoIterator<Item = Task>) -> String {
    refused(flow(tasks).policy(Policy::deny("pii").to(["openai"])))
}

/// The labels of each entry of a task's history, with its state.
fn labels_of(store: &TempStore, run: &str, task: &str) -> Vec<(String, String)> {
    let history = Store::open(&store.0).unwrap().history(run).unwrap();
    let of_task = history
        .into_iter()
        .filter(|entry| entry.task.as_deref() == Some(task));
    of_task
        .map(|entry| (entry.state, entry.labels.join(" ")))
        .collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    let owned = expected
        .iter()
        .map(|(state, labels)| (state.to_string(), labels.to_string()));
    owned.collect()
}

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(10))
}

#[test]
fn a_task_that_sends_labelled_data_where_it_is_denied_is_refused() {
    let summary = || task("summary").after(["customers"]);
    let why = no_pii_to_openai([customers(), summary().sends_to(["files", "openai"])]);
    assert_eq!(
        why,
        "invalid flow crm: task `summary` sends to `openai` what it reads from `customers`, \
         labelled `pii`, and a policy denies it"
    );
    assert_eq!(
        no_pii_to_openai([customers(), summary().sends_to(["files"])]),
        ""
    );
    // Without a policy a label only informs.
    assert_eq!(
        refused(flow([customers(), summary().sends_to(["openai"])])),
        ""
    );
    // Neither does a policy on another label.
    let other = flow([customers(), summary().sends_to(["openai"])]).policy(Policy::deny("secret"));
    assert_eq!(refused(other), "");
}

#[test]
fn a_policy_without_destinations_denies_them_all() {
    let summary = |to: &[&str]| task("summary").after(["customers"]).sends_to(to.to_vec());
    let nowhere = |to| refused(flow([customers(), summary(to)]).policy(Policy::deny("pii")));
    assert!(nowhere(&["files"]).contains("sends to `files`"));
    assert_eq!(nowhere(&[]), "");
}

#[test]
fn a_label_reaches_every_task_after_it() {
    let load = || task("load").after(["clean"]).sends_to(["openai"]);
    let clean = task("clean").after(["customers"]).sends_to([] as [&str; 0]);
    let why = no_pii_to_openai([customers(), clean, load()]);
    assert!(
        why.contains("`load` sends to `openai` what it reads from `clean`"),
        "{why}"
    );
    let public = task("clean");
    assert_eq!(no_pii_to_openai([customers(), public, load()]), "");
    // One of several is enough, even if the task may not wait for it.
    let any = task("any")
        .after_any(["public", "customers"])
        .sends_to(["openai"]);
    let why = no_pii_to_openai([task("public"), customers(), any]);
    assert!(why.contains("from `customers`"), "{why}");
}

#[test]
fn a_task_that_does_not_say_where_it_sends_labelled_data_is_refused() {
    let why = no_pii_to_openai([customers(), task("summary").after(["customers"])]);
    assert_eq!(
        why,
        "invalid flow crm: task `summary` reads from `customers` data labelled `pii`, which has \
         a policy, and does not say with sends_to where it sends it"
    );
    let unrelated = task("other").after(["public"]);
    assert_eq!(
        no_pii_to_openai([customers(), task("public"), unrelated]),
        ""
    );
}

#[test]
fn a_task_that_makes_labelled_data_must_not_send_it_either() {
    let why = no_pii_to_openai([customers().sends_to(["openai"])]);
    assert!(
        why.contains("sends to `openai` what it makes, labelled `pii`"),
        "{why}"
    );
    let judged = customers().verifiers_send_to(["openai"]);
    assert!(no_pii_to_openai([judged]).contains("sends to `openai`"));
}

#[test]
fn saying_where_the_verifiers_send_it_does_not_speak_for_the_body() {
    let summary = || {
        task("summary")
            .after(["customers"])
            .verifiers_send_to(["anthropic"])
    };
    let why = no_pii_to_openai([customers(), summary()]);
    assert!(why.contains("does not say with sends_to"), "{why}");
    assert_eq!(
        no_pii_to_openai([customers(), summary().sends_to(["files"])]),
        ""
    );
}

#[test]
fn a_task_can_remove_a_label_when_something_checks_it() {
    let load = || task("load").after(["anonymise"]).sends_to(["openai"]);
    assert_eq!(no_pii_to_openai([customers(), anonymise(), load()]), "");
    let trusted = task("anonymise").after(["customers"]).removes(["pii"]);
    let why = refused(flow([customers(), trusted.clone()]));
    assert!(
        why.ends_with("`anonymise` removes the label `pii`, so it needs a verifier or an approval"),
        "{why}"
    );
    assert_eq!(refused(flow([customers(), trusted.approve("legal")])), "");
    // It still reads the data itself, and so do its verifiers.
    let why = no_pii_to_openai([customers(), anonymise().sends_to(["openai"])]);
    assert!(why.contains("from `customers`"), "{why}");
    let judged = anonymise().verifiers_send_to(["openai"]);
    assert!(no_pii_to_openai([customers(), judged]).contains("sends to `openai`"));
}

#[test]
fn what_no_verifier_saw_keeps_the_label() {
    // The reason an anonymiser failed with may quote the data it read.
    let report = |rule| {
        task("report")
            .after(["anonymise"])
            .run_if(rule)
            .sends_to(["openai"])
    };
    for rule in [RunIf::AllDone, RunIf::AnyFailed] {
        let why = no_pii_to_openai([customers(), anonymise(), report(rule)]);
        assert!(why.contains("from `anonymise`"), "{why}");
    }
    let each = |tolerate| {
        let map = Map::over("customers", "customer").tolerate(tolerate);
        task("anonymise")
            .map(map)
            .removes(["pii"])
            .sends_to([] as [&str; 0])
            .approve("legal")
    };
    let load = || task("load").after(["anonymise"]).sends_to(["openai"]);
    assert_eq!(no_pii_to_openai([customers(), each(0), load()]), "");
    let why = no_pii_to_openai([customers(), each(1), load()]);
    assert!(why.contains("from `anonymise`"), "{why}");
    // What a task spawns another with is no output, so nothing checks it.
    let step = task("step")
        .spawned(Spawned::by(["anonymise"], "x"))
        .sends_to(["openai"]);
    let why = no_pii_to_openai([customers(), anonymise(), step]);
    assert!(why.contains("from `anonymise`"), "{why}");
}

#[test]
fn a_label_goes_through_a_flow_used_as_a_task() {
    let inner = |to: &[&str]| {
        flow([
            task("clean").sends_to(to.to_vec()),
            task("total").after(["clean"]).sends_to([] as [&str; 0]),
        ])
    };
    let report = |to| {
        Task::flow("report", inner(to), "total")
            .after(["customers"])
            .params(|inputs, _| Ok(json!(inputs)))
    };
    let send = || task("send").after(["report"]).sends_to(["openai"]);
    let why = no_pii_to_openai([customers(), report(&["openai"])]);
    assert!(
        why.contains("`report/clean` sends to `openai` what it reads from the params of `report`"),
        "{why}"
    );
    let why = no_pii_to_openai([customers(), report(&[]), send()]);
    assert!(
        why.contains("`send` sends to `openai` what it reads from `report`"),
        "{why}"
    );
    // Without params made from its inputs, the flow never sees them.
    let apart = Task::flow("report", inner(&["openai"]), "total").after(["customers"]);
    assert_eq!(no_pii_to_openai([customers(), apart, send()]), "");
}

#[test]
fn a_label_goes_through_flows_inside_flows() {
    let deepest = flow([customers(), anonymise()]);
    let middle = |result: &str| flow([Task::flow("deep", deepest.clone(), result)]);
    let send = || task("send").after(["report"]).sends_to(["openai"]);
    let of = |result| no_pii_to_openai([Task::flow("report", middle(result), "deep"), send()]);
    assert!(of("customers").contains("what it reads from `report`"));
    assert_eq!(of("anonymise"), "");

    // The params that carry it reach the flows further in as well.
    let sender = flow([task("ask").sends_to(["openai"])]);
    let middle = flow([Task::flow("deep", sender, "ask")]);
    let report = Task::flow("report", middle, "deep")
        .after(["customers"])
        .params(|inputs, _| Ok(json!(inputs)));
    let why = no_pii_to_openai([customers(), report]);
    assert!(why.contains("`report/deep/ask` sends to `openai`"), "{why}");
}

#[test]
fn a_policy_holds_for_the_flow_that_has_it_and_those_inside() {
    let sender = || {
        flow([
            customers(),
            task("ask").after(["customers"]).sends_to(["openai"]),
        ])
    };
    let outside = |inner: Flow| flow([Task::flow("report", inner, "ask")]);
    assert!(refused(outside(sender()).policy(Policy::deny("pii"))).contains("`report/ask`"));
    let own = sender().policy(Policy::deny("pii"));
    assert!(refused(outside(own)).contains("`report/ask`"));
    // The policy of an inner flow says nothing about the one around it.
    let inner = flow([customers()]).policy(Policy::deny("pii"));
    let outer = flow([
        Task::flow("report", inner, "customers"),
        task("ask").after(["report"]).sends_to(["openai"]),
    ]);
    assert_eq!(refused(outer), "");
}

#[test]
fn declarations_that_make_no_sense_are_refused() {
    let none: [&str; 0] = [];
    let cases = [
        (flow([task("a").labels([""])]), "has an empty label"),
        (flow([anonymise().removes([""])]), "has an empty label"),
        (
            flow([task("a").sends_to([""])]),
            "sends to an empty destination",
        ),
        (
            flow([task("a").verifiers_send_to([""])]),
            "sends to an empty destination",
        ),
        (
            flow([anonymise().labels(["pii"])]),
            "both adds and removes the label `pii`",
        ),
        (
            flow([]).policy(Policy::deny("")),
            "a policy has an empty label",
        ),
        (
            flow([]).policy(Policy::deny("pii").to(none)),
            "the policy on `pii` denies no destination",
        ),
        (
            flow([]).policy(Policy::deny("pii").to([""])),
            "the policy on `pii` has an empty destination",
        ),
    ];
    for (flow, expected) in cases {
        let why = refused(flow);
        assert!(why.ends_with(expected), "{why}");
    }
    let report = || Task::flow("report", flow([task("a")]), "a");
    let on_a_flow = [
        (report().labels(["pii"]), "labels"),
        (report().removes(["pii"]), "labels to remove"),
        (report().sends_to(none), "destinations"),
        (report().verifiers_send_to(["openai"]), "destinations"),
    ];
    for (task, what) in on_a_flow {
        let why = refused(flow([task]));
        assert!(
            why.ends_with(&format!("is a flow, so it cannot have {what}")),
            "{why}"
        );
    }
}

#[tokio::test]
async fn a_flow_that_breaks_a_policy_leaves_no_run() {
    let store = TempStore::new();
    let broken = flow([customers().sends_to(["openai"])]).policy(Policy::deny("pii"));
    assert!(engine(&store).run(&broken, Value::Null).await.is_err());
    let runs = Store::open(&store.0).unwrap().runs(9, Default::default());
    assert!(runs.unwrap().is_empty());
}

#[tokio::test]
async fn the_history_keeps_the_labels_of_each_task() {
    let store = TempStore::new();
    let each = task("each")
        .map(Map::over("anonymise", "x"))
        .labels(["b", "a"]);
    let report = Task::flow("report", flow([task("total")]), "total")
        .after(["customers"])
        .params(|inputs, _| Ok(json!(inputs)));
    let tasks = [customers(), anonymise(), each, report, task("public")];
    let ran = engine(&store).run(&flow(tasks), Value::Null).await.unwrap();
    assert_eq!(ran.state, RunState::Succeeded);
    let of = |task| labels_of(&store, &ran.run_id, task);
    assert_eq!(
        of("customers"),
        pairs(&[("pending", "pii"), ("running", "pii"), ("done", "pii")])
    );
    // Only the verdict takes the label away.
    assert_eq!(
        of("anonymise"),
        pairs(&[
            ("pending", "pii"),
            ("running", "pii"),
            ("done", "pii"),
            ("verified", "")
        ])
    );
    let each = pairs(&[("pending", "a b"), ("running", "a b"), ("done", "a b")]);
    assert_eq!(of("each"), each);
    assert_eq!(of("each[0]"), each);
    assert_eq!(of("report").last().unwrap().1, "pii");
    assert_eq!(of("report/total").last().unwrap().1, "pii");
    assert!(of("public").iter().all(|(_, labels)| labels.is_empty()));
}

#[tokio::test]
async fn a_flow_ends_with_the_labels_of_its_result() {
    let store = TempStore::new();
    let clean = task("clean")
        .removes(["pii"])
        .verify("no_names", |_| async { Ok(Verdict::Pass) });
    let inner = flow([clean, Task::new("total", |_| async { Ok(json!(1)) })]);
    let report = Task::flow("report", inner, "total")
        .after(["customers"])
        .params(|inputs, _| Ok(json!(inputs)));
    let ran = engine(&store)
        .run(&flow([customers(), report]), Value::Null)
        .await
        .unwrap();
    // The params of the flow have the data, whatever its tasks do with it.
    let total = labels_of(&store, &ran.run_id, "report/total");
    assert_eq!(total.last().unwrap(), &("done".into(), "pii".into()));

    let customers = || flow([customers(), anonymise(), task("total").after(["anonymise"])]);
    let report = Task::flow("report", customers(), "total").after(["source"]);
    let ran = engine(&store)
        .run(&flow([task("source").labels(["eu"]), report]), Value::Null)
        .await
        .unwrap();
    assert_eq!(
        labels_of(&store, &ran.run_id, "report"),
        pairs(&[("pending", "eu"), ("running", "eu"), ("done", "")])
    );
}

#[tokio::test]
async fn an_output_that_waits_or_is_rejected_keeps_its_labels() {
    let store = TempStore::new();
    let anonymise = task("anonymise")
        .after(["customers"])
        .removes(["pii"])
        .verify("no_names", |_| async {
            Ok::<_, TaskError>(Verdict::Reject("there is a name".into()))
        })
        .on_reject(OnReject::Escalate);
    let flow = flow([customers(), anonymise]);
    let engine = engine(&store);
    let waiting = engine.run(&flow, Value::Null).await.unwrap();
    assert_eq!(waiting.state, RunState::Waiting);
    let run = &waiting.run_id;
    let last = || labels_of(&store, run, "anonymise").pop().unwrap();
    assert_eq!(last(), ("waiting".into(), "pii".into()));
    Store::open(&store.0)
        .unwrap()
        .request(run, Control::Approve, Some("anonymise"), "ana", None)
        .unwrap();
    engine.resume(&flow, run).await.unwrap();
    assert_eq!(last(), ("verified".into(), String::new()));
}

#[tokio::test]
async fn spawned_instances_have_the_labels_of_their_task() {
    let store = TempStore::new();
    let split = Task::new("split", |ctx| async move {
        ctx.spawn("step", 1)?;
        Ok(Value::Null)
    });
    let step = task("step").spawned(Spawned::by(["split"], "x"));
    let flow = flow([split.labels(["pii"]), step]);
    let ran = engine(&store).run(&flow, Value::Null).await.unwrap();
    assert_eq!(ran.state, RunState::Succeeded);
    let of = |task| labels_of(&store, &ran.run_id, task);
    let expected = pairs(&[("pending", "pii"), ("running", "pii"), ("done", "pii")]);
    assert_eq!(of("split"), expected);
    assert_eq!(of("step"), expected);
    assert_eq!(of("step[0]"), expected);
}

#[tokio::test]
async fn a_withdrawn_instance_keeps_the_labels_of_its_task() {
    let store = TempStore::new();
    let split = Task::new("split", |ctx| async move {
        ctx.spawn("step", 1)?;
        Ok(Value::Null)
    });
    let split = split.labels(["pii"]).verify("never", |_| async {
        Ok::<_, TaskError>(Verdict::Reject("no".into()))
    });
    let step = task("step").spawned(Spawned::by(["split"], "x"));
    let ran = engine(&store)
        .run(&flow([split, step]), Value::Null)
        .await
        .unwrap();
    assert_eq!(ran.state, RunState::Failed);
    assert_eq!(
        labels_of(&store, &ran.run_id, "step[0]"),
        pairs(&[("pending", "pii"), ("skipped", "pii")])
    );
}

#[tokio::test]
async fn labels_are_in_the_hash_chain() {
    let store = TempStore::in_file();
    let ran = engine(&store)
        .run(&flow([customers()]), Value::Null)
        .await
        .unwrap();
    let verify = || Store::open(&store.0).unwrap().verify(&ran.run_id).unwrap();
    assert_eq!(verify(), None);
    let conn = Connection::open(&store.0).unwrap();
    let last: i64 = conn
        .query_row(
            "SELECT MAX(seq) FROM transitions WHERE labels = '[\"pii\"]'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    conn.execute(
        "UPDATE transitions SET labels = NULL WHERE seq = ?1",
        [last],
    )
    .unwrap();
    assert_eq!(verify(), Some(Break::Transition(last)));
}
