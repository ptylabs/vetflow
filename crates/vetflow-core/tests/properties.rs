//! Random flows run on the real engine, checked against what `spec/Run.tla`
//! promises. Each task fails its first attempts, may have a verifier that
//! rejects the next ones, may wait for a person who turns down the first
//! outputs they see, and depends on random earlier tasks, on all of them or
//! on any. Without
//! interruptions the result of every task is known in advance. With the run
//! dropped at random moments and resumed, the history must still keep the
//! invariants of the model. The same has to hold when the flow is a task of
//! another one. `PROPTEST_CASES` runs more cases.

mod common;

use std::collections::HashMap;
use std::time::Duration;

use common::TempStore;
use proptest::prelude::*;
use serde_json::json;
use vetflow_core::{
    Control, Engine, Flow, HistoryEntry, OnReject, RunFilter, RunState, Store, Task, TaskError,
    TaskState, Verdict,
};

/// How one task behaves. Attempt `n` of its body fails while `n <= fails`,
/// and its verifier rejects the output while `n <= fails + rejects`. With an
/// approval, or a rejection under `Escalate`, a person decides, turning down
/// the first `person_rejects` outputs of the task and accepting the rest.
/// Any count can be `ALWAYS`, so that an interrupted task does not pass just
/// because its attempt numbers moved on.
#[derive(Debug, Clone)]
struct Plan {
    fails: u32,
    retries: u32,
    /// How many outputs the verifier rejects, if the task has one.
    verifier: Option<u32>,
    on_reject: OnReject,
    approval: bool,
    person_rejects: u32,
    /// Earlier tasks it runs after.
    deps: Vec<usize>,
    /// Whether one of them is enough.
    any: bool,
    /// How long the body takes, in milliseconds.
    sleep: u64,
}

const ALWAYS: u32 = 1000;

impl Plan {
    /// Whether something still decides on an output after the body.
    fn checked(&self) -> bool {
        self.verifier.is_some() || self.approval
    }

    fn needs_one(&self) -> bool {
        self.any && !self.deps.is_empty()
    }

    /// Whether it may run, given which tasks succeeded.
    fn ready(&self, succeeded: impl Fn(usize) -> bool) -> bool {
        let mut deps = self.deps.iter().map(|&d| succeeded(d));
        if self.needs_one() {
            deps.any(|ok| ok)
        } else {
            deps.all(|ok| ok)
        }
    }
}

fn name(i: usize) -> String {
    format!("t{i}")
}

fn policy() -> impl Strategy<Value = OnReject> {
    prop_oneof![
        (0..3u32).prop_map(OnReject::Retry),
        (0..3u32).prop_map(OnReject::Repair),
        Just(OnReject::Abort),
        Just(OnReject::Escalate),
    ]
}

fn times() -> impl Strategy<Value = u32> {
    prop_oneof![3 => 0..3u32, 1 => Just(ALWAYS)]
}

fn plans() -> impl Strategy<Value = Vec<Plan>> {
    let task = (
        times(),
        0..3u32,
        proptest::option::of(times()),
        policy(),
        any::<bool>(),
        times(),
        any::<u8>(),
        any::<bool>(),
        0..4u64,
    );
    proptest::collection::vec(task, 1..7).prop_map(|tasks| {
        tasks
            .into_iter()
            .enumerate()
            .map(
                |(
                    i,
                    (
                        fails,
                        retries,
                        verifier,
                        on_reject,
                        approval,
                        person_rejects,
                        mask,
                        any,
                        sleep,
                    ),
                )| {
                    Plan {
                        fails,
                        retries,
                        verifier,
                        on_reject,
                        approval,
                        person_rejects,
                        deps: (0..i).filter(|d| mask & (1 << d) != 0).collect(),
                        any,
                        sleep,
                    }
                },
            )
            .collect()
    })
}

fn flow(plans: &[Plan], max_parallel: usize) -> Flow {
    let mut flow = Flow::new("prop").max_parallel(max_parallel);
    for (i, plan) in plans.iter().enumerate() {
        let (fails, sleep) = (plan.fails, plan.sleep);
        let mut task = Task::new(name(i), move |ctx| async move {
            tokio::time::sleep(Duration::from_millis(sleep)).await;
            if ctx.attempt <= fails {
                return Err(TaskError::msg(format!("attempt {} fails", ctx.attempt)));
            }
            Ok(json!(ctx.attempt))
        })
        .retries(plan.retries)
        .retry_delay(Duration::ZERO)
        .on_reject(plan.on_reject);
        let deps = plan.deps.iter().map(|&d| name(d));
        task = if plan.needs_one() {
            task.after_any(deps)
        } else {
            task.after(deps)
        };
        if let Some(rejects) = plan.verifier {
            let last_rejected = fails + rejects;
            task = task.verify("enough", move |ctx| async move {
                let attempt = ctx.output.as_u64().unwrap_or(0);
                Ok(if attempt <= u64::from(last_rejected) {
                    Verdict::Reject(format!("attempt {attempt} is rejected"))
                } else {
                    Verdict::Pass
                })
            });
        }
        if plan.approval {
            task = task.approve("people");
        }
        flow = flow.task(task);
    }
    flow
}

/// The flow itself, or another one with it as the task `part`.
fn maybe_inside(flow: Flow, inside: bool) -> Flow {
    if inside {
        Flow::new("outer").task(Task::flow("part", flow, name(0)))
    } else {
        flow
    }
}

/// The history of the generated tasks and of the run, with the names the
/// tasks have by themselves, after checking how `part` ended.
fn without_outer(history: Vec<HistoryEntry>) -> Vec<HistoryEntry> {
    let last = |task: &str| {
        let mut entries = history.iter().rev();
        let last = entries.find(|entry| entry.task.as_deref() == Some(task))?;
        Some(last.state.parse::<TaskState>().unwrap())
    };
    let inner = history.iter().filter_map(|entry| entry.task.as_deref());
    let inner: Vec<TaskState> = inner
        .filter(|task| task.starts_with("part/"))
        .filter_map(last)
        .collect();
    if let Some(part) = last("part") {
        let expected = match run_state_of(&inner) {
            RunState::Succeeded => last("part/t0"),
            RunState::Failed => Some(TaskState::Failed),
            _ => Some(TaskState::Cancelled),
        };
        assert_eq!(Some(part), expected, "the state of the flow");
    }
    history
        .into_iter()
        .filter(|entry| entry.task.as_deref() != Some("part"))
        .map(|mut entry| {
            entry.task = entry.task.map(|task| task.replace("part/", ""));
            entry
        })
        .collect()
}

/// What an uninterrupted run does with a task: its final state, how many
/// attempts it starts, and whether its rejection aborts the run.
struct Expected {
    state: TaskState,
    attempts: u32,
    aborts: bool,
}

fn expected(plans: &[Plan]) -> Vec<Expected> {
    let mut out: Vec<Expected> = Vec::new();
    for plan in plans {
        if !plan.ready(|d| out[d].state.succeeded()) {
            out.push(Expected {
                state: TaskState::Skipped,
                attempts: 0,
                aborts: false,
            });
            continue;
        }
        out.push(expected_task(plan));
    }
    out
}

/// Plays one task attempt by attempt, as the engine runs it.
fn expected_task(plan: &Plan) -> Expected {
    let allowed = match plan.on_reject {
        OnReject::Retry(n) | OnReject::Repair(n) => n,
        OnReject::Abort | OnReject::Escalate => 0,
    };
    let ends = |state, attempts, aborts| Expected {
        state,
        attempts,
        aborts,
    };
    let (mut retries, mut rejections, mut decisions) = (0, 0, 0);
    let mut attempt = 0;
    loop {
        attempt += 1;
        if attempt <= plan.fails {
            if retries == plan.retries {
                return ends(TaskState::Failed, attempt, false);
            }
            retries += 1;
            continue;
        }
        let verifier_rejects = plan
            .verifier
            .is_some_and(|rejects| attempt <= plan.fails + rejects);
        if verifier_rejects && plan.on_reject == OnReject::Escalate {
            // The person takes over the rejection, and turning it down too
            // fails the task.
            decisions += 1;
            let state = if decisions > plan.person_rejects {
                TaskState::Verified
            } else {
                TaskState::Failed
            };
            return ends(state, attempt, false);
        }
        let person_rejects = !verifier_rejects && plan.approval && {
            decisions += 1;
            decisions <= plan.person_rejects
        };
        if verifier_rejects || person_rejects {
            if rejections == allowed {
                let aborts = plan.on_reject == OnReject::Abort;
                return ends(TaskState::Failed, attempt, aborts);
            }
            rejections += 1;
            continue;
        }
        let state = if plan.checked() {
            TaskState::Verified
        } else {
            TaskState::Done
        };
        return ends(state, attempt, false);
    }
}

fn run_state_of(states: &[TaskState]) -> RunState {
    if states.contains(&TaskState::Failed) {
        RunState::Failed
    } else if states.contains(&TaskState::Cancelled) {
        RunState::Cancelled
    } else {
        RunState::Succeeded
    }
}

fn engine(store: &TempStore) -> Engine {
    Engine::new(&store.0).poll_interval(Duration::from_millis(2))
}

/// The person of every plan: how many decisions they have sent per task.
struct People<'a> {
    plans: &'a [Plan],
    sent: Vec<u32>,
}

impl People<'_> {
    /// Decides on every task the run waits for, turning down the first
    /// `person_rejects` outputs of each.
    fn decide(&mut self, store: &TempStore, run_id: &str) {
        let mut store = Store::open(&store.0).unwrap();
        for snapshot in store.task_states(run_id).unwrap() {
            if snapshot.state != TaskState::Waiting {
                continue;
            }
            let task = snapshot.task.trim_start_matches("part/");
            let i = task[1..].parse::<usize>().unwrap();
            self.sent[i] += 1;
            let (action, reason) = if self.sent[i] <= self.plans[i].person_rejects {
                (Control::Reject, Some("not yet"))
            } else {
                (Control::Approve, None)
            };
            store
                .request(run_id, action, Some(&snapshot.task), "person", reason)
                .unwrap();
        }
    }
}

/// Runs the flow, dropping the run after each of `stops` milliseconds and
/// resuming it, then lets the last resume finish. Whenever the run stops to
/// wait for people, they decide and it is resumed. Returns the run id.
async fn run_with_stops(store: &TempStore, flow: &Flow, plans: &[Plan], stops: &[u64]) -> String {
    let engine = engine(store);
    let mut people = People {
        plans,
        sent: vec![0; plans.len()],
    };
    let mut run_id: Option<String> = None;
    let mut stops = stops.iter();
    loop {
        let limit = stops.next().map(|&ms| Duration::from_millis(ms));
        let result = match (&run_id, limit) {
            (None, Some(limit)) => tokio::time::timeout(limit, engine.run(flow, json!({}))).await,
            (Some(id), Some(limit)) => tokio::time::timeout(limit, engine.resume(flow, id)).await,
            (None, None) => Ok(engine.run(flow, json!({})).await),
            (Some(id), None) => Ok(engine.resume(flow, id).await),
        };
        if run_id.is_none() {
            let runs = Store::open(&store.0)
                .unwrap()
                .runs(1, RunFilter::default())
                .unwrap();
            run_id = Some(runs[0].id.clone());
        }
        let Ok(report) = result else { continue };
        let report = report.unwrap();
        let id = run_id.clone().unwrap();
        if report.state != RunState::Waiting {
            return id;
        }
        people.decide(store, &id);
    }
}

/// Checks the history of a finished run against the invariants of
/// `spec/Run.tla`, plus the order the dependencies impose. Returns the
/// final state of every task.
fn check_history(plans: &[Plan], history: &[HistoryEntry]) -> Vec<TaskState> {
    let index: HashMap<String, usize> = (0..plans.len()).map(|i| (name(i), i)).collect();
    let mut current: Vec<Option<TaskState>> = vec![None; plans.len()];
    let mut last_attempt = vec![0u32; plans.len()];
    let mut retries_used = vec![0u32; plans.len()];
    let mut rejections_used = vec![0u32; plans.len()];
    let mut closed = None;
    let mut run_waits = false;

    for entry in history {
        assert!(closed.is_none(), "{entry:?} came after the run closed");
        let Some(task) = &entry.task else {
            let state: RunState = entry.state.parse().unwrap();
            if state.is_terminal() {
                closed = Some(state);
            }
            run_waits = state == RunState::Waiting;
            continue;
        };
        let by_person = entry.actor.starts_with("user:");
        let i = index[task];
        // While the run waits nothing moves until a person decides. A turned
        // down output that fails its task is recorded by the scheduler.
        let decided = by_person
            || current[i] == Some(TaskState::Waiting) && entry.state == TaskState::Failed.as_str();
        assert!(
            !run_waits || decided,
            "{entry:?} moved while the run waited"
        );
        run_waits = false;
        let plan = &plans[i];
        let state: TaskState = entry.state.parse().unwrap();
        let previous = current[i];

        // Only these transitions exist when nobody sends a control request.
        let allowed = match previous {
            None => state == TaskState::Pending,
            Some(TaskState::Pending) => matches!(
                state,
                TaskState::Running | TaskState::Skipped | TaskState::Cancelled
            ),
            Some(TaskState::Running) => matches!(
                state,
                TaskState::Done | TaskState::Pending | TaskState::Failed | TaskState::Cancelled
            ),
            // `done` is final unless a verifier or a person still has to
            // decide. With an approval only a person makes it `verified`.
            Some(TaskState::Done) if plan.checked() => match state {
                TaskState::Verified => !plan.approval,
                TaskState::Waiting => plan.approval || plan.on_reject == OnReject::Escalate,
                TaskState::Pending | TaskState::Failed | TaskState::Cancelled => true,
                _ => false,
            },
            // Only a person's decision ends the wait.
            Some(TaskState::Waiting) => {
                matches!(
                    state,
                    TaskState::Verified | TaskState::Pending | TaskState::Failed
                ) && (by_person || state == TaskState::Failed)
                    || state == TaskState::Cancelled
            }
            Some(_) => false,
        };
        assert!(
            allowed,
            "{task} went from {previous:?} to {state}: {entry:?}"
        );

        // Each attempt starts with `running` and takes the next number, and
        // every other entry belongs to the attempt that ran last.
        if state == TaskState::Running {
            assert_eq!(entry.attempt, last_attempt[i] + 1, "{entry:?}");
            last_attempt[i] = entry.attempt;
            let succeeded = |d: usize| {
                let wanted = if plans[d].checked() {
                    TaskState::Verified
                } else {
                    TaskState::Done
                };
                current[d] == Some(wanted)
            };
            assert!(
                plan.ready(succeeded),
                "{task} started before its dependencies"
            );
        } else {
            assert_eq!(entry.attempt, last_attempt[i], "{entry:?}");
        }

        if state == TaskState::Pending && entry.actor == "policy" {
            retries_used[i] += 1;
            assert!(retries_used[i] <= plan.retries, "{task} retried too often");
        }
        if state == TaskState::Pending && (entry.actor == "verifier" || by_person) {
            rejections_used[i] += 1;
            let allowed = match plan.on_reject {
                OnReject::Retry(n) | OnReject::Repair(n) => n,
                OnReject::Abort | OnReject::Escalate => 0,
            };
            assert!(rejections_used[i] <= allowed, "{task} ran again too often");
        }
        current[i] = Some(state);
    }

    let finals: Vec<TaskState> = current
        .iter()
        .enumerate()
        .map(|(i, state)| state.unwrap_or_else(|| panic!("t{i} has no history")))
        .collect();
    for (i, state) in finals.iter().enumerate() {
        let finished = match state {
            TaskState::Done => !plans[i].checked(),
            TaskState::Pending | TaskState::Running | TaskState::Waiting => false,
            _ => true,
        };
        assert!(finished, "the run closed with t{i} {state}");
    }
    assert_eq!(closed, Some(run_state_of(&finals)));
    finals
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Without interruptions every task ends as worked out in advance and
    /// starts exactly as many attempts as it needs.
    #[test]
    fn an_uninterrupted_run_ends_as_predicted(
        plans in plans(),
        max_parallel in 1..4usize,
        inside in any::<bool>(),
    ) {
        let store = TempStore::new();
        let flow = maybe_inside(flow(&plans, max_parallel), inside);
        let run_id = runtime().block_on(run_with_stops(&store, &flow, &plans, &[]));
        let history = without_outer(Store::open(&store.0).unwrap().history(&run_id).unwrap());
        let finals = check_history(&plans, &history);

        let expected = expected(&plans);
        // An abort cancels whatever else is still open at that moment, which
        // depends on timing, so only the run state is known.
        if expected.iter().any(|e| e.aborts) {
            prop_assert!(finals.contains(&TaskState::Failed));
            return Ok(());
        }
        for (i, want) in expected.iter().enumerate() {
            let task = name(i);
            let attempts = history
                .iter()
                .filter(|e| e.task.as_deref() == Some(task.as_str()) && e.state == "running")
                .count();
            prop_assert_eq!(finals[i], want.state, "state of {}", task);
            prop_assert_eq!(attempts, want.attempts as usize, "attempts of {}", task);
        }
    }

    /// A run dropped at random moments and resumed each time still keeps
    /// every invariant and an unbroken hash chain, and the last resume
    /// closes it.
    #[test]
    fn an_interrupted_run_keeps_the_invariants(
        plans in plans(),
        max_parallel in 1..4usize,
        inside in any::<bool>(),
        stops in proptest::collection::vec(0..25u64, 1..5),
    ) {
        let store = TempStore::new();
        let flow = maybe_inside(flow(&plans, max_parallel), inside);
        let run_id = runtime().block_on(run_with_stops(&store, &flow, &plans, &stops));
        let store = Store::open(&store.0).unwrap();
        check_history(&plans, &without_outer(store.history(&run_id).unwrap()));
        prop_assert_eq!(store.verify(&run_id).unwrap(), None);
    }
}

/// The checks above must reject a history that breaks the model, or they
/// prove nothing.
#[test]
fn the_history_check_catches_a_finished_task_that_runs_again() {
    let plans = vec![Plan {
        fails: 0,
        retries: 0,
        verifier: None,
        on_reject: OnReject::default(),
        approval: false,
        person_rejects: 0,
        deps: vec![],
        any: false,
        sleep: 0,
    }];
    let entry = |seq, state: &str, attempt| HistoryEntry {
        seq,
        task: Some(name(0)),
        attempt,
        state: state.into(),
        reason: None,
        actor: "scheduler".into(),
        output: None,
        labels: Vec::new(),
        at: 0,
    };
    let history = vec![
        entry(1, "pending", 0),
        entry(2, "running", 1),
        entry(3, "done", 1),
        entry(4, "running", 2),
        entry(5, "done", 2),
    ];
    let caught = std::panic::catch_unwind(|| check_history(&plans, &history));
    assert!(caught.is_err());
}
