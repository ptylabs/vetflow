//! Limits on what a task or a whole run may use. Usage is added up as the
//! calls report it, over every attempt, and once a limit is reached no other
//! call starts. The time limit stops an attempt that is running.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde::{Serialize, Serializer};
use tokio::time::Instant;

use crate::engine::SPAWNED_BY;
use crate::store::millis;
use crate::{HistoryEntry, TaskError, TaskState, Usage};

/// What a task or a run may use, set with [`crate::Task::budget`] or
/// [`crate::Flow::budget`]. Limits that are not set do not apply.
///
/// ```
/// # use std::time::Duration;
/// # use vetflow_core::Budget;
/// let budget = Budget::new().tokens(200_000).cost(0.50).steps(20);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize)]
#[non_exhaustive]
pub struct Budget {
    pub(crate) tokens: Option<u64>,
    pub(crate) cost: Option<f64>,
    #[serde(rename = "time_ms", serialize_with = "optional_millis")]
    pub(crate) time: Option<Duration>,
    pub(crate) steps: Option<u64>,
}

impl Budget {
    pub fn new() -> Self {
        Self::default()
    }

    /// Tokens of the model calls, in and out together.
    pub fn tokens(mut self, tokens: u64) -> Self {
        self.tokens = Some(tokens);
        self
    }

    /// Cost of the model calls, in the currency they are recorded in. A call
    /// that records tokens and no cost cannot be counted, so no other one
    /// starts after it.
    pub fn cost(mut self, cost: f64) -> Self {
        self.cost = Some(cost);
        self
    }

    /// Time with an attempt running. Verifiers, waits between attempts and
    /// people deciding do not count.
    pub fn time(mut self, time: Duration) -> Self {
        self.time = Some(time);
        self
    }

    /// Calls that the task makes with [`crate::TaskCtx::step`] and its
    /// verifiers with [`crate::VerifyCtx::step`]. Those answered from an
    /// earlier attempt do not count.
    pub fn steps(mut self, steps: u64) -> Self {
        self.steps = Some(steps);
        self
    }

    pub fn max_tokens(&self) -> Option<u64> {
        self.tokens
    }

    pub fn max_cost(&self) -> Option<f64> {
        self.cost
    }

    pub fn max_time(&self) -> Option<Duration> {
        self.time
    }

    pub fn max_steps(&self) -> Option<u64> {
        self.steps
    }

    /// Why it makes no sense, if it does not.
    pub(crate) fn unfit(&self) -> Option<&'static str> {
        if *self == Self::default() {
            return Some("a budget without limits");
        }
        let positive = self.tokens != Some(0)
            && self.steps != Some(0)
            && self.time != Some(Duration::ZERO)
            && self.cost.is_none_or(|cost| cost.is_finite() && cost > 0.0);
        (!positive).then_some("a budget with a limit that is not above zero")
    }
}

fn optional_millis<S: Serializer>(time: &Option<Duration>, to: S) -> Result<S::Ok, S::Error> {
    time.map(millis).serialize(to)
}

/// What was used of a [`Budget`].
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize)]
#[non_exhaustive]
pub struct Spent {
    pub tokens: u64,
    pub cost: f64,
    pub time_ms: i64,
    pub steps: u64,
    /// Whether some call recorded tokens and not what they cost.
    pub unpriced: bool,
}

impl Spent {
    pub(crate) fn add(&mut self, usage: Usage) {
        self.tokens += u64::from(usage.input_tokens) + u64::from(usage.output_tokens);
        self.cost += usage.cost.unwrap_or(0.0);
        self.unpriced |= usage.cost.is_none();
    }

    /// Everything that `attempts` used. Attempts that ran at the same time
    /// count that time once.
    pub(crate) fn of<'a>(attempts: impl Iterator<Item = &'a AttemptUse>) -> Self {
        let mut spent = Self::default();
        let mut periods = Vec::new();
        for attempt in attempts {
            spent.tokens += attempt.spent.tokens;
            spent.cost += attempt.spent.cost;
            spent.steps += attempt.spent.steps;
            spent.unpriced |= attempt.spent.unpriced;
            periods.push((attempt.started_at, attempt.ended_at));
        }
        periods.sort_unstable();
        let mut counted_until = i64::MIN;
        for (start, end) in periods {
            spent.time_ms += (end - start.max(counted_until)).max(0);
            counted_until = counted_until.max(end);
        }
        spent
    }
}

/// The budget of a task or a run as the store keeps it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct BudgetEntry {
    /// The task, an instance of one or a flow inside the run, or `None` for
    /// the whole run.
    pub task: Option<String>,
    pub limits: Budget,
    /// Over all its attempts since someone last retried it by hand.
    pub used: Spent,
}

/// What one attempt used, as the store tells it.
pub(crate) struct AttemptUse {
    pub task: String,
    /// Without the time, which the two below give.
    pub spent: Spent,
    /// Unix ms.
    pub started_at: i64,
    pub ended_at: i64,
    /// Whether someone retried the task by hand after it.
    pub before_retry: bool,
}

/// What the calls of one attempt used and when the last one ended, in unix ms.
pub(crate) type CallsOf = HashMap<(String, u32), (Spent, i64)>;

/// The budget of a task, or of a flow, whose `name` is `None` for the run's own.
pub(crate) struct Declared {
    pub name: Option<String>,
    pub is_flow: bool,
    pub limits: Budget,
}

impl Declared {
    /// What `attempts` used of it. A flow counts everything in it, and a task
    /// starts over when someone retries it by hand.
    pub fn used(&self, attempts: &[AttemptUse]) -> Spent {
        Spent::of(attempts.iter().filter(|attempt| match &self.name {
            None => true,
            Some(flow) if self.is_flow => is_inside(&attempt.task, flow),
            Some(task) => attempt.task == *task && !attempt.before_retry,
        }))
    }
}

/// Whether `task` belongs to the flow that the run calls `flow`.
fn is_inside(task: &str, flow: &str) -> bool {
    task.strip_prefix(flow)
        .is_some_and(|rest| rest.starts_with('/'))
}

/// The reason in the history of an attempt whose process died.
pub(crate) const INTERRUPTED: &str = "interrupted; restarting";
/// The same when it had happened too many times in a row, and so counts as a failure.
pub(crate) const KILLED: &str =
    "the process died again and again while this ran, which may be what brings it down";

/// Whether that is why an attempt ended, so that nobody saw when.
pub(crate) fn is_interruption(reason: &str) -> bool {
    reason == INTERRUPTED || reason.ends_with(KILLED)
}

/// What each attempt of a run used, from its history and its calls.
/// Limit: nobody saw when an interrupted attempt ended, so its time counts up
/// to the last step it stored, and so does that of one still running.
pub(crate) fn uses(history: &[HistoryEntry], mut calls: CallsOf) -> Vec<AttemptUse> {
    let mut attempts: Vec<AttemptUse> = Vec::new();
    // The attempt that runs now of each task, by its place in `attempts`.
    let mut running: HashMap<&str, usize> = HashMap::new();
    let mut previous: HashMap<&str, TaskState> = HashMap::new();
    // Mapped and spawned tasks and flows, whose instances and tasks do the
    // work. They get an output when they start or are started by another task.
    let mut without_work: HashSet<&str> = HashSet::new();
    for entry in history {
        let (Some(task), Ok(state)) = (entry.task.as_deref(), entry.state.parse::<TaskState>())
        else {
            continue;
        };
        let before = previous.insert(task, state);
        if let Some(at) = running.remove(task) {
            let interrupted = match entry.reason.as_deref() {
                Some(reason) => is_interruption(reason),
                None => state == TaskState::Pending,
            };
            if !interrupted {
                attempts[at].ended_at = entry.at;
            }
        }
        if state == TaskState::Running {
            if entry.output.is_some() || entry.actor.starts_with(SPAWNED_BY) {
                without_work.insert(task);
            }
            if without_work.contains(task) {
                continue;
            }
            let (spent, last_call) = calls
                .remove(&(task.to_owned(), entry.attempt))
                .unwrap_or((Spent::default(), entry.at));
            running.insert(task, attempts.len());
            attempts.push(AttemptUse {
                task: task.to_owned(),
                spent,
                started_at: entry.at,
                ended_at: last_call,
                before_retry: false,
            });
        }
        // A person who rejects an output or stops an attempt also makes the
        // task pending, but it had not ended then.
        let had_ended = before.is_some_and(|state| {
            !matches!(
                state,
                TaskState::Pending | TaskState::Running | TaskState::Waiting
            )
        });
        if state == TaskState::Pending && had_ended && entry.actor.starts_with("user:") {
            for attempt in attempts.iter_mut().filter(|attempt| attempt.task == task) {
                attempt.before_retry = true;
            }
        }
    }
    attempts
}

/// Keeps what a task or a run has used of its budget while it runs.
pub(crate) struct Account {
    /// How a message names it, as "the task" or "the run".
    owner: String,
    limits: Budget,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// Its time is that of the attempts that ended, without those in `running`.
    spent: Spent,
    running: u32,
    /// Since when at least one attempt runs.
    since: Option<Instant>,
}

impl State {
    fn time(&self) -> Duration {
        let ended = Duration::from_millis(self.spent.time_ms.max(0).unsigned_abs());
        ended + self.since.map_or(Duration::ZERO, |since| since.elapsed())
    }
}

impl Account {
    pub fn new(owner: String, limits: Budget, spent: Spent) -> Arc<Self> {
        Arc::new(Self {
            owner,
            limits,
            state: Mutex::new(State {
                spent,
                ..State::default()
            }),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Fails when no other call to a model may start.
    fn check(&self, state: &State) -> Result<(), TaskError> {
        if let Some(limit) = self
            .limits
            .tokens
            .filter(|&limit| state.spent.tokens >= limit)
        {
            return Err(self.used_up(format!("{limit} tokens")));
        }
        if let Some(limit) = self.limits.cost {
            if state.spent.cost >= limit {
                return Err(self.used_up(format!("{limit} in cost")));
            }
            if state.spent.unpriced {
                return Err(TaskError::over_budget(format!(
                    "{} has a budget in cost, and a call recorded tokens without their cost",
                    self.owner
                )));
            }
        }
        if let Some(limit) = self.limits.steps.filter(|&n| state.spent.steps >= n) {
            return Err(self.used_up(format!("{limit} steps")));
        }
        Ok(())
    }

    /// Why no other call may start, if that is so.
    pub fn refused(self: &Arc<Self>) -> Option<String> {
        let out_of_time = match Accounts(vec![Arc::clone(self)]).time_left() {
            Some((Duration::ZERO, err)) => Some(err),
            _ => None,
        };
        let err = out_of_time.or_else(|| self.check(&self.state()).err())?;
        Some(err.to_string())
    }

    fn used_up(&self, what: String) -> TaskError {
        TaskError::over_budget(format!("{} used up its budget of {what}", self.owner))
    }

    pub fn limits(&self) -> Budget {
        self.limits
    }

    /// What is used of it up to now.
    pub fn used(&self) -> Spent {
        let state = self.state();
        Spent {
            time_ms: millis(state.time()),
            ..state.spent
        }
    }

    fn time_left(&self) -> Option<Duration> {
        let limit = self.limits.time?;
        Some(limit.saturating_sub(self.state().time()))
    }
}

/// The budgets that count for one attempt, its own and those around it.
#[derive(Clone, Default)]
pub(crate) struct Accounts(pub Vec<Arc<Account>>);

impl Accounts {
    /// Counts a step that is about to make its call, or fails when it may not.
    pub fn take_step(&self) -> Result<(), TaskError> {
        for account in &self.0 {
            let mut state = account.state();
            account.check(&state)?;
            state.spent.steps += 1;
        }
        Ok(())
    }

    pub fn add(&self, usage: Usage) {
        for account in &self.0 {
            account.state().spent.add(usage);
        }
    }

    /// The shortest time left, with the error for when it runs out.
    pub fn time_left(&self) -> Option<(Duration, TaskError)> {
        let left = self.0.iter().filter_map(|account| {
            let limit = account.limits.time?;
            Some((account.time_left()?, account.used_up(format!("{limit:?}"))))
        });
        left.min_by_key(|(left, _)| *left)
    }

    /// Counts the time until the result is dropped.
    pub fn start_clock(&self) -> Clock {
        for account in &self.0 {
            let mut state = account.state();
            if state.running == 0 {
                state.since = Some(Instant::now());
            }
            state.running += 1;
        }
        Clock(self.clone())
    }
}

pub(crate) struct Clock(Accounts);

impl Drop for Clock {
    fn drop(&mut self) {
        for account in &self.0.0 {
            let mut state = account.state();
            state.running -= 1;
            if state.running == 0 {
                state.spent.time_ms = millis(state.time());
                state.since = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attempt(started_at: i64, ended_at: i64) -> AttemptUse {
        AttemptUse {
            task: "a".into(),
            spent: Spent::default(),
            started_at,
            ended_at,
            before_retry: false,
        }
    }

    #[test]
    fn time_that_two_attempts_share_counts_once() {
        let attempts = [
            attempt(50, 80),
            attempt(0, 100),
            attempt(90, 120),
            attempt(200, 210),
        ];
        assert_eq!(Spent::of(attempts.iter()).time_ms, 130);
    }

    #[test]
    fn the_clock_runs_from_the_first_attempt_to_the_last() {
        let limits = Budget::new().time(Duration::from_secs(60));
        let account = Account::new("the run".into(), limits, Spent::default());
        let accounts = Accounts(vec![account.clone()]);
        let pause = || std::thread::sleep(Duration::from_millis(40));
        let first = accounts.start_clock();
        pause();
        let second = accounts.start_clock();
        pause();
        drop(first);
        pause();
        drop(second);
        let used = account.state().time();
        assert!(used >= Duration::from_millis(119), "{used:?}");
        pause();
        assert_eq!(account.state().time(), used);
    }

    fn entry(task: &str, state: TaskState, actor: &str, at: i64) -> HistoryEntry {
        HistoryEntry {
            seq: at,
            task: Some(task.into()),
            attempt: 1,
            state: state.as_str().into(),
            reason: None,
            actor: actor.into(),
            output: None,
            labels: Vec::new(),
            at,
        }
    }

    fn times(history: &[HistoryEntry], calls: CallsOf) -> Vec<(i64, i64, bool)> {
        uses(history, calls)
            .iter()
            .map(|used| (used.started_at, used.ended_at, used.before_retry))
            .collect()
    }

    #[test]
    fn an_interrupted_attempt_counts_up_to_its_last_step() {
        use TaskState::{Pending, Running};
        let mut history = vec![
            entry("a", Running, "scheduler", 100),
            entry("a", Pending, "scheduler", 9_000),
        ];
        let calls = CallsOf::from([(("a".into(), 1), (Spent::default(), 400))]);
        history[1].reason = Some(INTERRUPTED.into());
        assert_eq!(times(&history, calls), [(100, 400, false)]);
        assert_eq!(times(&history, CallsOf::new()), [(100, 100, false)]);
        // A shutdown was there to see it end.
        history[1].reason = Some("stopped by shutdown".into());
        assert_eq!(times(&history, CallsOf::new()), [(100, 9_000, false)]);
    }

    #[test]
    fn only_a_retry_by_hand_starts_over() {
        use TaskState::{Failed, Pending, Running, Waiting};
        for (ended, actor, starts_over) in [
            (Failed, "user:ana", true),
            (Waiting, "user:ana", false),
            (Failed, "policy", false),
        ] {
            let history = [
                entry("a", Running, "scheduler", 0),
                entry("a", ended, "scheduler", 10),
                entry("a", Pending, actor, 20),
            ];
            assert_eq!(times(&history, CallsOf::new()), [(0, 10, starts_over)]);
        }
    }

    /// A mapped task, a flow and a spawned task are `running` while their
    /// instances wait, which is not work of their own.
    #[test]
    fn a_task_that_only_holds_others_uses_no_time() {
        use TaskState::{Done, Running};
        let mut mapped = entry("mapped", Running, "scheduler", 0);
        mapped.output = Some("its list".into());
        let history = [
            mapped,
            entry("mapped", Running, "user:ana", 50),
            entry("mapped", Done, "scheduler", 90),
            entry("spawned", Running, "task:a", 0),
            entry("spawned", Done, "scheduler", 90),
        ];
        assert_eq!(times(&history, CallsOf::new()), []);
    }
}
