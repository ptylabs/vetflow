//! Verifiers look at a task's output before it counts, and a policy decides
//! what a rejection does.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::TaskError;
use crate::budget::Accounts;
use crate::earlier::EarlierRuns;
use crate::journal::{Journal, StepCtx};
use crate::pool::{Pool, Turn, Turns};

/// What a verifier says about an output.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Verdict {
    Pass,
    /// Passes, with something worth keeping next to the verdict.
    Note(String),
    /// Rejected, with feedback that says what is wrong.
    Reject(String),
}

impl Verdict {
    pub(crate) fn passes(&self) -> bool {
        !matches!(self, Self::Reject(_))
    }
}

/// What a verifier receives: the output and what the attempt that made it
/// started from.
pub struct VerifyCtx {
    pub run_id: String,
    pub task: String,
    pub attempt: u32,
    pub output: Arc<Value>,
    pub inputs: Arc<BTreeMap<String, Value>>,
    pub params: Arc<Value>,
    pub(crate) journal: Journal,
    pub(crate) turns: Turns,
    pub(crate) earlier: EarlierRuns,
}

impl VerifyCtx {
    /// What this task returned in up to `last` earlier runs, the newest first. They
    /// are the runs of the flow that succeeded before the task began in this one,
    /// with the same params except those that `across` names, such as the day. A
    /// replay gets what the run it replays got, as long as those runs are kept.
    ///
    /// Limit: params are encrypted, so it opens those of each earlier run until it
    /// has enough, which is slow after thousands of runs with others.
    pub async fn earlier(&self, last: usize, across: &[&str]) -> Result<Vec<Value>, TaskError> {
        let (earlier, run_id, task) =
            (self.earlier.clone(), self.run_id.clone(), self.task.clone());
        let across: Vec<String> = across.iter().map(|&name| name.to_owned()).collect();
        let read = move || earlier.accepted_before(&run_id, &task, last, &across);
        tokio::task::spawn_blocking(read).await?
    }

    /// A copy of what reads other runs, for code that runs apart from the verifier.
    #[doc(hidden)]
    pub fn earlier_runs(&self) -> EarlierRuns {
        self.earlier.clone()
    }

    /// Makes a call to the outside world once, like [`TaskCtx::step`]. It is
    /// stored among the steps of the task as `<verifier>/<name>`, counts
    /// against the same [budget](crate::Budget), and is answered from the
    /// store when a later attempt gives the verifier the same `request`.
    ///
    /// [`TaskCtx::step`]: crate::TaskCtx::step
    pub async fn step<T, R, F, Fut>(&self, name: &str, request: R, call: F) -> Result<T, TaskError>
    where
        T: Serialize + DeserializeOwned,
        R: Serialize,
        F: FnOnce(R, StepCtx) -> Fut,
        Fut: Future<Output = Result<T, TaskError>>,
    {
        self.journal.step(name, request, call).await
    }

    /// Waits for a slot of `pool` for one call, like [`TaskCtx::turn`]. It can be
    /// the pool of the task itself, which has left its slot by then.
    ///
    /// [`TaskCtx::turn`]: crate::TaskCtx::turn
    pub async fn turn(&self, pool: &Pool) -> Result<Turn, TaskError> {
        self.turns.take(pool).await
    }

    /// A copy of what takes turns, for code that runs apart from the verifier.
    #[doc(hidden)]
    pub fn turns(&self) -> Turns {
        self.turns.clone()
    }

    /// A copy of the journal, for code that runs apart from the verifier.
    #[doc(hidden)]
    pub fn journal(&self) -> Journal {
        self.journal.clone()
    }
}

/// Adds up what the calls of a step used, here and in the
/// budgets they count for.
#[derive(Clone, Default)]
pub(crate) struct Meter {
    total: Arc<Mutex<Option<Usage>>>,
    accounts: Accounts,
}

impl Meter {
    pub fn new(accounts: Accounts) -> Self {
        Self {
            total: Arc::default(),
            accounts,
        }
    }

    pub fn add(&self, usage: Usage) {
        self.accounts.add(usage);
        let mut total = self.total.lock().unwrap_or_else(PoisonError::into_inner);
        *total = Some(match total.take() {
            None => usage,
            Some(before) => before.add(usage),
        });
    }

    /// `None` when nothing was recorded.
    pub fn total(&self) -> Option<Usage> {
        *self.total.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Tokens and cost of the model calls of a step.
#[derive(Debug, Clone, Copy, PartialEq, Default, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct Usage {
    pub input_tokens: u32,
    pub output_tokens: u32,
    /// In whatever currency the prices it was worked out from use, and only
    /// when there were any.
    pub cost: Option<f64>,
}

impl Usage {
    pub fn tokens(input: u32, output: u32) -> Self {
        Self {
            input_tokens: input,
            output_tokens: output,
            cost: None,
        }
    }

    pub fn with_cost(self, cost: impl Into<Option<f64>>) -> Self {
        Self {
            cost: cost.into(),
            ..self
        }
    }

    fn add(self, other: Usage) -> Usage {
        let cost = match (self.cost, other.cost) {
            (None, None) => None,
            (a, b) => Some(a.unwrap_or(0.0) + b.unwrap_or(0.0)),
        };
        Usage {
            input_tokens: self.input_tokens.saturating_add(other.input_tokens),
            output_tokens: self.output_tokens.saturating_add(other.output_tokens),
            cost,
        }
    }
}

/// What happens when a verifier rejects an output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OnReject {
    /// Run the task again unchanged, up to this many more times.
    Retry(u32),
    /// Run it again with the feedback of every earlier rejection in
    /// `ctx.feedback`, up to this many more times.
    Repair(u32),
    /// Fail the whole run at once.
    Abort,
    /// Leave the output to a person, who approves it as `verified` or
    /// rejects it, which fails the task.
    Escalate,
}

impl Default for OnReject {
    /// The task fails at the first rejection.
    fn default() -> Self {
        Self::Retry(0)
    }
}

pub(crate) type VerifyFuture = Pin<Box<dyn Future<Output = Result<Verdict, TaskError>> + Send>>;

/// How long a verifier may take unless it says otherwise.
pub(crate) const VERIFY_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Clone)]
pub(crate) struct Verifier {
    pub name: String,
    pub timeout: Duration,
    pub check: Arc<dyn Fn(VerifyCtx) -> VerifyFuture + Send + Sync>,
}

/// One verdict as the store keeps it.
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct VerdictEntry {
    pub seq: i64,
    pub task: String,
    pub attempt: u32,
    pub verifier: String,
    pub passed: bool,
    pub feedback: Option<String>,
    pub took_ms: i64,
    /// Unix ms.
    pub at: i64,
}

/// A verdict about to be stored.
pub(crate) struct NewVerdict {
    pub verifier: String,
    pub verdict: Verdict,
    pub took_ms: i64,
}

#[cfg(feature = "schema")]
impl crate::Task {
    /// A verifier named `schema` that checks each output against a JSON
    /// Schema, such as one written with `json!` or made by `schemars`. Its
    /// feedback lists every mismatch, one per line, so [`OnReject::Repair`]
    /// can send them back. It is also what the task [returns](Self::returns).
    /// Fails when the schema itself is not valid.
    pub fn schema(self, schema: &Value) -> Result<Self, crate::Error> {
        let validator = jsonschema::validator_for(schema).map_err(|err| {
            crate::Error::InvalidFlow(format!("task `{}`: invalid schema: {err}", self.name))
        })?;
        let validator = Arc::new(validator);
        Ok(self.returns(schema.clone()).verify("schema", move |check| {
            let validator = Arc::clone(&validator);
            async move {
                let mismatches: Vec<String> = validator
                    .iter_errors(&check.output)
                    .map(|err| match err.instance_path().to_string() {
                        path if path.is_empty() => err.to_string(),
                        path => format!("at {path}: {err}"),
                    })
                    .collect();
                Ok(if mismatches.is_empty() {
                    Verdict::Pass
                } else {
                    Verdict::Reject(mismatches.join("\n"))
                })
            }
        }))
    }
}
