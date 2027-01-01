//! The calls to the outside world that a task and its verifiers make with
//! [`TaskCtx::step`] and [`VerifyCtx::step`](crate::VerifyCtx::step).
//! The engine stores each answer before the task sees it, so a later attempt
//! that makes the same call gets the stored answer instead of calling again.
//!
//! The same call means the same step name and request. A task that makes it
//! several times gets the answers in the order it asked, so each one is kept
//! with its position among them.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot;

use crate::budget::Accounts;
use crate::preview::Gate;
use crate::replay::Replaying;
use crate::secret::{redact_text, redact_value};
use crate::store::{MAX_NESTING, millis, now_ms, too_deep};
use crate::verify::Meter;
use crate::{Secret, TaskCtx, TaskError, Usage};

/// Which call of a task a stored answer belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) struct Call {
    pub step: String,
    /// The request as JSON text, `null` when the step has none.
    pub request: String,
    /// 1 for the first time the task makes this call, 2 for the second.
    pub nth: u32,
}

/// A finished call, on its way to the store.
#[derive(Serialize, Deserialize)]
pub(crate) struct NewStep {
    pub attempt: u32,
    pub call: Call,
    /// The answer, or why the call failed.
    pub result: Result<Value, String>,
    pub usage: Option<Usage>,
    /// Unix ms.
    pub started_at: i64,
    pub took_ms: i64,
}

/// Asks the engine to store a step of the task at `node`.
pub(crate) struct SaveStep {
    pub node: usize,
    /// Whether a verifier made the call, and not the body.
    pub by_verifier: bool,
    pub step: NewStep,
    /// Answered once it is stored, and dropped when it will not be.
    pub stored: oneshot::Sender<()>,
}

/// One step as the store keeps it.
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct StepEntry {
    pub seq: i64,
    pub attempt: u32,
    pub step: String,
    /// `None` when the step was given none, or without the run's key.
    pub request: Option<Value>,
    /// `None` when the call failed, or without the run's key.
    pub answer: Option<Value>,
    /// Whether the call failed. A failed call is never answered from here.
    pub failed: bool,
    pub error: Option<String>,
    /// Unix ms.
    pub started_at: i64,
    pub took_ms: i64,
    /// What the call used, if the step recorded it.
    pub usage: Option<Usage>,
}

/// The steps of one attempt. [`TaskCtx::step`] is the usual way to use it,
/// and this is for code that cannot pass its call as a future.
#[derive(Clone)]
pub struct Journal {
    pub(crate) sender: UnboundedSender<SaveStep>,
    pub(crate) node: usize,
    pub(crate) attempt: u32,
    /// The verifier that makes the calls, `None` for the body.
    pub(crate) verifier: Option<Arc<str>>,
    pub(crate) secrets: Vec<Arc<Secret>>,
    /// The answers that earlier attempts left, or the run being replayed. A
    /// call that only failed there has its error.
    pub(crate) recorded: Arc<HashMap<Call, Result<Value, String>>>,
    /// Set in a replay that makes no calls.
    pub(crate) replay: Option<Arc<Replaying>>,
    /// Set in a preview, which makes no call that was not shown before.
    pub(crate) gate: Option<Arc<Gate>>,
    /// How many times this attempt has made each call, by step and request.
    pub(crate) made: Arc<Mutex<HashMap<(String, String), u32>>>,
    pub(crate) accounts: Accounts,
    /// Whether the body asks from time to time, so that a stored answer would be the
    /// same each time.
    pub(crate) asks: bool,
}

/// What [`Journal::begin`] finds.
pub enum Step {
    /// An earlier attempt made this call, and this was the answer.
    Recorded(Value),
    /// The call has to be made.
    New(OpenStep),
}

impl Journal {
    /// Starts the step `name`, whose call sends `request`, `()` for none. The
    /// request is stored with the task's secrets replaced. Fails with
    /// [`TaskError::is_over_budget`] when a budget leaves no room for the call.
    /// Limit: names are metadata, readable without the master key, so a name
    /// must not hold private data.
    pub fn begin(&self, name: &str, request: impl Serialize) -> Result<Step, TaskError> {
        self.begin_typed(name, request, None)
    }

    /// Like [`Journal::begin`] for a call whose answer has to be a `returns`, the name
    /// of a type that a preview shows.
    pub fn begin_typed(
        &self,
        name: &str,
        request: impl Serialize,
        returns: Option<&str>,
    ) -> Result<Step, TaskError> {
        if name.is_empty() {
            return Err(TaskError::fatal("a step needs a name"));
        }
        if self.asks && self.verifier.is_none() {
            return Err(TaskError::fatal(format!(
                "a task that waits until something is ready cannot make the step `{name}`, whose answer would be the same each time"
            )));
        }
        let name = &match &self.verifier {
            Some(verifier) => format!("{verifier}/{name}"),
            None => name.to_owned(),
        };
        let request = serde_json::to_value(request)?;
        if too_deep(&request) {
            return Err(TaskError::fatal(format!(
                "the request of step `{name}` nests JSON deeper than {MAX_NESTING} levels"
            )));
        }
        let request = redact_value(request, &self.secrets()).to_string();
        let nth = {
            let mut made = self.made.lock().unwrap_or_else(PoisonError::into_inner);
            let count = made.entry((name.to_owned(), request.clone())).or_default();
            *count += 1;
            *count
        };
        let call = Call {
            step: name.to_owned(),
            request,
            nth,
        };
        match self.recorded.get(&call) {
            Some(Ok(answer)) => return Ok(Step::Recorded(answer.clone())),
            Some(Err(error)) => return Err(TaskError::msg(error)),
            None => {}
        }
        if let Some(replay) = &self.replay {
            let message = replay.diverge(self.node, &call, &self.recorded);
            return Err(TaskError::fatal(message));
        }
        if let Some(gate) = &self.gate {
            gate.pass(&call, returns)?;
        }
        self.accounts.take_step()?;
        if let Some(gate) = &self.gate {
            gate.call_starts();
        }
        Ok(Step::New(OpenStep {
            journal: self.clone(),
            call,
            usage: Meter::new(self.accounts.clone()),
            started_at: now_ms(),
            started: Instant::now(),
        }))
    }

    /// What `step` of a task and of a verifier do.
    pub(crate) async fn step<T, R, F, Fut>(
        &self,
        name: &str,
        request: R,
        call: F,
    ) -> Result<T, TaskError>
    where
        T: Serialize + DeserializeOwned,
        R: Serialize,
        F: FnOnce(R, StepCtx) -> Fut,
        Fut: Future<Output = Result<T, TaskError>>,
    {
        let begun = self.begin_typed(name, &request, Some(std::any::type_name::<T>()));
        if begun.is_err() {
            self.let_calls_end().await;
        }
        let step = match begun? {
            Step::Recorded(answer) => {
                return T::deserialize(answer).map_err(|err| {
                    TaskError::fatal(format!(
                        "the recorded answer of step `{name}` is of another type: {err}"
                    ))
                });
            }
            Step::New(step) => step,
        };
        match call(request, step.ctx()).await {
            Ok(answer) => {
                let answer = step.succeed(serde_json::to_value(answer)?).await?;
                Ok(T::deserialize(answer)?)
            }
            Err(err) => {
                step.fail(&err.to_string()).await?;
                Err(err)
            }
        }
    }

    /// To wait for after [`Journal::begin`] fails and before the body ends, when the body
    /// makes several calls at once. Only a preview has any to wait for.
    pub async fn let_calls_end(&self) {
        if let Some(gate) = &self.gate {
            gate.let_calls_end().await;
        }
    }

    fn secrets(&self) -> Vec<&Secret> {
        self.secrets.iter().map(Arc::as_ref).collect()
    }
}

/// A step whose call is being made.
pub struct OpenStep {
    journal: Journal,
    call: Call,
    usage: Meter,
    started_at: i64,
    started: Instant,
}

impl Drop for OpenStep {
    fn drop(&mut self) {
        if let Some(gate) = &self.journal.gate {
            gate.call_ends();
        }
    }
}

impl OpenStep {
    #[cfg(feature = "wasm")]
    pub(crate) fn name(&self) -> &str {
        &self.call.step
    }

    /// What the call can tell about itself while it runs.
    pub fn ctx(&self) -> StepCtx {
        StepCtx {
            usage: self.usage.clone(),
        }
    }

    /// Stores the answer and returns it as later attempts will get it, with
    /// the task's secrets replaced.
    pub async fn succeed(self, answer: Value) -> Result<Value, TaskError> {
        if too_deep(&answer) {
            return Err(TaskError::fatal(format!(
                "the answer of step `{}` nests JSON deeper than {MAX_NESTING} levels",
                self.call.step
            )));
        }
        let answer = redact_value(answer, &self.journal.secrets());
        self.store(Ok(answer.clone())).await?;
        Ok(answer)
    }

    /// Stores that the call failed. A later attempt makes it again.
    pub async fn fail(self, error: &str) -> Result<(), TaskError> {
        let error = redact_text(error, &self.journal.secrets());
        self.store(Err(error)).await
    }

    async fn store(self, result: Result<Value, String>) -> Result<(), TaskError> {
        let name = self.call.step.clone();
        let (stored, done) = oneshot::channel();
        let save = SaveStep {
            node: self.journal.node,
            by_verifier: self.journal.verifier.is_some(),
            step: NewStep {
                attempt: self.journal.attempt,
                call: self.call.clone(),
                result,
                usage: self.usage.total(),
                started_at: self.started_at,
                took_ms: millis(self.started.elapsed()),
            },
            stored,
        };
        let over = || {
            TaskError::fatal(format!(
                "the attempt is over, so step `{name}` was not stored"
            ))
        };
        self.journal.sender.send(save).map_err(|_| over())?;
        done.await.map_err(|_| over())
    }
}

/// What the call of a step receives.
#[derive(Clone, Default)]
pub struct StepCtx {
    usage: Meter,
}

impl StepCtx {
    /// Adds what a call to a model provider used, which is stored with the
    /// step even when it fails.
    pub fn record_usage(&self, usage: Usage) {
        self.usage.add(usage);
    }

    /// What was recorded so far.
    pub(crate) fn usage(&self) -> Option<Usage> {
        self.usage.total()
    }
}

impl TaskCtx {
    /// Makes a call to the outside world once. The answer is stored before
    /// this returns, and a later attempt that reaches the same step with the
    /// same `request` gets it without running `call`, which receives the
    /// request, so what is stored is what was sent. Use `()` for a call without
    /// one. After a verifier or a person rejects the output, the next attempt
    /// makes every call again.
    ///
    /// ```no_run
    /// # use vetflow_core::{Task, TaskError};
    /// # async fn ask(prompt: &str) -> Result<String, TaskError> { Ok(prompt.into()) }
    /// let plan = Task::new("plan", |ctx| async move {
    ///     let prompt = "Plan the trip";
    ///     let answer = ctx.step("ask", prompt, |prompt, _| ask(prompt)).await?;
    ///     Ok(answer.into())
    /// });
    /// ```
    ///
    /// Limit: a crash after the call and before its answer is stored makes the
    /// call again, so it can happen twice.
    pub async fn step<T, R, F, Fut>(&self, name: &str, request: R, call: F) -> Result<T, TaskError>
    where
        T: Serialize + DeserializeOwned,
        R: Serialize,
        F: FnOnce(R, StepCtx) -> Fut,
        Fut: Future<Output = Result<T, TaskError>>,
    {
        self.journal.step(name, request, call).await
    }

    /// A copy of the journal, for code that runs apart from the body.
    pub fn journal(&self) -> Journal {
        self.journal.clone()
    }
}
