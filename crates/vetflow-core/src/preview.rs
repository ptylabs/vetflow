//! Running a flow up to its calls to the outside world and stopping before them,
//! to see what each one would send. A preview is an ordinary run that stays
//! `paused`, so no daemon goes on with it. Going on makes the calls that were
//! shown, whose answers are stored as always, and stops before the next ones.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde::Serialize;
use serde_json::Value;
use tokio::sync::watch;

use crate::journal::Call;
use crate::{BudgetEntry, RunReport, TaskError, Usage};

/// How far a preview got, from [`Engine::preview`](crate::Engine::preview).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Preview {
    /// The run, which is `paused` while something is left to do.
    pub report: RunReport,
    /// The calls it stopped before, which nobody has made.
    pub calls: Vec<PreviewedCall>,
    /// The calls that were made since the last stop, with what came back.
    pub made: Vec<MadeCall>,
}

/// A call that a task, or one of its verifiers, was about to make.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct PreviewedCall {
    pub task: String,
    /// The name of the step, after the one of the verifier if it makes the call.
    pub step: String,
    /// What the call would send, with the secrets of the task replaced.
    pub request: Value,
    /// The type that the answer has to be of, if the code says it.
    pub returns: Option<String>,
    /// The budgets that the call counts for, with what is used of each.
    pub budgets: Vec<BudgetEntry>,
    /// Which one it is among the equal calls of the task, from 1.
    #[serde(skip)]
    pub(crate) nth: u32,
}

/// A call that was made when a preview went on.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct MadeCall {
    pub task: String,
    pub step: String,
    /// The answer, or why the call failed.
    pub answer: Result<Value, String>,
    /// What the call used, if the step recorded it.
    pub usage: Option<Usage>,
    pub took_ms: i64,
}

/// A call that was stopped, and the type its answer has to be of.
pub(crate) type Stopped = (Call, Option<String>);

/// The preview that an execution carries out.
pub(crate) struct Previewing {
    /// The calls that may be made, each of them once, by task.
    allowed: Mutex<HashSet<(String, Call)>>,
    /// The calls that were stopped, by the node that wanted to make them.
    stopped: Mutex<Vec<(usize, Stopped)>>,
    /// What the person gets to see.
    shown: Mutex<(Vec<PreviewedCall>, Vec<MadeCall>)>,
}

impl Previewing {
    pub fn new(allowed: &[PreviewedCall]) -> Self {
        let allowed = allowed.iter().map(|shown| {
            let call = Call {
                step: shown.step.clone(),
                request: shown.request.to_string(),
                nth: shown.nth,
            };
            (shown.task.clone(), call)
        });
        Self {
            allowed: Mutex::new(allowed.collect()),
            stopped: Mutex::default(),
            shown: Mutex::default(),
        }
    }

    pub fn show(&self, call: PreviewedCall) {
        self.shown().0.push(call);
    }

    pub fn show_made(&self, call: MadeCall) {
        self.shown().1.push(call);
    }

    pub fn take_shown(&self) -> (Vec<PreviewedCall>, Vec<MadeCall>) {
        std::mem::take(&mut *self.shown())
    }

    fn allowed(&self) -> MutexGuard<'_, HashSet<(String, Call)>> {
        self.allowed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stopped(&self) -> MutexGuard<'_, Vec<(usize, Stopped)>> {
        self.stopped.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn shown(&self) -> MutexGuard<'_, (Vec<PreviewedCall>, Vec<MadeCall>)> {
        self.shown.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The calls that the task at `node` was stopped before since the last time.
    pub fn take_stopped(&self, node: usize) -> Vec<Stopped> {
        let mut stopped = self.stopped();
        let of_node = stopped.extract_if(.., |(other, _)| *other == node);
        of_node.map(|(_, call)| call).collect()
    }
}

/// What lets the calls of one attempt through, or stops them.
pub(crate) struct Gate {
    node: usize,
    task: String,
    previewing: Arc<Previewing>,
    /// How many calls of the attempt are being made.
    open: watch::Sender<usize>,
}

impl Gate {
    pub fn new(node: usize, task: String, previewing: Arc<Previewing>) -> Self {
        Self {
            node,
            task,
            previewing,
            open: watch::Sender::new(0),
        }
    }

    pub fn call_starts(&self) {
        self.open.send_modify(|open| *open += 1);
    }

    pub fn call_ends(&self) {
        self.open.send_modify(|open| *open -= 1);
    }

    /// Waits for the calls that the attempt makes at the same time as one that was
    /// stopped. The body usually ends with the error of that one, and the answers that
    /// came later would be lost after paying for them.
    pub async fn let_calls_end(&self) {
        // Those that start together with it get to do so.
        tokio::task::yield_now().await;
        // Cannot fail while `self` has the sender.
        let _ = self.open.subscribe().wait_for(|open| *open == 0).await;
    }

    /// Fails unless the person who looks at the preview has seen `call`.
    pub fn pass(&self, call: &Call, returns: Option<&str>) -> Result<(), TaskError> {
        let seen = (self.task.clone(), call.clone());
        if self.previewing.allowed().remove(&seen) {
            return Ok(());
        }
        let stopped = (call.clone(), returns.map(Into::into));
        self.previewing.stopped().push((self.node, stopped));
        Err(TaskError::fatal(format!(
            "the preview stops before step `{}`",
            call.step
        )))
    }
}
