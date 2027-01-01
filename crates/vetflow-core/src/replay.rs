//! Running a finished run again with the answers it recorded, so that its code
//! can be debugged or changed without calling anyone. A replay is a new run
//! with the same params. Its steps are answered from the journal of the old
//! one, and a call that is not there stops it unless live calls are allowed.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use serde_json::Value;

use crate::journal::Call;
use crate::{Error, Store, Task};

/// The reason of a task whose output came from the cache.
pub(crate) const CACHE_HIT: &str = "cache hit";

/// How to replay a run, for [`Engine::replay`](crate::Engine::replay) and
/// [`Store::replay`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Replay {
    pub(crate) from: Option<String>,
    pub(crate) live: bool,
}

impl Replay {
    /// Replays every task and makes no call.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs only `task`, which is one of the flow itself, and those that
    /// depend on it. The others keep how they ended in the old run.
    pub fn from(mut self, task: impl Into<String>) -> Self {
        self.from = Some(task.into());
        self
    }

    /// Makes the calls that have no recorded answer, instead of stopping.
    pub fn live(mut self) -> Self {
        self.live = true;
        self
    }
}

/// What a run says about the one it replays.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct ReplayInfo {
    /// The id of the run whose answers it takes.
    pub run: String,
    /// The task it starts from, `None` when it runs them all.
    pub from: Option<String>,
    /// Whether it makes the calls that have no recorded answer.
    pub live: bool,
}

/// The replay that an execution carries out.
pub(crate) struct Replaying {
    pub info: ReplayInfo,
    /// The tasks whose output came from the cache in the old run, which left
    /// no answers there and take it from the cache again.
    cached: HashSet<String>,
    /// The first call without a recorded answer, by the node that made it.
    diverged: Mutex<Option<(usize, String)>>,
}

impl Replaying {
    pub fn open(store: &Store, info: ReplayInfo) -> Result<Self, Error> {
        let history = store.history(&info.run)?;
        let hits = history
            .into_iter()
            .filter(|entry| entry.reason.as_deref() == Some(CACHE_HIT));
        Ok(Self {
            cached: hits.filter_map(|entry| entry.task).collect(),
            info,
            diverged: Mutex::default(),
        })
    }

    pub fn was_cached(&self, task: &str) -> bool {
        self.cached.contains(task)
    }

    /// Says that the task at `node` made a call the old run has no answer for,
    /// and why, given the answers it has for that task.
    pub fn diverge(
        &self,
        node: usize,
        call: &Call,
        recorded: &HashMap<Call, Result<Value, String>>,
    ) -> String {
        let (step, run) = (&call.step, &self.info.run);
        let known = recorded.keys().any(|other| other.step == *step);
        let message = if known {
            format!("step `{step}` made a call that run {run} did not make, with another request")
        } else {
            format!("step `{step}` has no answer in run {run}")
        };
        let mut diverged = self.diverged.lock().unwrap_or_else(PoisonError::into_inner);
        diverged.get_or_insert((node, message.clone()));
        message
    }

    /// Why the task at `node` stops the replay, if it does. Told once.
    pub fn take_divergence(&self, node: usize) -> Option<String> {
        let mut diverged = self.diverged.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *diverged {
            Some((first, message)) if *first == node && !message.is_empty() => {
                Some(std::mem::take(message))
            }
            _ => None,
        }
    }
}

/// The position among `tasks`, those a flow declares, of the one that `name`
/// belongs to in a run, `report` for `report/fetch[3]`.
pub(crate) fn declared(tasks: &[Task], name: &str) -> Option<usize> {
    tasks
        .iter()
        .position(|task| belongs_to_task(name, &task.name))
}

/// Whether `name` is `task`, an instance of it or a task of the flow it stands for.
pub(crate) fn belongs_to_task(name: &str, task: &str) -> bool {
    name.strip_prefix(task)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(['/', '[']))
}
