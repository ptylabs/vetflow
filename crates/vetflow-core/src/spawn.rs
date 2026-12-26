//! What a running task asks of the engine, tasks to add to its run with `ctx.spawn`
//! and the end of its schedule.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde::Serialize;
use serde_json::Value;

use crate::TaskError;
use crate::store::{MAX_NESTING, too_deep};

/// A task to spawn and the input for it.
pub(crate) type Request = (String, Value);

/// Collects what one attempt spawns, and whether it ends its schedule. The engine
/// takes it when the attempt succeeds and forgets it otherwise.
#[derive(Clone)]
pub struct Spawner {
    /// The name of the task that spawns.
    pub(crate) task: String,
    /// The tasks it may spawn.
    pub(crate) allowed: Arc<Vec<String>>,
    /// How many instances the run had room for when the attempt started, and
    /// the limit of the flow.
    pub(crate) room: usize,
    pub(crate) limit: usize,
    /// What each call asked for, `None` once the attempt is over.
    pub(crate) asked: Arc<Mutex<Option<Vec<Request>>>>,
    pub(crate) ends_schedule: Arc<AtomicBool>,
}

impl Spawner {
    pub fn spawn(&self, task: &str, input: impl Serialize) -> Result<(), TaskError> {
        if !self.allowed.iter().any(|allowed| allowed == task) {
            return Err(TaskError::fatal(format!(
                "`{}` cannot spawn `{task}`, which does not say it is spawned by it",
                self.task
            )));
        }
        let input = serde_json::to_value(input)?;
        if too_deep(&input) {
            return Err(TaskError::fatal(format!(
                "the input for `{task}` nests JSON deeper than {MAX_NESTING} levels"
            )));
        }
        let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(asked) = asked.as_mut() else {
            return Err(TaskError::fatal(format!(
                "the attempt of `{}` is over, so it cannot spawn `{task}`",
                self.task
            )));
        };
        if asked.len() >= self.room {
            return Err(too_many(self.limit));
        }
        asked.push((task.to_owned(), input));
        Ok(())
    }

    /// See [`TaskCtx::end_schedule`](crate::TaskCtx::end_schedule).
    pub fn end_schedule(&self) {
        self.ends_schedule.store(true, Ordering::Relaxed);
    }

    pub(crate) fn ends_schedule(&self) -> bool {
        self.ends_schedule.load(Ordering::Relaxed)
    }

    /// What the attempt spawned, in order. Nothing can be added after this.
    pub(crate) fn take(&self) -> Vec<Request> {
        self.asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .unwrap_or_default()
    }
}

pub(crate) fn too_many(limit: usize) -> TaskError {
    TaskError::fatal(format!(
        "the run would have more than {limit} instances, the limit of the flow"
    ))
}
