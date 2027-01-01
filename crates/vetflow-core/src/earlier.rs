//! What a task and its verifiers read of other runs.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use crate::{Error, Store, TaskError};

/// Reads the outputs of other runs for one task, for code that runs apart from
/// its body.
#[derive(Clone)]
pub struct EarlierRuns {
    /// `None` for a store in memory, which has no other way in.
    pub(crate) store: Option<PathBuf>,
    /// The labels that the task declares, or that what it reads already has.
    pub(crate) labels: Arc<Vec<String>>,
}

impl EarlierRuns {
    /// What `task` returned in the run `run_id`. It blocks while it reads.
    pub fn output_of(&self, run_id: &str, task: &str) -> Result<Value, TaskError> {
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| TaskError::fatal("there is no store here with other runs"))?;
        let store = Store::open(store)?;
        self.may_read(&store, run_id, task)?;
        // Tells a run that does not exist from a task that did not succeed.
        store.run_info(run_id)?;
        store
            .output(run_id, task)
            .map_err(|err: Error| TaskError::msg(err.to_string()))?
            .ok_or_else(|| TaskError::fatal(format!("`{task}` of run {run_id} has no output")))
    }

    /// What `VerifyCtx::earlier` gives. It blocks while it reads.
    pub fn accepted_before(
        &self,
        run_id: &str,
        task: &str,
        last: usize,
        across: &[String],
    ) -> Result<Vec<Value>, TaskError> {
        // A store in memory has a single run.
        let Some(store) = &self.store else {
            return Ok(Vec::new());
        };
        let store = Store::open(store)?;
        let params = store.params(run_id)?;
        if let Some(name) = across.iter().find(|name| params.get(name).is_none()) {
            return Err(TaskError::fatal(format!(
                "earlier runs are compared across `{name}`, which is not a parameter of this run"
            )));
        }
        let mut outputs = Vec::new();
        for run in store.accepted_before(run_id, task, last, across)? {
            self.may_read(&store, &run, task)?;
            outputs.extend(store.output(&run, task)?);
        }
        Ok(outputs)
    }

    /// Fails when the output of `task` in `run_id` has a label that this task does
    /// not have.
    fn may_read(&self, store: &Store, run_id: &str, task: &str) -> Result<(), TaskError> {
        let labels = store.last_labels(run_id, task)?;
        match labels.iter().find(|label| !self.labels.contains(label)) {
            None => Ok(()),
            Some(label) => Err(TaskError::fatal(format!(
                "`{task}` of run {run_id} has data with the label `{label}`, which this task has to declare to read it"
            ))),
        }
    }
}
