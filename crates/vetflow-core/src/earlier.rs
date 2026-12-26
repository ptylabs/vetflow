//! What a task reads of other runs with `ctx.output_of`.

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
        let labels = store.last_labels(run_id, task)?;
        if let Some(label) = labels.iter().find(|label| !self.labels.contains(label)) {
            return Err(TaskError::fatal(format!(
                "`{task}` of run {run_id} has data with the label `{label}`, which this task has to declare to read it"
            )));
        }
        // Tells a run that does not exist from a task that did not succeed.
        store.run_info(run_id)?;
        store
            .output(run_id, task)
            .map_err(|err: Error| TaskError::msg(err.to_string()))?
            .ok_or_else(|| TaskError::fatal(format!("`{task}` of run {run_id} has no output")))
    }
}
