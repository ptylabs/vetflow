//! Verifiers look at a task's output before it counts, and a policy decides
//! what a rejection does.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value;

use crate::TaskError;

/// What a verifier says about an output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    /// Rejected, with feedback that says what is wrong.
    Reject(String),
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
}

/// What happens when a verifier rejects an output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnReject {
    /// Run the task again unchanged, up to this many more times.
    Retry(u32),
    /// Run it again with the feedback of every earlier rejection in
    /// `ctx.feedback`, up to this many more times.
    Repair(u32),
    /// Fail the whole run at once.
    Abort,
}

impl Default for OnReject {
    /// The task fails at the first rejection.
    fn default() -> Self {
        Self::Retry(0)
    }
}

pub(crate) type VerifyFuture = Pin<Box<dyn Future<Output = Result<Verdict, TaskError>> + Send>>;

#[derive(Clone)]
pub(crate) struct Verifier {
    pub name: String,
    pub check: Arc<dyn Fn(VerifyCtx) -> VerifyFuture + Send + Sync>,
}

/// One verdict as the store keeps it.
#[derive(Debug, Clone)]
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
    /// can send them back. Fails when the schema itself is not valid.
    pub fn schema(self, schema: &Value) -> Result<Self, crate::Error> {
        let validator = jsonschema::validator_for(schema).map_err(|err| {
            crate::Error::InvalidFlow(format!("task `{}`: invalid schema: {err}", self.name))
        })?;
        let validator = Arc::new(validator);
        Ok(self.verify("schema", move |check| {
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
