//! The hash chain over each run's history, which makes later edits to it
//! detectable.
//!
//! A run starts its chain with the hash of its own record. Every transition
//! then stores the BLAKE3 hash of the hash before it, its own columns, the
//! verdicts written with it and the steps stored since the transition before
//! it, and the run keeps the newest hash as its head.
//! Changing, removing or reordering a row breaks the chain at that row, unless
//! whoever changed it also recomputed every later hash and the head.
//! [`crate::Store::verify`] walks the chain again.
//!
//! Each hash covers a JSON array of the values, so both the writer and the
//! checker build that array here and nothing else decides its shape.

use std::fmt;

use serde_json::{Value, json};

use crate::ReplayInfo;

/// Where the recorded history of a run stops matching its chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "at", content = "seq", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Break {
    /// The first transition whose hash does not match. It was changed, or
    /// one before it, or the run's own record when it is the first one.
    Transition(i64),
    /// The output this transition names is missing or no longer matches
    /// its hash.
    Output(i64),
    /// A verdict that belongs to no transition of the run.
    Verdict(i64),
    /// A step that belongs to no transition of the run, or that a finished
    /// run never covered.
    Step(i64),
    /// Every transition matches, but the run's head names another one, so
    /// the newest transitions are missing.
    Head,
}

impl fmt::Display for Break {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transition(seq) => {
                write!(f, "transition {seq} does not match the history before it")
            }
            Self::Output(seq) => write!(
                f,
                "the output of transition {seq} is missing or does not match its hash"
            ),
            Self::Verdict(seq) => write!(f, "verdict {seq} belongs to no transition of the run"),
            Self::Step(seq) => write!(f, "step {seq} belongs to no transition of the run"),
            Self::Head => write!(f, "the newest transitions of the run are missing"),
        }
    }
}

/// The columns of a run record that start its chain.
pub(crate) struct RunRecord<'a> {
    pub id: &'a str,
    pub project: &'a str,
    pub flow: &'a str,
    /// The params as stored, sealed.
    pub params: &'a [u8],
    pub created_at: i64,
    pub replay: Option<&'a ReplayInfo>,
}

/// The columns of a transition that its hash covers.
pub(crate) struct Link<'a> {
    pub run_id: &'a str,
    pub task: Option<&'a str>,
    pub attempt: u32,
    pub state: &'a str,
    /// The reason as stored, sealed.
    pub reason: Option<&'a [u8]>,
    pub actor: &'a str,
    /// The content of the request it comes from.
    pub request: Option<&'a Value>,
    pub output: Option<&'a str>,
    /// The labels as stored, a JSON array.
    pub labels: Option<&'a str>,
    pub at: i64,
}

/// The columns of a verdict that the hash of its transition covers.
pub(crate) struct VerdictRecord<'a> {
    pub task: &'a str,
    pub attempt: u32,
    pub verifier: &'a str,
    pub passed: bool,
    /// The feedback as stored, sealed.
    pub feedback: Option<&'a [u8]>,
    pub took_ms: i64,
    pub at: i64,
}

impl VerdictRecord<'_> {
    pub(crate) fn content(&self) -> Value {
        json!([
            self.task,
            self.attempt,
            self.verifier,
            self.passed,
            self.feedback.map(digest),
            self.took_ms,
            self.at,
        ])
    }
}

/// The columns of a request that the hashes of the transitions it leads to cover.
pub(crate) struct RequestRecord<'a> {
    pub action: &'a str,
    pub task: Option<&'a str>,
    pub output: Option<&'a str>,
    pub actor: &'a str,
    /// The reason as stored, sealed.
    pub reason: Option<&'a [u8]>,
    pub reason_id: Option<&'a str>,
    pub requested_at: i64,
    pub signer: &'a str,
    pub signature: &'a str,
}

impl RequestRecord<'_> {
    pub(crate) fn content(&self) -> Value {
        json!([
            self.action,
            self.task,
            self.output,
            self.actor,
            self.reason.map(digest),
            self.reason_id,
            self.requested_at,
            self.signer,
            self.signature,
        ])
    }
}

/// The columns of a step that the hash of the next transition covers.
pub(crate) struct StepRecord<'a> {
    pub task: &'a str,
    pub attempt: u32,
    pub name: &'a str,
    pub nth: u32,
    /// The request, the answer and the error as stored, sealed.
    pub request: &'a [u8],
    pub answer: Option<&'a [u8]>,
    pub error: Option<&'a [u8]>,
    pub started_at: i64,
    pub took_ms: i64,
    pub input_tokens: Option<u32>,
    pub output_tokens: Option<u32>,
    pub cost: Option<f64>,
}

impl StepRecord<'_> {
    pub(crate) fn content(&self) -> Value {
        json!([
            self.task,
            self.attempt,
            self.name,
            self.nth,
            digest(self.request),
            self.answer.map(digest),
            self.error.map(digest),
            self.started_at,
            self.took_ms,
            self.input_tokens,
            self.output_tokens,
            self.cost,
        ])
    }
}

/// The hash a run's chain starts from.
pub(crate) fn start(run: &RunRecord<'_>) -> String {
    hash(&json!([
        "run",
        run.id,
        run.project,
        run.flow,
        digest(run.params),
        run.created_at,
        run.replay
    ]))
}

/// The hash of a transition that follows `prev`, with the content of its
/// verdicts and of the steps it covers, each in the order they were written.
pub(crate) fn link(prev: &str, t: &Link<'_>, verdicts: &[Value], steps: &[Value]) -> String {
    hash(&json!([
        prev,
        t.run_id,
        t.task,
        t.attempt,
        t.state,
        t.reason.map(digest),
        t.actor,
        t.request,
        t.output,
        t.labels,
        t.at,
        verdicts,
        steps
    ]))
}

/// Sealed bytes go into a hash by their own hash, so the chain covers exactly
/// what is stored and can be checked without the key.
fn digest(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

fn hash(value: &Value) -> String {
    blake3::hash(value.to_string().as_bytes())
        .to_hex()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn transition(state: &str) -> Link<'_> {
        Link {
            run_id: "r",
            task: Some("t"),
            attempt: 1,
            state,
            reason: None,
            actor: "scheduler",
            request: None,
            output: None,
            labels: None,
            at: 5,
        }
    }

    #[test]
    fn a_hash_depends_on_the_one_before_it_and_on_every_value() {
        let done = link("a", &transition("done"), &[], &[]);
        assert_eq!(done, link("a", &transition("done"), &[], &[]));
        assert_ne!(done, link("b", &transition("done"), &[], &[]));
        assert_ne!(done, link("a", &transition("failed"), &[], &[]));
        assert_ne!(done, link("a", &transition("done"), &[json!(["v"])], &[]));
        assert_ne!(
            link("a", &transition("done"), &[json!(["v"])], &[]),
            link("a", &transition("done"), &[], &[json!(["v"])])
        );
    }

    #[test]
    fn a_missing_value_is_not_an_empty_one() {
        let mut empty = transition("done");
        empty.reason = Some(b"");
        assert_ne!(
            link("a", &transition("done"), &[], &[]),
            link("a", &empty, &[], &[])
        );
    }
}
