//! The engine behind the `vetflow` crate, which re-exports all of it.

mod alive;
mod asks;
mod backfill;
mod budget;
mod chain;
pub mod channel;
#[cfg(feature = "wasm")]
mod component_steps;
mod daemon;
#[cfg(target_os = "linux")]
mod divert;
mod earlier;
mod engine;
mod events;
mod files;
mod flow;
mod hooks;
mod journal;
mod keys;
mod labels;
mod late;
mod location;
mod logs;
mod metrics;
mod pack;
mod pool;
#[cfg(feature = "postgres")]
mod postgres;
mod preview;
mod process;
#[cfg(target_os = "linux")]
mod proxy;
pub mod remote;
mod replay;
#[cfg(feature = "wasm")]
mod requests;
#[cfg(target_os = "linux")]
mod sandbox;
mod schedule;
mod schema;
mod secret;
mod shape;
mod shell;
mod sign;
mod spawn;
mod sql;
mod state;
mod stats;
mod status;
mod store;
#[cfg(feature = "telemetry")]
mod telemetry;
#[cfg(any(feature = "postgres", feature = "wasm"))]
mod tls;
mod trial;
mod usual;
mod verify;
mod wake;
#[cfg(feature = "wasm")]
mod wasm;
mod workers;

pub use asks::{Asks, WaitUntil};
pub use backfill::{Backfill, Covered, Interval};
pub use budget::{Budget, BudgetEntry, Spent};
pub use chain::Break;
pub use daemon::Daemon;
pub use engine::{Engine, RunReport};
pub use events::{Event, WaitFor};
pub use flow::{Flow, Map, RunIf, Spawned, Task, TaskCtx, TaskError};
pub use journal::{StepCtx, StepEntry};
pub use keys::KeyLocation;
pub use labels::Policy;
pub use late::Late;
pub use location::{default_store, older_default_stores, user_folder};
pub use logs::LogEntry;
pub use pack::{Pulled, RunCopy};
pub use pool::{Pool, PoolWait, Turn};
pub use preview::{MadeCall, Preview, PreviewedCall};
pub use process::{Allow, Process};
pub use replay::{Replay, ReplayInfo};
pub use schedule::{After, Outcome, Overlap, Schedule};
pub use schema::STORE_FORMAT;
pub use secret::{Secret, SecretRef};
pub use shell::Shell;
pub use sign::{Doubt, ReasonKey, Request, SignedRequest, Signers, Unproven};
pub use sql::StoreError;
pub use state::{RunState, TaskState};
pub use stats::{FlowStats, Percentiles, TaskStats, UsageStats};
pub use status::{Attention, FlowStatus, LastRun, Status, Trouble};
pub use store::{
    Content, Control, HistoryEntry, ProjectProcess, Pruned, RegisteredProject, RunFilter, RunInfo,
    RunSummary, ScheduleEntry, ServedFlow, Store, TaskSnapshot, WorkerEntry, WorkerWait,
};
#[cfg(feature = "telemetry")]
pub use telemetry::Collector;
pub use tokio_util::sync::CancellationToken;
pub use trial::{Side, Trial, TrialReport, Tried};
pub use usual::Usual;
pub use verify::{OnReject, Usage, Verdict, VerdictEntry, VerifyCtx};
#[cfg(feature = "wasm")]
pub use wasm::Wasm;
pub use workers::{Worker, Workers};

// For the Python package and the command line, which are released together with this
// crate. It is no part of what vetflow promises to anyone else.
#[doc(hidden)]
pub use {
    earlier::EarlierRuns,
    journal::{Journal, OpenStep, Step},
    location::{absolute_store, is_server, shown_store},
    logs::Logger,
    pool::Turns,
    spawn::Spawner,
};

/// Errors of the engine and the store. A failed task is a task state, not an error.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("invalid flow {0}")]
    InvalidFlow(String),
    #[error("invalid backfill, {0}")]
    InvalidBackfill(String),
    #[error("invalid schedule {0}")]
    InvalidSchedule(String),
    #[error("invalid event {0}")]
    InvalidEvent(String),
    #[error("cannot serve the metrics at {0}")]
    Metrics(String),
    #[error("{0}")]
    Remote(String),
    #[error("OpenTelemetry: {0}")]
    Telemetry(String),
    #[error("no running process serves the flow {flow} of project {project}")]
    NotServed { project: String, flow: String },
    #[error("flow {flow} has a run that has not finished, {run}")]
    FlowBusy { flow: String, run: String },
    #[error("run {0} not found")]
    RunNotFound(String),
    #[error("run prefix {0} matches several runs")]
    AmbiguousRun(String),
    #[error("run {0} already finished as {1}")]
    RunFinished(String, RunState),
    #[error("run {0} is being executed by another process")]
    RunBusy(String),
    #[error("run {0} was taken over by another process")]
    LeaseLost(String),
    #[error("store: {0}")]
    Store(#[source] StoreError),
    #[error("serialisation: {0}")]
    Json(#[from] serde_json::Error),
    #[error(
        "{0} nest JSON deeper than {max} levels, more than the store can read back",
        max = store::MAX_NESTING
    )]
    TooDeep(String),
    #[error("corrupt store: {0}")]
    Corrupt(String),
    #[error(
        "the store has format {found} and this vetflow uses format {expected}, open it with the vetflow that wrote it or use another store"
    )]
    StoreFormat { found: u32, expected: u32 },
    #[error("store location: {0}")]
    StoreLocation(String),
    #[error("master key: {0}")]
    Key(String),
    #[error("content that cannot be decrypted, with this key or at all")]
    Decrypt,
    #[error("the content of run {0} was shredded and cannot be read any more")]
    RunKeyGone(String),
    #[error(
        "run {0} has not finished, and only a finished run can be shredded, replayed or taken to another machine"
    )]
    RunNotFinished(String),
}
