//! vetflow core: declare flows of tasks, execute them with durable state in a
//! SQLite store, and control them (pause, resume, cancel) from any process.
//!
//! ```no_run
//! use vetflow_core::{Engine, Flow, Task, default_store};
//! use serde_json::json;
//!
//! # async fn demo() -> Result<(), vetflow_core::Error> {
//! let flow = Flow::new("etl")
//!     .task(Task::new("extract", |_| async { Ok(json!([1, 2, 3])) }))
//!     .task(Task::new("sum", |ctx| async move {
//!         let rows: Vec<i64> = ctx.input("extract")?;
//!         Ok(json!(rows.iter().sum::<i64>()))
//!     }).after(["extract"]));
//!
//! let report = Engine::new(default_store()?).run(&flow, json!({})).await?;
//! println!("{} {}", report.run_id, report.state);
//! # Ok(()) }
//! ```

pub mod channel;
mod daemon;
mod engine;
mod flow;
mod location;
mod logs;
mod process;
mod schedule;
mod schema;
mod secret;
mod state;
mod store;

pub use daemon::Daemon;
pub use engine::{Engine, RunReport};
pub use flow::{Flow, RunIf, Task, TaskCtx, TaskError};
pub use location::{default_store, older_default_stores};
pub use logs::{LogEntry, Logger};
pub use process::Process;
pub use schedule::{Overlap, Schedule};
pub use schema::STORE_FORMAT;
pub use secret::{Secret, SecretRef};
pub use state::{RunState, TaskState};
pub use store::{
    Control, HistoryEntry, ProjectProcess, Pruned, RegisteredProject, RunFilter, RunInfo,
    RunSummary, Store, TaskSnapshot,
};
pub use tokio_util::sync::CancellationToken;

/// Errors of the engine and the store. Task failures are not errors: they are
/// recorded as task states.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid flow {0}")]
    InvalidFlow(String),
    #[error("invalid schedule {0}")]
    InvalidSchedule(String),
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
    Store(#[from] rusqlite::Error),
    #[error("serialisation: {0}")]
    Json(#[from] serde_json::Error),
    #[error("corrupt store: {0}")]
    Corrupt(String),
    #[error(
        "the store has format {found} and this vetflow uses format {expected}, open it with the vetflow that wrote it or use another store"
    )]
    StoreFormat { found: u32, expected: u32 },
    #[error("store location: {0}")]
    StoreLocation(String),
}
