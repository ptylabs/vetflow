//! Durable, verifiable task orchestration. Declare flows of tasks, run them
//! with their state in one SQLite file, and resume, pause, cancel or retry
//! them from any process.
//!
//! This crate is the name to depend on. Everything lives in
//! [`vetflow_core`] and is re-exported here.
//!
//! ```no_run
//! use vetflow::{Engine, Flow, Task, default_store};
//! use serde_json::json;
//!
//! # async fn demo() -> Result<(), vetflow::Error> {
//! let flow = Flow::new("etl")
//!     .task(Task::new("extract", |_| async { Ok(json!([1, 2, 3])) }).cache(true))
//!     .task(Task::new("sum", |ctx| async move {
//!         let rows: Vec<i64> = ctx.input("extract")?;
//!         Ok(json!(rows.iter().sum::<i64>()))
//!     }).after(["extract"]));
//!
//! let report = Engine::new(default_store()?).run(&flow, json!({})).await?;
//! println!("{} {}", report.run_id, report.state);
//! # Ok(()) }
//! ```

pub use vetflow_core::*;
