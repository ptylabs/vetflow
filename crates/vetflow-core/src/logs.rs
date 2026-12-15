//! Lines that task bodies write with `ctx.log`, kept in the store per attempt.

use std::sync::Arc;
use std::sync::mpsc::Sender;

use crate::Secret;
use crate::secret::redact_text;
use crate::store::now_ms;

/// A line on its way from a task body to the store.
pub(crate) struct LogLine {
    pub task: String,
    pub attempt: u32,
    pub line: String,
    pub at: i64,
}

/// Writes log lines for one attempt of a task. It is what `ctx.log` uses,
/// and [`crate::TaskCtx::logger`] hands out a copy that can move into a
/// thread or another future. Each line has the task's secrets replaced
/// before it leaves the task.
///
/// The engine saves the lines to the store each time it wakes up, at least
/// once per poll interval, and before it records how the attempt ended.
#[derive(Clone)]
pub struct Logger {
    pub(crate) sender: Sender<LogLine>,
    pub(crate) task: String,
    pub(crate) attempt: u32,
    pub(crate) secrets: Vec<Arc<Secret>>,
}

impl Logger {
    /// Adds `line` to the attempt's log.
    pub fn log(&self, line: impl AsRef<str>) {
        let secrets: Vec<&Secret> = self.secrets.iter().map(Arc::as_ref).collect();
        let line = LogLine {
            task: self.task.clone(),
            attempt: self.attempt,
            line: redact_text(line.as_ref(), &secrets),
            at: now_ms(),
        };
        // Sending only fails once the run has ended, when nobody would read
        // the line anyway.
        let _ = self.sender.send(line);
    }
}

/// One saved log line, as [`crate::Store::logs`] returns it.
#[derive(Debug, Clone, serde::Serialize)]
pub struct LogEntry {
    /// Grows with every line saved to the store, so a reader that follows a
    /// log asks for the lines after the last one it has.
    pub seq: i64,
    pub attempt: u32,
    pub line: String,
    /// Unix milliseconds.
    pub at: i64,
}
