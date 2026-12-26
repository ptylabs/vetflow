//! Lines that task bodies write with `ctx.log`, kept in the store per attempt.

use std::sync::Arc;
use std::sync::mpsc::Sender;

use crate::Secret;
use crate::secret::redact_text;
use crate::store::now_ms;

pub(crate) struct LogLine {
    pub task: String,
    pub attempt: u32,
    pub line: String,
    pub at: i64,
}

/// Writes the log lines of one attempt, with the task's secrets replaced.
#[derive(Clone)]
pub struct Logger {
    pub(crate) sender: Sender<LogLine>,
    pub(crate) task: String,
    pub(crate) attempt: u32,
    pub(crate) secrets: Vec<Arc<Secret>>,
}

impl Logger {
    pub fn log(&self, line: impl AsRef<str>) {
        let secrets: Vec<&Secret> = self.secrets.iter().map(Arc::as_ref).collect();
        let line = LogLine {
            task: self.task.clone(),
            attempt: self.attempt,
            line: redact_text(line.as_ref(), &secrets),
            at: now_ms(),
        };
        // Sending fails only after the run ended, when nobody reads the line.
        let _ = self.sender.send(line);
    }
}

/// One saved log line, as [`crate::Store::logs`] returns it.
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct LogEntry {
    /// Grows with each saved line, so a follower asks for the lines after the last one it has.
    pub seq: i64,
    pub attempt: u32,
    pub line: String,
    /// Unix milliseconds.
    pub at: i64,
}
