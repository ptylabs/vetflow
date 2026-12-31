//! Task and run states. `docs/tasks.md` lists the same ones.

use std::fmt;
use std::str::FromStr;

/// State of one task inside a run. Stored as the `state` of a transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TaskState {
    /// Waiting for its dependencies, a free slot or a retry backoff.
    Pending,
    Running,
    /// The body returned and its output is stored. With verifiers, they
    /// still have to pass.
    Done,
    /// Done, and every verifier passed.
    Verified,
    /// Done, and waiting for a person to approve or reject the output.
    Waiting,
    /// Error, timeout, panic or rejection with no attempts left.
    Failed,
    /// A task it needs did not finish successfully.
    Skipped,
    Cancelled,
}

/// State of a whole run. Stored as a transition with no task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RunState {
    Running,
    Paused,
    /// Nothing can go on until a person decides on a waiting task, and no
    /// process holds the run until then.
    Waiting,
    /// A daemon could not go on with it, for the reason its transition has, and nobody
    /// tries again until someone asks or a daemon starts.
    Stuck,
    Succeeded,
    Failed,
    Cancelled,
}

impl TaskState {
    /// Whether the tasks after it can use its output.
    pub fn succeeded(self) -> bool {
        matches!(self, Self::Done | Self::Verified)
    }

    /// Whether it still has something to do or to wait for.
    pub(crate) fn is_unfinished(self) -> bool {
        matches!(self, Self::Pending | Self::Running | Self::Waiting)
    }
}

impl RunState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

/// Maps each enum to the lowercase name stored in the database, both ways.
macro_rules! named {
    ($ty:ty { $($variant:ident => $name:literal),+ $(,)? }) => {
        impl $ty {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $name),+ }
            }
        }
        impl FromStr for $ty {
            type Err = String;
            fn from_str(s: &str) -> Result<Self, String> {
                match s {
                    $($name => Ok(Self::$variant),)+
                    other => Err(format!("unknown {}: {other}", stringify!($ty))),
                }
            }
        }
        impl serde::Serialize for $ty {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }
        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }
    };
}

named!(TaskState {
    Pending => "pending",
    Running => "running",
    Done => "done",
    Verified => "verified",
    Waiting => "waiting",
    Failed => "failed",
    Skipped => "skipped",
    Cancelled => "cancelled",
});

named!(RunState {
    Running => "running",
    Paused => "paused",
    Waiting => "waiting",
    Stuck => "stuck",
    Succeeded => "succeeded",
    Failed => "failed",
    Cancelled => "cancelled",
});
