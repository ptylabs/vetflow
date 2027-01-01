//! What a flow calls when a run of it ends or waits for a person, or is late.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::{RunReport, TaskError};

/// How long a hook may take. Whoever waits for the run also waits for it.
const LIMIT: Duration = Duration::from_secs(60);

type HookFuture = Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send>>;
pub(crate) type Hook<T = RunReport> = Arc<dyn Fn(T) -> HookFuture + Send + Sync>;

/// Calls a hook of `flow` with `news`. What it does changes nothing, so whatever goes
/// wrong is only logged. `run` is the one it is about, if it is about one.
pub(crate) async fn call<T>(hook: &Hook<T>, flow: &str, run: Option<String>, news: T) {
    let mut calling = tokio::spawn(hook(news));
    let problem = match tokio::time::timeout(LIMIT, &mut calling).await {
        Ok(Ok(Ok(()))) => return,
        Ok(Ok(Err(err))) => err.to_string(),
        Ok(Err(err)) => err.to_string(),
        Err(_) => {
            calling.abort();
            format!("it took more than {} seconds", LIMIT.as_secs())
        }
    };
    let run = run.unwrap_or_default();
    tracing::error!(%run, flow, error = %problem, "a hook of the flow failed");
}
