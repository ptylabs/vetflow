//! What a flow calls when a run of it ends or waits for a person.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::{RunReport, TaskError};

/// How long a hook may take. Whoever waits for the run also waits for it.
const LIMIT: Duration = Duration::from_secs(60);

type HookFuture = Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send>>;
pub(crate) type Hook = Arc<dyn Fn(RunReport) -> HookFuture + Send + Sync>;

/// Calls a hook of `flow`. The run has stopped already, so whatever goes wrong
/// is only logged.
pub(crate) async fn call(hook: &Hook, flow: &str, report: RunReport) {
    let run = report.run_id.clone();
    let mut calling = tokio::spawn(hook(report));
    let problem = match tokio::time::timeout(LIMIT, &mut calling).await {
        Ok(Ok(Ok(()))) => return,
        Ok(Ok(Err(err))) => err.to_string(),
        Ok(Err(err)) => err.to_string(),
        Err(_) => {
            calling.abort();
            format!("it took more than {} seconds", LIMIT.as_secs())
        }
    };
    tracing::error!(%run, flow, error = %problem, "the hook of the run failed");
}
