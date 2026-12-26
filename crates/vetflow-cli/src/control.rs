//! Control commands write a request that the running process applies at its
//! next scheduling step.

use vetflow_core::{Control, RunState, Store, TaskState};

use crate::{Result, view};

/// Queues `action` and prints what it asked for.
pub fn request(
    store: &mut Store,
    run: &str,
    task: Option<&str>,
    action: Control,
    reason: Option<&str>,
    json: bool,
) -> Result {
    let run_id = store.resolve_run(run)?;
    let requested = queue(store, &run_id, task, action, reason)?;
    if json {
        let out = serde_json::json!({
            "run": run_id,
            "task": task,
            "requested": action.as_str(),
            "reason": reason,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        println!("{requested}");
    }
    Ok(())
}

/// Queues `action` when its target can take it, and returns what it asked for.
/// Only a retry may target a finished run, only a failed or cancelled task can be
/// retried, and only a waiting one approved or rejected.
pub fn queue(
    store: &mut Store,
    run_id: &str,
    task: Option<&str>,
    action: Control,
    reason: Option<&str>,
) -> Result<String> {
    if action != Control::Retry
        && let Some(state) = store.run_state(run_id)?.filter(|s| s.is_terminal())
    {
        let hint = if state == RunState::Succeeded {
            ""
        } else {
            ", and `vetflow retry <run>/<task>` runs a failed or cancelled task again"
        };
        return Err(format!("run {run_id} already finished as {state}{hint}").into());
    }
    if let Some(name) = task {
        let states = store.task_states(run_id)?;
        let Some(current) = states.iter().find(|t| t.task == name) else {
            return Err(format!("run {run_id} has no task `{name}`").into());
        };
        let retryable = matches!(current.state, TaskState::Failed | TaskState::Cancelled);
        if action == Control::Retry && !retryable {
            return Err(format!(
                "{run_id}/{name} is {}, only failed or cancelled tasks can be retried",
                current.state
            )
            .into());
        }
        if action == Control::Retry {
            let rows = view::tasks(&store.history(run_id)?, 0);
            let row = |name: &str| rows.iter().find(|row| row.task == name);
            if let Some(mapped) = row(name).and_then(|row| row.instance_of.as_deref())
                && let Some(state) = row(mapped).map(|row| row.state.as_str())
                && matches!(state, "done" | "verified")
            {
                return Err(format!(
                    "{run_id}/{mapped} tolerated that failure and is {state}, so other tasks may have read its list. A new run tries `{name}` again"
                )
                .into());
            }
        }
        let decision = matches!(action, Control::Approve | Control::Reject);
        if decision && current.state != TaskState::Waiting {
            return Err(format!(
                "{run_id}/{name} is {}, only waiting tasks can be approved or rejected",
                current.state
            )
            .into());
        }
        if decision && current.output.is_none() {
            return Err(format!(
                "{run_id}/{name} waits for an event and not for a person, which `vetflow event` sends"
            )
            .into());
        }
    }
    store.request(run_id, action, task, &actor(), reason)?;
    let target = task.map_or(run_id.to_owned(), |t| format!("{run_id}/{t}"));
    let action = action.as_str().replace('_', " ");
    Ok(format!("requested {action} for {target}"))
}

/// Who asked, as `user:<name>` in the history.
/// Limit: taken from the environment, so it is not proof of identity.
pub fn actor() -> String {
    ["USER", "USERNAME"]
        .iter()
        .find_map(|var| std::env::var(var).ok().filter(|v| !v.is_empty()))
        .unwrap_or_else(|| "cli".into())
}
