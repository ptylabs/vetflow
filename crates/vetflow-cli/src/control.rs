//! Control commands: they write a request to the store, and the process
//! running the run applies it at its next scheduling step.

use vetflow_core::{Control, Store, TaskState};

use crate::Result;

/// Validates the target and queues `action` for it. `task` must exist in the
/// run. Only a retry may target a run that has finished, and only a failed or
/// cancelled task can be retried.
pub fn request(
    store: &mut Store,
    run: &str,
    task: Option<&str>,
    action: Control,
    json: bool,
) -> Result {
    let run_id = store.resolve_run(run)?;
    if action != Control::Retry {
        if let Some(state) = store.run_state(&run_id)?.filter(|s| s.is_terminal()) {
            return Err(format!("run {run_id} already finished as {state}").into());
        }
    }
    if let Some(name) = task {
        let states = store.task_states(&run_id)?;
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
    }
    store.request(&run_id, action, task, &actor())?;
    if json {
        let out = serde_json::json!({ "run": run_id, "task": task, "requested": action.as_str() });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        let target = task.map_or(run_id.clone(), |t| format!("{run_id}/{t}"));
        println!(
            "requested {} for {target}",
            action.as_str().replace('_', " ")
        );
    }
    Ok(())
}

/// Who asked, as recorded in the history (`user:<name>`).
/// Limit: taken from the environment, so it is not proof of identity; signed
/// requests come with the identity keys described in docs/security.md.
fn actor() -> String {
    ["USER", "USERNAME"]
        .iter()
        .find_map(|var| std::env::var(var).ok().filter(|v| !v.is_empty()))
        .unwrap_or_else(|| "cli".into())
}
