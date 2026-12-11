//! Control commands: they write a request to the store, and the process
//! running the run applies it at its next scheduling step.

use vetflow_core::{Control, Store};

use crate::Result;

/// Validates the target and queues `action` for it. `task` must exist in the
/// run; the run must not have finished.
pub fn request(
    store: &Store,
    run: &str,
    task: Option<&str>,
    action: Control,
    json: bool,
) -> Result {
    let run_id = store.resolve_run(run)?;
    if let Some(state) = store.run_state(&run_id)?.filter(|s| s.is_terminal()) {
        return Err(format!("run {run_id} already finished as {state}").into());
    }
    if let Some(name) = task {
        if !store.task_states(&run_id)?.iter().any(|t| t.task == name) {
            return Err(format!("run {run_id} has no task `{name}`").into());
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
