//! Control commands write a request that the running process applies at its
//! next scheduling step.

use serde::{Deserialize, Serialize};
use vetflow_core::{Control, ReasonKey, Request, RunState, SignedRequest, Store, TaskState};

use crate::{Command, Result, run_and_task, view};

/// What one of these commands asks for.
pub struct Order<'a> {
    pub action: Control,
    /// The run as it was written, which may be a prefix of its id.
    pub run: &'a str,
    pub task: Option<&'a str>,
    pub reason: Option<&'a str>,
}

impl<'a> Order<'a> {
    /// `None` for a command that is not one of these.
    pub fn of(command: &'a Command) -> Result<Option<Self>> {
        let order = |action, run, task| Self {
            action,
            run,
            task,
            reason: None,
        };
        let about_task = |action, target: &'a str| {
            let (run, task) = run_and_task(target)?;
            Ok::<_, Box<dyn std::error::Error>>(order(action, run, Some(task)))
        };
        Ok(Some(match command {
            Command::Pause { run, hard: true } => order(Control::PauseHard, run, None),
            Command::Pause { run, hard: false } => order(Control::Pause, run, None),
            Command::Resume { run } => order(Control::Resume, run, None),
            Command::Cancel { target, downstream } => match (target.split_once('/'), downstream) {
                (Some((run, task)), true) => order(Control::CancelDownstream, run, Some(task)),
                (Some((run, task)), false) => order(Control::Cancel, run, Some(task)),
                (None, true) => return Err("--downstream needs <run>/<task>".into()),
                (None, false) => order(Control::Cancel, target, None),
            },
            Command::Retry { target } => about_task(Control::Retry, target)?,
            Command::Approve { target } => about_task(Control::Approve, target)?,
            Command::Reject { target, reason } => Self {
                reason: Some(reason),
                ..about_task(Control::Reject, target)?
            },
            _ => return Ok(None),
        }))
    }
}

/// What a person has to sign on their own machine.
#[derive(Serialize, Deserialize)]
pub struct Draft {
    pub request: Request,
    /// For them to see that it has the reason they gave.
    reason_key: Option<ReasonKey>,
}

impl Draft {
    /// Whether this is what `order` asks for, so that nobody signs anything else.
    pub fn is_for(&self, order: &Order<'_>) -> bool {
        let request = &self.request;
        let reason_id = match (order.reason, &self.reason_key) {
            (Some(reason), Some(key)) => Some(key.id_of(reason)),
            (Some(_), None) => return false,
            (None, _) => None,
        };
        let run = order.run.to_ascii_uppercase();
        !run.is_empty()
            && request.run.starts_with(&run)
            && request.action == order.action.as_str()
            && request.task.as_deref() == order.task
            && request.reason_id == reason_id
    }
}

pub fn parse_signed(text: &str) -> std::result::Result<SignedRequest, String> {
    serde_json::from_str(text).map_err(|err| err.to_string())
}

/// Prints what there is to sign for `order`, once it is one that can be asked for.
pub fn draft(store: &Store, order: &Order<'_>) -> Result {
    let run_id = store.resolve_run(order.run)?;
    check(store, &run_id, order.task, order.action)?;
    let request = store.draft(&run_id, order.action, order.task, &actor(), order.reason)?;
    let reason_key = match order.reason {
        Some(_) => Some(store.reason_key(&run_id, request.requested_at)?),
        None => None,
    };
    let draft = Draft {
        request,
        reason_key,
    };
    println!("{}", serde_json::to_string(&draft)?);
    Ok(())
}

/// Asks for `order` as somebody signed it, and prints it.
pub fn send(store: &mut Store, order: &Order<'_>, signed: &SignedRequest, json: bool) -> Result {
    let run_id = signed.request.run.clone();
    check(store, &run_id, order.task, order.action)?;
    store.send(signed, order.reason)?;
    say(&run_id, order, json)
}

/// Asks for `order`, signed by this user, and prints it.
pub fn request(store: &mut Store, order: &Order<'_>, json: bool) -> Result {
    let run_id = store.resolve_run(order.run)?;
    queue(store, &run_id, order.task, order.action, order.reason)?;
    say(&run_id, order, json)
}

fn say(run_id: &str, order: &Order<'_>, json: bool) -> Result {
    if json {
        let out = serde_json::json!({
            "run": run_id,
            "task": order.task,
            "requested": order.action.as_str(),
            "reason": order.reason,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        println!("{}", requested(run_id, order.task, order.action));
    }
    Ok(())
}

fn requested(run_id: &str, task: Option<&str>, action: Control) -> String {
    let target = task.map_or(run_id.to_owned(), |t| format!("{run_id}/{t}"));
    let action = action.as_str().replace('_', " ");
    format!("requested {action} for {target}")
}

/// Queues `action` when its target can take it, and returns what it asked for.
pub fn queue(
    store: &mut Store,
    run_id: &str,
    task: Option<&str>,
    action: Control,
    reason: Option<&str>,
) -> Result<String> {
    check(store, run_id, task, action)?;
    store.request(run_id, action, task, &actor(), reason)?;
    Ok(requested(run_id, task, action))
}

/// Fails when the target of `action` cannot take it. Only a retry may target a finished run, only a failed or cancelled task can be
/// retried, and only a waiting one approved or rejected.
fn check(store: &Store, run_id: &str, task: Option<&str>, action: Control) -> Result {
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
    Ok(())
}

/// Who asked, as `user:<name>` in the history.
/// Limit: taken from the environment, so it is not proof of identity.
pub fn actor() -> String {
    ["USER", "USERNAME"]
        .iter()
        .find_map(|var| std::env::var(var).ok().filter(|v| !v.is_empty()))
        .unwrap_or_else(|| "cli".into())
}

#[cfg(test)]
mod tests {
    use serde_json::Value;
    use vetflow_core::{Engine, Flow, Task};

    use super::*;

    /// A server that lies about what it wants signed.
    #[tokio::test]
    async fn a_draft_is_signed_only_when_it_is_what_was_asked_for() {
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("store.db");
        let flow = Flow::new("f").task(Task::new("draft", |_| async { Ok(Value::Null) }));
        let ran = Engine::new(&file).run(&flow, Value::Null).await.unwrap();
        let (store, run) = (Store::open(&file).unwrap(), ran.run_id);
        let order = Order {
            action: Control::Reject,
            run: &run[..20].to_lowercase(),
            task: Some("draft"),
            reason: Some("too short"),
        };
        let draft = |action, task, reason: Option<&str>| {
            let request = store.draft(&run, action, task, "ann", reason).unwrap();
            let key = store.reason_key(&run, request.requested_at).unwrap();
            Draft {
                request,
                reason_key: Some(key),
            }
        };
        let (reject, task, reason) = (Control::Reject, Some("draft"), Some("too short"));
        assert!(draft(reject, task, reason).is_for(&order));
        assert!(!draft(Control::Approve, task, reason).is_for(&order));
        assert!(!draft(reject, Some("other"), reason).is_for(&order));
        assert!(!draft(reject, None, reason).is_for(&order));
        assert!(!draft(reject, task, Some("very good")).is_for(&order));
        assert!(!draft(reject, task, None).is_for(&order));

        let mut elsewhere = draft(reject, task, reason);
        elsewhere.request.run = "01ARZ3NDEKTSV4RRFFQ69G5FAV".into();
        assert!(!elsewhere.is_for(&order));
        let mut keyless = draft(reject, task, reason);
        keyless.reason_key = None;
        assert!(!keyless.is_for(&order));
    }
}
