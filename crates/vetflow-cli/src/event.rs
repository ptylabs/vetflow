//! `vetflow event`: tells the flows of a project that something happened.

use serde_json::Value;
use vetflow_core::{Event, Store};

use crate::{Result, control};

pub fn send(
    store: &mut Store,
    name: &str,
    project: Option<&str>,
    key: Option<&str>,
    data: Option<&str>,
    json: bool,
) -> Result {
    let data: Value = match data {
        Some(data) => {
            serde_json::from_str(data).map_err(|err| format!("--data has to be JSON: {err}"))?
        }
        None => Value::Null,
    };
    let project = match project {
        Some(project) => project.to_owned(),
        None => only_project(store)?,
    };
    let mut event = Event::new(name).data(data);
    if let Some(key) = key {
        event = event.key(key);
    }
    let event = store.send_event(&project, &event, &control::actor())?;
    if json {
        let out = serde_json::json!({ "event": event, "name": name, "project": project });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        println!("sent {name} to the flows of project {project}");
    }
    Ok(())
}

/// The project that running processes serve, when there is only one.
fn only_project(store: &Store) -> Result<String> {
    let served = store.served_flows()?;
    let mut projects: Vec<String> = served.into_iter().map(|served| served.project).collect();
    projects.dedup();
    match &projects[..] {
        [project] => Ok(project.clone()),
        [] => Err("no running process serves a flow, so say for whom it is with --project".into()),
        _ => Err(format!(
            "running processes serve several projects, choose one with --project: {}",
            projects.join(", ")
        )
        .into()),
    }
}
