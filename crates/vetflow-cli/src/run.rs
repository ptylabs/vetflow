//! `vetflow run` and `vetflow flows`: starting a run of a flow that some
//! process serves.

use serde_json::{Map, Value};
use vetflow_core::{Error, ScheduleEntry, Store};

use crate::{Result, control, output, watch};

/// Reads `day=2026-12-01`.
pub fn parse_param(text: &str) -> std::result::Result<(String, String), String> {
    match text.split_once('=') {
        Some((name, value)) if !name.is_empty() => Ok((name.into(), value.into())),
        _ => Err("write it as name=text, such as day=2026-12-01".into()),
    }
}

/// The params of the run, where one given on its own replaces the same one in
/// the JSON object.
pub fn params(json: Option<&str>, single: &[(String, String)]) -> Result<Map<String, Value>> {
    let mut params: Map<String, Value> = match json {
        Some(json) => serde_json::from_str(json)
            .map_err(|err| format!("--params has to be a JSON object: {err}"))?,
        None => Map::new(),
    };
    for (name, text) in single {
        params.insert(name.clone(), text.as_str().into());
    }
    Ok(params)
}

/// The project to start `flow` in, which only has to be given when several
/// projects serve a flow with that name.
pub fn project_of(store: &Store, flow: &str, given: Option<&str>) -> Result<String> {
    if let Some(project) = given {
        return Ok(project.into());
    }
    let served = store.served_flows()?;
    let projects: Vec<&str> = served
        .iter()
        .filter(|served| served.flow == flow)
        .map(|served| served.project.as_str())
        .collect();
    match projects[..] {
        [project] => Ok(project.into()),
        [] => Err(not_served(flow).into()),
        _ => Err(format!(
            "several projects have a flow {flow}, choose one with --project: {}",
            projects.join(", ")
        )
        .into()),
    }
}

fn not_served(flow: &str) -> String {
    format!(
        "no running process serves the flow {flow}. `vetflow flows` lists those that are served, \
         and `vetflow serve` or `vf.serve` serves more"
    )
}

/// Asks for the run and returns its id.
pub fn create(
    store: &mut Store,
    project: &str,
    flow: &str,
    params: &Value,
    alongside: bool,
) -> Result<String> {
    match store.start(project, flow, params, &control::actor(), alongside) {
        Ok(run_id) => Ok(run_id),
        Err(Error::NotServed { .. }) => Err(not_served(flow).into()),
        Err(err @ Error::FlowBusy { .. }) => {
            Err(format!("{err}. --alongside starts another one anyway").into())
        }
        Err(err) => Err(err.into()),
    }
}

pub fn start(
    store: &mut Store,
    project: &str,
    flow: &str,
    params: &Value,
    alongside: bool,
    wait: bool,
    json: bool,
) -> Result {
    let run_id = create(store, project, flow, params, alongside)?;
    if wait {
        return watch::watch(store, Some(&run_id), json);
    }
    if json {
        let out = serde_json::json!({ "id": run_id, "project": project, "flow": flow });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        println!(
            "asked for run {run_id}. The process that serves {flow} executes it, and `vetflow watch {run_id}` follows it"
        );
    }
    Ok(())
}

pub fn flows(store: &Store, json: bool) -> Result {
    let flows = store.served_flows()?;
    if json {
        println!("{}", serde_json::to_string_pretty(&flows)?);
        return Ok(());
    }
    let rows: Vec<Vec<String>> = flows
        .into_iter()
        .map(|served| {
            vec![
                served.project,
                served.flow,
                output::or_dash(served.next_run.map(output::time)),
            ]
        })
        .collect();
    print!("{}", output::table(&["PROJECT", "FLOW", "NEXT RUN"], &rows));
    Ok(())
}

/// Lists the schedules, after beginning again those of `restart` that ended.
pub fn schedules(
    store: &Store,
    restart: Option<&str>,
    project: Option<&str>,
    json: bool,
) -> Result {
    let listed = |entry: &ScheduleEntry| {
        project.is_none_or(|project| entry.project == project)
            && restart.is_none_or(|flow| entry.flow == flow)
    };
    if let Some(flow) = restart {
        let entries = store.schedules()?.into_iter().filter(listed);
        let mut projects: Vec<String> = entries.map(|entry| entry.project).collect();
        projects.dedup();
        match &projects[..] {
            [project] => {
                let count = store.restart_schedules(project, flow)?;
                if count == 0 {
                    return Err(format!("no schedule of the flow {flow} has ended").into());
                }
            }
            [] => return Err(format!("the flow {flow} has no schedules").into()),
            _ => {
                let projects = projects.join(", ");
                return Err(format!(
                    "several projects have a flow {flow}, choose one with --project: {projects}"
                )
                .into());
            }
        }
    }
    let entries: Vec<ScheduleEntry> = store.schedules()?.into_iter().filter(listed).collect();
    if json {
        println!("{}", serde_json::to_string_pretty(&entries)?);
        return Ok(());
    }
    let rows: Vec<Vec<String>> = entries
        .into_iter()
        .map(|entry| {
            // One that was just begun again gets its time from the daemon.
            let next = entry.next_run.map(output::time);
            let ended = entry.ended_at.zip(entry.ended_why);
            vec![
                entry.project,
                entry.flow,
                entry.schedule,
                entry.started.to_string(),
                entry.succeeded.to_string(),
                entry.skipped.to_string(),
                output::or_dash(next),
                output::or_dash(ended.map(|(at, why)| format!("{}, {why}", output::time(at)))),
            ]
        })
        .collect();
    let headers = [
        "PROJECT",
        "FLOW",
        "SCHEDULE",
        "RUNS",
        "SUCCEEDED",
        "SKIPPED",
        "NEXT RUN",
        "ENDED",
    ];
    print!("{}", output::table(&headers, &rows));
    Ok(())
}
