//! Registered projects: `vetflow register`, `unregister` and `ps`.
//!
//! Registering a project records the folder it lives in and the command that
//! serves its flows, so that one supervisor per machine can start it. The
//! record lives in the store, next to the runs of the project.

use std::path::{Path, PathBuf};

use vetflow_core::Store;

use crate::{Result, output};

/// Records `command`, run in `folder`, as the way to start `name`. The
/// program is looked up now, so the supervisor does not depend on the `PATH`
/// it happens to have.
pub fn register(
    store: &Store,
    name: Option<&str>,
    folder: Option<&Path>,
    command: &[String],
    json: bool,
) -> Result {
    let folder = match folder {
        Some(folder) => folder.to_path_buf(),
        None => std::env::current_dir()?,
    };
    let folder = folder
        .canonicalize()
        .map_err(|err| format!("folder {}: {err}", folder.display()))?;
    let name = match name {
        Some(name) => name.to_string(),
        None => project_name(&folder)?,
    };
    let (program, args) = command.split_first().ok_or("give the command to run")?;
    let program = find_program(program, &folder)?;
    let mut command = vec![program.to_string_lossy().into_owned()];
    command.extend(args.iter().cloned());

    store.register_project(&name, &folder, &command)?;
    if json {
        let out = serde_json::json!({ "name": name, "folder": folder, "command": command });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        println!("registered {name} in {}", folder.display());
    }
    Ok(())
}

pub fn unregister(store: &Store, name: &str, json: bool) -> Result {
    if !store.unregister_project(name)? {
        return Err(format!("project {name} is not registered").into());
    }
    if json {
        println!("{}", serde_json::json!({ "unregistered": name }));
    } else {
        println!("unregistered {name}");
    }
    Ok(())
}

/// Registered projects, what their process is doing and when each one runs a
/// schedule next. Without a live supervisor no process is running, whatever
/// the store last recorded.
pub fn ps(store: &Store, json: bool) -> Result {
    let projects = store.registered_projects()?;
    let supervised = store.supervised()?;
    let mut rows = Vec::new();
    let mut out = Vec::new();
    for project in &projects {
        let next = store.next_schedule(&project.name)?;
        let process = match store.project_process(&project.name)? {
            Some(process) if supervised => Some(process),
            _ => None,
        };
        let state = match &process {
            Some(process) => process.state.clone(),
            None if supervised => "starting".into(),
            None => "not supervised".into(),
        };
        rows.push(vec![
            project.name.clone(),
            state.clone(),
            output::or_dash(
                process
                    .as_ref()
                    .and_then(|p| p.pid)
                    .map(|pid| pid.to_string()),
            ),
            output::or_dash(process.as_ref().map(|p| output::time(p.since))),
            output::or_dash(next.map(output::time)),
            project.folder.display().to_string(),
        ]);
        out.push(serde_json::json!({
            "name": project.name,
            "folder": project.folder,
            "command": project.command,
            "registered_at": project.registered_at,
            "state": state,
            "pid": process.as_ref().and_then(|p| p.pid),
            "since": process.as_ref().map(|p| p.since),
            "detail": process.as_ref().and_then(|p| p.detail.clone()),
            "next_schedule": next,
        }));
    }
    if json {
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    if projects.is_empty() {
        println!("no projects registered, add one with vetflow register");
        return Ok(());
    }
    print!(
        "{}",
        output::table(
            &["PROJECT", "STATE", "PID", "SINCE", "NEXT RUN", "FOLDER"],
            &rows
        )
    );
    if !supervised {
        println!(
            "\nno supervisor is running, start one with vetflow supervise or vetflow service install"
        );
    }
    Ok(())
}

/// The name of the project in `folder`, the same one its flows use: the
/// `[project]` name in `pyproject.toml`, the `[package]` name in
/// `Cargo.toml`, or else the name of the folder.
pub fn project_name(folder: &Path) -> Result<String> {
    for (file, table) in [("pyproject.toml", "project"), ("Cargo.toml", "package")] {
        let path = folder.join(file);
        if !path.is_file() {
            continue;
        }
        let text = std::fs::read_to_string(&path)?;
        let parsed: toml::Table =
            toml::from_str(&text).map_err(|err| format!("{}: {err}", path.display()))?;
        if let Some(name) = parsed
            .get(table)
            .and_then(|t| t.get("name"))
            .and_then(|n| n.as_str())
        {
            return Ok(name.to_string());
        }
    }
    folder
        .file_name()
        .and_then(|n| n.to_str())
        .map(String::from)
        .ok_or_else(|| {
            format!(
                "cannot name the project in {}, use --name",
                folder.display()
            )
            .into()
        })
}

/// Absolute path of `program`. A path with a separator is taken from
/// `folder`, and a bare name is searched for in `PATH`, as a shell would.
fn find_program(program: &str, folder: &Path) -> Result<PathBuf> {
    let given = Path::new(program);
    if given.components().count() > 1 {
        let path = folder.join(given);
        return if path.is_file() {
            Ok(path)
        } else {
            Err(format!("program not found: {}", path.display()).into())
        };
    }
    let extensions: &[&str] = if cfg!(windows) {
        &["exe", "cmd", "bat"]
    } else {
        &[]
    };
    let path_var = std::env::var_os("PATH").unwrap_or_default();
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(program);
        if candidate.is_file() {
            return Ok(candidate);
        }
        for extension in extensions {
            let candidate = candidate.with_extension(extension);
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    Err(format!("program not found in PATH: {program}").into())
}
