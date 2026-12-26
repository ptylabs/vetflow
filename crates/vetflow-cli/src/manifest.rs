//! TOML manifests for `vetflow serve`, described in `docs/manifests.md`.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use toml::Spanned;
use vetflow_core::{After, Allow, Flow, Outcome, Overlap, Pool, Process, Schedule, Task};

use crate::{Result, parse_age};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    name: Option<String>,
    project: Option<String>,
    max_parallel: Option<usize>,
    #[serde(default)]
    schedule: Vec<Spanned<ScheduleEntry>>,
    #[serde(default)]
    task: Vec<Spanned<TaskEntry>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScheduleEntry {
    cron: Option<String>,
    at: Option<String>,
    every: Option<String>,
    since: Option<SinceEntry>,
    after: Option<AfterEntry>,
    event: Option<String>,
    files: Option<String>,
    settle: Option<String>,
    #[serde(default = "utc")]
    tz: String,
    #[serde(default)]
    params: toml::Table,
    on_overlap: Option<OverlapEntry>,
    #[serde(default)]
    interval: bool,
    until: Option<String>,
    max_runs: Option<u32>,
    until_succeeded: Option<u32>,
}

fn utc() -> String {
    "UTC".into()
}

/// Where the time of `every` counts from.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum SinceEntry {
    Start,
    End,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AfterEntry {
    flow: String,
    project: Option<String>,
    #[serde(default)]
    outcome: OutcomeEntry,
    count: Option<u32>,
    delay: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "snake_case")]
enum OutcomeEntry {
    #[default]
    Succeeded,
    Failed,
    Ended,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum OverlapEntry {
    Skip,
    Wait,
    Allow,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskEntry {
    name: String,
    cmd: Vec<String>,
    #[serde(default)]
    after: Vec<Spanned<String>>,
    #[serde(default)]
    retries: u32,
    retry_delay: Option<Spanned<String>>,
    timeout: Option<Spanned<String>>,
    pool: Option<PoolEntry>,
    #[serde(default)]
    cache: bool,
    dir: Option<PathBuf>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    output: OutputEntry,
    allow: Option<AllowEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PoolEntry {
    name: String,
    slots: Option<u32>,
    starts: Option<u32>,
    /// The time that `starts` is for, a minute when left out.
    every: Option<Spanned<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AllowEntry {
    #[serde(default)]
    read: Vec<PathBuf>,
    #[serde(default)]
    write: Vec<PathBuf>,
    #[serde(default)]
    hosts: Vec<String>,
    #[serde(default)]
    network: bool,
}

#[derive(Deserialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
enum OutputEntry {
    #[default]
    Log,
    Json,
}

/// How to run `vetflow shim`.
pub struct Shim {
    pub command: Vec<String>,
    /// What it has to read to start, besides its own program.
    pub folders: Vec<PathBuf>,
}

pub struct Served {
    pub flow: Flow,
    pub schedules: Vec<Schedule>,
}

/// Reads every `*.toml` file in `folder`, in name order. Every problem in
/// every file is reported at once, each as `file:line: what is wrong`.
pub fn load_folder(folder: &Path, project: &str, shim: &Shim) -> Result<Vec<Served>> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(folder)
        .map_err(|err| format!("cannot read {}: {err}", folder.display()))?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| path.extension().is_some_and(|ext| ext == "toml"))
        .collect();
    paths.sort();
    if paths.is_empty() {
        return Err(format!("no manifests (*.toml) in {}", folder.display()).into());
    }
    let mut served = Vec::new();
    let mut problems = Vec::new();
    for path in &paths {
        match load(path, project, shim) {
            Ok(flow) => served.push(flow),
            Err(mut found) => problems.append(&mut found),
        }
    }
    if problems.is_empty() {
        Ok(served)
    } else {
        Err(problems.join("\n").into())
    }
}

/// Reads one manifest. The errors are complete lines, ready to print.
fn load(
    path: &Path,
    default_project: &str,
    shim: &Shim,
) -> std::result::Result<Served, Vec<String>> {
    let text =
        std::fs::read_to_string(path).map_err(|err| vec![format!("{}: {err}", path.display())])?;
    let at = |span: Option<Range<usize>>, message: &str| match span {
        Some(span) => format!(
            "{}:{}: {message}",
            path.display(),
            line_of(&text, span.start)
        ),
        None => format!("{}: {message}", path.display()),
    };
    let manifest: Manifest =
        toml::from_str(&text).map_err(|err| vec![at(err.span(), err.message())])?;
    let folder = path.parent().unwrap_or(Path::new("."));
    let name = match manifest.name {
        Some(name) => name,
        None => path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or_default()
            .to_string(),
    };
    let mut flow =
        Flow::new(name).in_project(manifest.project.as_deref().unwrap_or(default_project));
    if let Some(n) = manifest.max_parallel {
        flow = flow.max_parallel(n);
    }

    let mut problems = Vec::new();
    let names: BTreeSet<&str> = manifest
        .task
        .iter()
        .map(|t| t.get_ref().name.as_str())
        .collect();
    let mut seen = BTreeSet::new();
    for entry in &manifest.task {
        let span = Some(entry.span());
        let task = entry.get_ref();
        if !seen.insert(task.name.as_str()) {
            problems.push(at(
                span.clone(),
                &format!("task `{}` is defined twice", task.name),
            ));
        }
        if task.cmd.is_empty() {
            problems.push(at(
                span.clone(),
                &format!("task `{}` has an empty cmd", task.name),
            ));
        }
        for dep in &task.after {
            if !names.contains(dep.get_ref().as_str()) {
                problems.push(at(
                    Some(dep.span()),
                    &format!(
                        "task `{}` runs after `{}`, which is not a task of this flow",
                        task.name,
                        dep.get_ref()
                    ),
                ));
            }
        }
        let duration = |value: &Option<Spanned<String>>, problems: &mut Vec<String>| {
            let value = value.as_ref()?;
            match parse_age(value.get_ref()) {
                Ok(duration) => Some(duration),
                Err(err) => {
                    problems.push(at(Some(value.span()), &err));
                    None
                }
            }
        };
        let retry_delay = duration(&task.retry_delay, &mut problems);
        let timeout = duration(&task.timeout, &mut problems);
        let mut pool = None;
        if let Some(entry) = &task.pool {
            let every = duration(&entry.every, &mut problems).unwrap_or(MINUTE);
            pool = match (entry.slots, entry.starts) {
                (Some(slots), None) => Some(Pool::new(&entry.name, slots)),
                (Some(slots), Some(starts)) => {
                    Some(Pool::new(&entry.name, slots).and_rate(starts, every))
                }
                (None, Some(starts)) => Some(Pool::rate(&entry.name, starts, every)),
                (None, None) => {
                    problems.push(at(
                        span.clone(),
                        &format!("the pool of task `{}` needs slots or starts", task.name),
                    ));
                    None
                }
            };
        }
        flow = flow.task(build_task(task, folder, shim, retry_delay, timeout, pool));
    }

    let mut schedules = Vec::new();
    for entry in &manifest.schedule {
        let schedule = entry.get_ref();
        let params = match serde_json::to_value(&schedule.params) {
            Ok(params) => params,
            Err(err) => {
                problems.push(at(Some(entry.span()), &err.to_string()));
                continue;
            }
        };
        match build_schedule(folder, schedule, params) {
            Ok(schedule) => schedules.push(schedule),
            Err(err) => problems.push(at(Some(entry.span()), &err)),
        }
    }
    // Cycles and the like, which have no single line to point at.
    if problems.is_empty()
        && let Err(err) = flow.check()
    {
        problems.push(at(None, &err.to_string()));
    }
    if problems.is_empty() {
        Ok(Served { flow, schedules })
    } else {
        Err(problems)
    }
}

const MINUTE: std::time::Duration = std::time::Duration::from_secs(60);

fn build_schedule(
    folder: &Path,
    entry: &ScheduleEntry,
    params: serde_json::Value,
) -> std::result::Result<Schedule, String> {
    let error = |err: vetflow_core::Error| err.to_string();
    if entry.since.is_some() && entry.every.is_none() {
        return Err("`since` only goes with `every`".into());
    }
    if entry.settle.is_some() && entry.files.is_none() {
        return Err("`settle` only goes with `files`".into());
    }
    let ways = [
        entry.cron.is_some(),
        entry.at.is_some(),
        entry.every.is_some(),
        entry.after.is_some(),
        entry.event.is_some(),
        entry.files.is_some(),
    ];
    if ways.into_iter().filter(|given| *given).count() != 1 {
        return Err(
            "a schedule needs one of `cron`, `at`, `every`, `after`, `event` and `files`".into(),
        );
    }
    let schedule = if let Some(cron) = &entry.cron {
        Schedule::cron(cron, &entry.tz)
    } else if let Some(time) = &entry.at {
        Schedule::at(time, &entry.tz)
    } else if let Some(every) = &entry.every {
        let every = parse_age(every)?;
        match entry.since {
            Some(SinceEntry::End) => Schedule::every_after_end(every).in_tz(&entry.tz),
            _ => Schedule::every(every).in_tz(&entry.tz),
        }
    } else if let Some(after) = &entry.after {
        Schedule::after(build_after(after)?).in_tz(&entry.tz)
    } else if let Some(files) = &entry.files {
        // A path in a manifest begins in its folder, whose name is not a pattern.
        let folder = glob::Pattern::escape(&folder.to_string_lossy());
        let mut changes = Schedule::on_change(&Path::new(&folder).join(files).to_string_lossy());
        if let Some(settle) = &entry.settle {
            let settle = parse_age(settle)?;
            changes = changes.map(|changes| changes.settle(settle));
        }
        changes.and_then(|changes| changes.in_tz(&entry.tz))
    } else {
        let event = entry.event.as_deref().unwrap_or_default();
        Schedule::on_event(event).in_tz(&entry.tz)
    }
    .map_err(error)?;
    let mut schedule = schedule.params(params);
    if let Some(overlap) = &entry.on_overlap {
        schedule = schedule.on_overlap(match overlap {
            OverlapEntry::Skip => Overlap::Skip,
            OverlapEntry::Wait => Overlap::Wait,
            OverlapEntry::Allow => Overlap::Allow,
        });
    }
    if entry.interval {
        schedule = schedule.interval();
    }
    if let Some(last) = &entry.until {
        schedule = schedule.until(last).map_err(error)?;
    }
    if let Some(runs) = entry.max_runs {
        schedule = schedule.max_runs(runs);
    }
    if let Some(times) = entry.until_succeeded {
        schedule = schedule.until_succeeded(times);
    }
    Ok(schedule)
}

fn build_after(entry: &AfterEntry) -> std::result::Result<After, String> {
    let outcome = match entry.outcome {
        OutcomeEntry::Succeeded => Outcome::Succeeded,
        OutcomeEntry::Failed => Outcome::Failed,
        OutcomeEntry::Ended => Outcome::Ended,
    };
    let mut after = After::new(&entry.flow, outcome);
    if let Some(project) = &entry.project {
        after = after.in_project(project);
    }
    if let Some(count) = entry.count {
        after = after.count(count);
    }
    if let Some(delay) = &entry.delay {
        after = after.delay(parse_age(delay)?);
    }
    Ok(after)
}

fn build_task(
    task: &TaskEntry,
    folder: &Path,
    shim: &Shim,
    retry_delay: Option<std::time::Duration>,
    timeout: Option<std::time::Duration>,
    pool: Option<Pool>,
) -> Task {
    let (program, shim_args) = shim
        .command
        .split_first()
        .expect("the shim command has a program");
    let mut process = Process::new(program).args(shim_args).arg("shim");
    if task.output == OutputEntry::Log {
        process = process.arg("--log-stdout");
    }
    process = process
        .arg("--")
        .args(task.cmd.iter().cloned())
        .dir(folder.join(task.dir.as_deref().unwrap_or(Path::new(""))));
    for (name, value) in &task.env {
        process = process.env(name, value);
    }
    if let Some(entry) = &task.allow {
        process = process.allow(allowed(entry, shim));
    }
    let mut built = Task::process(&task.name, process)
        .after(task.after.iter().map(|dep| dep.get_ref().clone()))
        .retries(task.retries)
        .cache(task.cache);
    if let Some(delay) = retry_delay {
        built = built.retry_delay(delay);
    }
    if let Some(limit) = timeout {
        built = built.timeout(limit);
    }
    if let Some(pool) = pool {
        built = built.pool(pool);
    }
    built
}

/// What the command may reach, and with it what the shim needs to start it.
fn allowed(entry: &AllowEntry, shim: &Shim) -> Allow {
    let mut allow = Allow::new();
    for path in shim.folders.iter().chain(&entry.read) {
        allow = allow.read(path);
    }
    for path in &entry.write {
        allow = allow.write(path);
    }
    for host in &entry.hosts {
        allow = allow.host(host);
    }
    if entry.network {
        allow = allow.network();
    }
    allow
}

/// The line, counting from 1, of the byte at `offset`.
fn line_of(text: &str, offset: usize) -> usize {
    text.get(..offset).unwrap_or(text).matches('\n').count() + 1
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The problems found in `text` loaded as `flows/<file>`.
    fn problems(file: &str, text: &str) -> Vec<String> {
        let folder =
            std::env::temp_dir().join(format!("vetflow-manifest-{}", ulid::Ulid::generate()));
        std::fs::create_dir(&folder).unwrap();
        let path = folder.join(file);
        std::fs::write(&path, text).unwrap();
        let shim = Shim {
            command: vec!["vetflow".into()],
            folders: Vec::new(),
        };
        let result = load(&path, "proj", &shim);
        std::fs::remove_dir_all(&folder).unwrap();
        let prefix = format!("{}:", path.display());
        match result {
            Ok(_) => Vec::new(),
            Err(problems) => problems
                .into_iter()
                .map(|p| p.strip_prefix(&prefix).unwrap_or(&p).to_string())
                .collect(),
        }
    }

    #[test]
    fn a_full_manifest_loads() {
        let text = r#"
name = "backup"
project = "server"
max_parallel = 2

[[schedule]]
cron = "0 3 * * *"
tz = "Europe/Madrid"
params = { target = "offsite" }
on_overlap = "wait"
interval = true
until = "2027-03-31"
max_runs = 40
until_succeeded = 30

[[schedule]]
at = "2099-12-24T09:00"

[[schedule]]
every = "6h"
since = "end"

[[schedule]]
after = { flow = "export", project = "shop", outcome = "ended", count = 4, delay = "30m" }

[[task]]
name = "dump"
cmd = ["pg_dump", "--file", "db.sql"]
retries = 2
retry_delay = "30s"
timeout = "10m"
pool = { name = "db", slots = 2, starts = 50, every = "1m" }
env = { PGHOST = "localhost" }

[[task]]
name = "upload"
cmd = ["./upload.sh"]
after = ["dump"]
cache = true
dir = "scripts"
output = "json"
allow = { read = ["."], write = ["/srv/out"], hosts = ["example.com:443"], network = true }
"#;
        assert_eq!(problems("backup.toml", text), Vec::<String>::new());
    }

    #[test]
    fn syntax_and_type_errors_point_at_their_line() {
        let found = problems("bad.toml", "[[task]]\nname = \"a\"\ncmd = \"not a list\"\n");
        assert_eq!(found.len(), 1);
        assert!(found[0].starts_with("3: invalid type"), "{found:?}");

        let found = problems(
            "bad.toml",
            "[[task]]\nname = \"a\"\ncmd = [\"true\"]\npool = { name = \"db\" }\n",
        );
        assert!(found[0].ends_with("needs slots or starts"), "{found:?}");

        let found = problems("bad.toml", "\n\nschedules = []\n");
        assert!(
            found[0].starts_with("3: unknown field `schedules`"),
            "{found:?}"
        );

        let found = problems(
            "bad.toml",
            "[[schedule]]\ncron = \"0 3 * * *\"\non_overlap = \"sometimes\"\n",
        );
        assert!(
            found[0].starts_with("3: unknown variant `sometimes`"),
            "{found:?}"
        );

        let found = problems(
            "bad.toml",
            "[[task]]\nname = \"a\"\ncmd = [\"true\"]\nallow = { reads = [\".\"] }\n",
        );
        assert!(
            found[0].starts_with("4: unknown field `reads`"),
            "{found:?}"
        );
    }

    #[test]
    fn every_problem_of_a_file_is_reported_with_its_line() {
        let text = r#"
[[schedule]]
cron = "every day"

[[task]]
name = "a"
cmd = []
timeout = "soon"

[[task]]
name = "b"
cmd = ["true"]
after = ["a", "ghost"]
"#;
        let found = problems("many.toml", text);
        assert_eq!(found.len(), 4, "{found:?}");
        assert!(
            found[0].starts_with("5: task `a` has an empty cmd"),
            "{found:?}"
        );
        assert!(found[1].starts_with("8: `soon` is not an age"), "{found:?}");
        assert!(
            found[2].starts_with("13: task `b` runs after `ghost`"),
            "{found:?}"
        );
        assert!(
            found[3].starts_with("2: invalid schedule `every day`"),
            "{found:?}"
        );
    }

    #[test]
    fn a_schedule_says_when_in_one_way() {
        for (entry, why) in [
            (
                "tz = \"UTC\"",
                "needs one of `cron`, `at`, `every`, `after`, `event` and `files`",
            ),
            ("cron = \"0 3 * * *\"\nevery = \"6h\"", "needs one of"),
            (
                "cron = \"0 3 * * *\"\nsince = \"end\"",
                "`since` only goes with",
            ),
            ("event = \"a\"\nsettle = \"10s\"", "`settle` only goes with"),
            ("files = \"in/[\"", "in/[ changes, "),
            ("event = \"\"\nafter = { flow = \"b\" }", "needs one of"),
            ("at = \"tomorrow\"", "it is not a time such as"),
            ("every = \"often\"", "`often` is not an age"),
            (
                "every = \"6h\"\ntz = \"Mars\"",
                "invalid schedule every 6h in Mars",
            ),
        ] {
            let text =
                format!("\n[[schedule]]\n{entry}\n\n[[task]]\nname = \"a\"\ncmd = [\"true\"]\n");
            let found = problems("when.toml", &text);
            assert_eq!(found.len(), 1, "{found:?}");
            assert!(
                found[0].starts_with("2: ") && found[0].contains(why),
                "{found:?}"
            );
        }
    }

    #[test]
    fn a_cycle_is_reported_for_the_file() {
        let text = "[[task]]\nname = \"a\"\ncmd = [\"true\"]\nafter = [\"b\"]\n\n[[task]]\nname = \"b\"\ncmd = [\"true\"]\nafter = [\"a\"]\n";
        let found = problems("loop.toml", text);
        assert_eq!(found.len(), 1);
        assert!(found[0].contains("cycle"), "{found:?}");
    }

    #[test]
    fn lines_count_from_one() {
        assert_eq!(line_of("a\nb\nc", 0), 1);
        assert_eq!(line_of("a\nb\nc", 2), 2);
        assert_eq!(line_of("a\nb\nc", 4), 3);
    }
}
