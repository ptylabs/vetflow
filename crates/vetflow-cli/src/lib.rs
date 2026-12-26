//! The `vetflow` command, kept in a library so the Python package runs it too.

mod backfill;
mod control;
mod event;
mod key;
mod logs;
mod manifest;
mod output;
mod projects;
mod run;
mod serve;
mod service;
mod shim;
mod stats;
mod supervise;
mod timeline;
mod verify;
mod view;
mod watch;

use std::error::Error;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{CommandFactory, Parser, Subcommand};
use vetflow_core::{
    Backfill, Content, Control, HistoryEntry, Replay, ReplayInfo, RunFilter, RunState, StepEntry,
    Store,
};

#[derive(Parser)]
#[command(name = "vetflow", version, about = "Inspect and control vetflow runs")]
struct Cli {
    /// Store file. Without it, `VETFLOW_STORE` or the store every vetflow
    /// program on this machine uses by default, in the user's data folder.
    #[arg(long, global = true)]
    store: Option<PathBuf>,
    /// Print JSON instead of tables.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start a run of a flow now. A process that serves the flow, such as the
    /// one of `vetflow serve` or `vf.serve`, executes it.
    Run {
        /// Name of the flow, as `vetflow flows` lists it.
        flow: String,
        /// Project of the flow, when several have one with that name.
        #[arg(long)]
        project: Option<String>,
        /// A parameter of the run, as text. Give it once per parameter.
        #[arg(long, value_name = "NAME=TEXT", value_parser = run::parse_param)]
        param: Vec<(String, String)>,
        /// All the parameters as a JSON object, for those that are not text.
        #[arg(long, value_name = "JSON")]
        params: Option<String>,
        /// Start it even if the flow has a run that has not finished.
        #[arg(long)]
        alongside: bool,
        /// Follow the run until it ends, and exit with an error when it fails.
        #[arg(long)]
        wait: bool,
    },
    /// Start a run of a flow for each interval of a range of days, such as one
    /// per day of a month, and follow them until they end. Intervals that have
    /// a succeeded run are left out, so running it again goes on where it
    /// stopped. A process that serves the flow executes the runs.
    Backfill {
        /// Name of the flow, as `vetflow flows` lists it.
        flow: String,
        /// The first day, such as 2026-11-01.
        #[arg(long)]
        from: String,
        /// The last day, which is included.
        #[arg(long)]
        to: String,
        /// The length of each interval, such as `1d`, `6h`, `1w` or `1mo`.
        #[arg(long, default_value = "1d")]
        every: String,
        /// Time zone where the days begin and end, such as Europe/Madrid.
        #[arg(long, default_value = "UTC")]
        tz: String,
        /// How many runs execute at the same time.
        #[arg(long, default_value_t = 1)]
        parallel: usize,
        /// Run the intervals that have a succeeded run again.
        #[arg(long)]
        force: bool,
        /// Project of the flow, when several have one with that name.
        #[arg(long)]
        project: Option<String>,
        /// A parameter that every run gets, as text.
        #[arg(long, value_name = "NAME=TEXT", value_parser = run::parse_param)]
        param: Vec<(String, String)>,
        /// The parameters that every run gets, as a JSON object.
        #[arg(long, value_name = "JSON")]
        params: Option<String>,
    },
    /// Tell the flows of a project that something happened. Those with a schedule
    /// on that event start a run each, and the runs that wait for it go on, now or
    /// when a process serves them.
    Event {
        /// Name of the event, such as `invoice.created`.
        name: String,
        /// Data for the runs, any JSON. They get it in the parameter `event`.
        #[arg(long, value_name = "JSON")]
        data: Option<String>,
        /// What it is about, such as the number of an order, for the runs that only
        /// wait for one about the same.
        #[arg(long)]
        key: Option<String>,
        /// Project of the flows, when running processes serve several or none.
        #[arg(long)]
        project: Option<String>,
    },
    /// The flows that running processes serve, and when each one runs next.
    Flows,
    /// The schedules of every flow, with the runs each one started and why
    /// those that ended did.
    Schedules {
        /// Begin the schedules of this flow that ended again.
        #[arg(long, value_name = "FLOW")]
        restart: Option<String>,
        /// Only those of this project.
        #[arg(long)]
        project: Option<String>,
    },
    /// List runs, newest first.
    Runs {
        /// Only runs of this project.
        #[arg(long)]
        project: Option<String>,
        /// Only runs of flows with this name.
        #[arg(long)]
        flow: Option<String>,
        /// Only runs in this state: running, paused, succeeded, failed or
        /// cancelled.
        #[arg(long, value_parser = parse_state)]
        state: Option<RunState>,
        /// Only runs created in this time, such as `30m`, `6h`, `2d` or `1w`.
        #[arg(long, value_parser = parse_age)]
        since: Option<Duration>,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
    /// Tasks of a run with their states and times.
    Show {
        /// Run id or a unique prefix of it.
        run: String,
        /// List every instance of a mapped task. Without it, a task with more
        /// than 20 leaves out those that succeeded or have not started.
        #[arg(long)]
        all: bool,
    },
    /// The tasks of a run as bars over time, to see what ran together and what
    /// the rest waited for.
    Timeline {
        /// Run id or a unique prefix of it.
        run: String,
        /// Draw every instance of a mapped task, as in `show`.
        #[arg(long)]
        all: bool,
    },
    /// How a flow behaves over many runs, task by task: how often each one
    /// fails or has its output rejected, how long it takes and what it costs.
    /// Runs that have not ended and replays are left out.
    Stats {
        flow: String,
        /// Only runs created in this time, such as `6h`, `30d` or `4w`.
        #[arg(long, value_parser = parse_age)]
        since: Option<Duration>,
        /// Project of the flow, when several have one with that name.
        #[arg(long)]
        project: Option<String>,
    },
    /// Follow a run live until it ends. Without a run, the newest one. It
    /// exits with an error when the run fails or is cancelled.
    Watch {
        /// Run id or a unique prefix of it.
        run: Option<String>,
    },
    /// One task: its full history, attempts, steps, verdicts and output.
    Task {
        /// `<run>/<task>`; the run may be a unique prefix.
        target: String,
    },
    /// What a task wrote to its log, attempt by attempt.
    Logs {
        /// `<run>/<task>`; the run may be a unique prefix.
        target: String,
        /// Only this attempt, counting from 1.
        #[arg(long)]
        attempt: Option<u32>,
        /// Keep printing new lines until the attempt, or the task, ends.
        #[arg(long, short)]
        follow: bool,
    },
    /// Destroy the key of a finished run, so its params, outputs, logs and
    /// reasons can never be read again. Its states, times and history stay,
    /// and the cache computes its outputs again. There is no undo, so it
    /// takes the full run id.
    Shred {
        /// The full id of the run.
        run: String,
    },
    /// Delete finished runs older than an age, with their history, their
    /// outputs and the cache entries that point at them. Running, paused and
    /// waiting runs stay.
    Prune {
        /// Such as `30d`, `12h` or `2w`.
        #[arg(long, value_parser = parse_age)]
        older_than: Duration,
        /// Only print what would be deleted.
        #[arg(long)]
        dry_run: bool,
    },
    /// Start no new task in a run; running tasks finish.
    Pause {
        run: String,
        /// Also stop running tasks; they return to pending.
        #[arg(long)]
        hard: bool,
    },
    /// Continue a paused run.
    Resume { run: String },
    /// Cancel a whole run (`<run>`) or one task (`<run>/<task>`).
    Cancel {
        target: String,
        /// With a task: also cancel every task that depends on it.
        #[arg(long)]
        downstream: bool,
    },
    /// Run a failed or cancelled task again, with the tasks skipped because
    /// of it. A finished run reopens and the daemon continues it.
    Retry {
        /// `<run>/<task>`; the run may be a unique prefix.
        target: String,
    },
    /// Run a finished run again as a new one, with the answers its steps
    /// recorded, so that no call is made. The daemon that has the flow
    /// executes it. The first call without an answer stops it.
    Replay {
        /// Run id or a unique prefix of it.
        run: String,
        /// Run only this task and those that depend on it, and keep how the
        /// others ended.
        #[arg(long, value_name = "TASK")]
        from: Option<String>,
        /// Make the calls that have no recorded answer.
        #[arg(long)]
        live: bool,
    },
    /// Accept the output of a waiting task, which makes it verified, and let
    /// the run go on.
    Approve {
        /// `<run>/<task>`; the run may be a unique prefix.
        target: String,
    },
    /// Turn down the output of a waiting task. The reject policy of the task
    /// decides what happens, and under repair the reason is its feedback.
    Reject {
        /// `<run>/<task>`; the run may be a unique prefix.
        target: String,
        /// What is wrong with the output.
        #[arg(long)]
        reason: String,
    },
    /// Check that the history of a run is as it was written, by walking its
    /// hash chain again. It exits with an error and names the first
    /// transition that does not match when someone changed the store.
    Verify {
        /// Run id or a unique prefix of it.
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        run: Option<String>,
        /// Check every run in the store.
        #[arg(long)]
        all: bool,
    },
    /// Where the master key that encrypts the store is kept. Its
    /// subcommands back it up, restore it and replace it.
    Key {
        #[command(subcommand)]
        action: Option<KeyAction>,
    },
    /// Register a project, so that the supervisor starts it: the command that
    /// serves its flows, run in its folder. Registering again replaces it.
    Register {
        /// Project name. By default the one in `pyproject.toml` or
        /// `Cargo.toml`, or the name of the folder.
        #[arg(long)]
        name: Option<String>,
        /// Folder of the project. By default the current one.
        #[arg(long)]
        folder: Option<PathBuf>,
        /// The command, after `--`, such as `-- uv run python flows.py`.
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Stop supervising a project. Its runs stay in the store.
    Unregister { name: String },
    /// Registered projects, whether their process is running and when each
    /// runs a schedule next.
    Ps,
    /// Start every registered project and keep it running. This is what the
    /// service runs, and it can also run in a terminal.
    Supervise,
    /// Run the flows of a folder of TOML manifests on their schedules, until
    /// Ctrl-C or SIGTERM. Each manifest is a flow made of commands.
    Serve {
        /// The folder with the manifests, one `*.toml` file per flow.
        folder: PathBuf,
        /// How many runs execute at the same time, all flows together.
        #[arg(long)]
        max_runs: Option<usize>,
        /// Serve metrics for Prometheus at this port of this machine, or at an
        /// address such as `0.0.0.0:9464` for others to reach them.
        #[arg(long, value_name = "[ADDRESS:]PORT", value_parser = parse_address)]
        metrics: Option<SocketAddr>,
    },
    /// Run the supervisor as a service of this user, at login and always.
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },
    /// Print the completion script for a shell. It needs no store.
    Completions { shell: clap_complete::Shell },
    /// Run a program as a `process` task, with its input as JSON on stdin
    /// and its output as JSON on stdout. vetflow starts it, not a person.
    Shim {
        /// Send the program's stdout to the log like its stderr, and give
        /// the task no output.
        #[arg(long)]
        log_stdout: bool,
        /// The program and its arguments, after `--`.
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
}

#[derive(Subcommand)]
enum ServiceAction {
    /// Install and start the service: a systemd user unit on Linux, a launchd
    /// agent on macOS. It uses the store and the PATH of this shell.
    Install {
        /// Print the service file and the commands instead of running them.
        #[arg(long)]
        dry_run: bool,
    },
    /// Stop the service and remove it. Registered projects stay.
    Uninstall {
        /// Print the commands instead of running them.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum KeyAction {
    /// Write the master key to a new file readable only by you. Without it,
    /// a lost key means the content of the store is lost.
    Backup { file: PathBuf },
    /// Put back a master key from a backup, after checking it opens this
    /// store.
    Restore { file: PathBuf },
    /// Replace the master key with a new one. The data is not touched, and
    /// earlier backups stop working.
    Rotate,
}

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

/// Runs the command with `args` and returns the exit code, after printing any
/// help, version or usage error.
pub fn main_with_args<I, T>(args: I) -> u8
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(err) => {
            // `--help` and `--version` also arrive here, with exit code 0.
            // If even printing fails there is nowhere left to report it.
            let _ = err.print();
            return u8::try_from(err.exit_code()).unwrap_or(2);
        }
    };
    match run(&cli) {
        Ok(()) => 0,
        Err(err) => {
            eprintln!("error: {err}");
            1
        }
    }
}

fn run(cli: &Cli) -> Result {
    if let Command::Completions { shell } = &cli.command {
        let mut stdout = std::io::stdout();
        clap_complete::generate(*shell, &mut Cli::command(), "vetflow", &mut stdout);
        return Ok(());
    }
    if let Command::Shim {
        log_stdout,
        command,
    } = &cli.command
    {
        return shim::shim(command, *log_stdout);
    }
    let path = match &cli.store {
        Some(path) => path.clone(),
        None => vetflow_core::default_store()?,
    };
    // These come before opening the store. Registering and supervising create it
    // when it is missing, and the service only needs its path.
    match &cli.command {
        Command::Register {
            name,
            folder,
            command,
        } => {
            let store = Store::open(&path)?;
            return projects::register(
                &store,
                name.as_deref(),
                folder.as_deref(),
                command,
                cli.json,
            );
        }
        Command::Supervise => return supervise::supervise(&path),
        Command::Serve {
            folder,
            max_runs,
            metrics,
        } => return serve::serve(&path, folder, *max_runs, *metrics),
        Command::Service { action } => {
            return match action {
                ServiceAction::Install { dry_run } => service::install(&path, *dry_run),
                ServiceAction::Uninstall { dry_run } => service::uninstall(*dry_run),
            };
        }
        _ => {}
    }
    let mut store = open(&path)?;
    match &cli.command {
        Command::Runs {
            project,
            flow,
            state,
            since,
            limit,
        } => {
            mention_older_stores(cli)?;
            let filter = RunFilter {
                project: project.as_deref(),
                flow: flow.as_deref(),
                state: *state,
                since: since.map(ago),
            };
            runs(&store, filter, *limit, cli.json)
        }
        Command::Run {
            flow,
            project,
            param,
            params,
            alongside,
            wait,
        } => {
            let params = run::params(params.as_deref(), param)?;
            let project = run::project_of(&store, flow, project.as_deref())?;
            run::start(
                &mut store,
                &project,
                flow,
                &params.into(),
                *alongside,
                *wait,
                cli.json,
            )
        }
        Command::Backfill {
            flow,
            from,
            to,
            every,
            tz,
            parallel,
            force,
            project,
            param,
            params,
        } => {
            let mut backfill = Backfill::new(from, to, every)?
                .time_zone(tz)?
                .params(run::params(params.as_deref(), param)?);
            if *force {
                backfill = backfill.force();
            }
            let project = run::project_of(&store, flow, project.as_deref())?;
            backfill::backfill(&mut store, &project, flow, &backfill, *parallel, cli.json)
        }
        Command::Event {
            name,
            data,
            key,
            project,
        } => event::send(
            &mut store,
            name,
            project.as_deref(),
            key.as_deref(),
            data.as_deref(),
            cli.json,
        ),
        Command::Flows => run::flows(&store, cli.json),
        Command::Schedules { restart, project } => {
            run::schedules(&store, restart.as_deref(), project.as_deref(), cli.json)
        }
        Command::Timeline { run, all } => timeline::timeline(&store, run, *all, cli.json),
        Command::Stats {
            flow,
            since,
            project,
        } => {
            let since = since.map(ago);
            stats::stats(&store, flow, project.as_deref(), since, cli.json)
        }
        Command::Show { run, all } => show(&store, run, *all, cli.json),
        // Clap takes either a run or --all, so no run means every run.
        Command::Key { action } => match action {
            None => key::status(&store, cli.json),
            Some(KeyAction::Backup { file }) => key::backup(&store, file, cli.json),
            Some(KeyAction::Restore { file }) => key::restore(&mut store, file, cli.json),
            Some(KeyAction::Rotate) => key::rotate(&mut store, cli.json),
        },
        Command::Verify { run, .. } => verify::verify(&store, run.as_deref(), cli.json),
        Command::Prune {
            older_than,
            dry_run,
        } => prune(&mut store, *older_than, *dry_run, cli.json),
        Command::Shred { run } => shred(&mut store, run, cli.json),
        Command::Watch { run } => watch::watch(&store, run.as_deref(), cli.json),
        Command::Task { target } => task(&store, target, cli.json),
        Command::Logs {
            target,
            attempt,
            follow,
        } => logs::logs(&store, target, *attempt, *follow, cli.json),
        Command::Pause { run, hard } => {
            let action = if *hard {
                Control::PauseHard
            } else {
                Control::Pause
            };
            control::request(&mut store, run, None, action, None, cli.json)
        }
        Command::Resume { run } => {
            control::request(&mut store, run, None, Control::Resume, None, cli.json)
        }
        Command::Cancel { target, downstream } => {
            let (run, task) = match target.split_once('/') {
                Some((run, task)) => (run, Some(task)),
                None if *downstream => return Err("--downstream needs <run>/<task>".into()),
                None => (target.as_str(), None),
            };
            let action = if *downstream {
                Control::CancelDownstream
            } else {
                Control::Cancel
            };
            control::request(&mut store, run, task, action, None, cli.json)
        }
        Command::Retry { target } => {
            let (run, task) = run_and_task(target)?;
            control::request(&mut store, run, Some(task), Control::Retry, None, cli.json)
        }
        Command::Replay { run, from, live } => {
            replay(&mut store, run, from.as_deref(), *live, cli.json)
        }
        Command::Approve { target } => {
            let (run, task) = run_and_task(target)?;
            control::request(
                &mut store,
                run,
                Some(task),
                Control::Approve,
                None,
                cli.json,
            )
        }
        Command::Reject { target, reason } => {
            let (run, task) = run_and_task(target)?;
            let reason = Some(reason.as_str());
            control::request(
                &mut store,
                run,
                Some(task),
                Control::Reject,
                reason,
                cli.json,
            )
        }
        Command::Register { .. }
        | Command::Supervise
        | Command::Serve { .. }
        | Command::Service { .. }
        | Command::Completions { .. }
        | Command::Shim { .. } => {
            unreachable!("handled before opening the store")
        }
        Command::Unregister { name } => projects::unregister(&store, name, cli.json),
        Command::Ps => {
            mention_older_stores(cli)?;
            projects::ps(&store, cli.json)
        }
    }
}

/// Mentions default stores of an older format, so their runs do not look lost
/// after an upgrade.
fn mention_older_stores(cli: &Cli) -> Result {
    if cli.store.is_some() {
        return Ok(());
    }
    for older in vetflow_core::older_default_stores()? {
        eprintln!(
            "an older vetflow keeps its runs in {}, read it with the vetflow that wrote it",
            older.display()
        );
    }
    Ok(())
}

/// Opening a missing path would create an empty store, so it is an error here.
fn open(path: &Path) -> Result<Store> {
    if path.is_dir() {
        return Err(format!(
            "store is a folder, not a file: {} (set --store or VETFLOW_STORE to the store file)",
            path.display()
        )
        .into());
    }
    if !path.is_file() {
        return Err(format!(
            "store not found: {} (set --store or VETFLOW_STORE)",
            path.display()
        )
        .into());
    }
    Ok(Store::open(path)?)
}

fn prune(store: &mut Store, older_than: Duration, dry_run: bool, json: bool) -> Result {
    let pruned = store.prune(ago(older_than), dry_run)?;
    if json {
        let report = serde_json::json!({
            "runs": pruned.runs,
            "outputs": pruned.blobs,
            "events": pruned.events,
            "dry_run": dry_run,
        });
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        let verb = if dry_run { "would delete" } else { "deleted" };
        let runs = plural(pruned.runs, "run", "runs");
        let outputs = plural(pruned.blobs, "stored output", "stored outputs");
        let events = plural(pruned.events, "event", "events");
        println!("{verb} {runs}, {outputs} and {events}");
    }
    Ok(())
}

fn shred(store: &mut Store, run: &str, json: bool) -> Result {
    let run_id = store.resolve_run(run)?;
    if run_id != run.to_ascii_uppercase() {
        return Err(format!("give the full run id to shred it, such as {run_id}").into());
    }
    let shredded = store.shred(&run_id)?;
    if json {
        let out = serde_json::json!({ "run": run_id, "shredded_now": shredded });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else if shredded {
        println!("shredded run {run_id}, its content cannot be read any more");
    } else {
        println!("run {run_id} was shredded already");
    }
    Ok(())
}

/// Why the content of a run is not shown, or `None` when it can be read.
fn unreadable(content: &Content) -> Option<String> {
    match content {
        Content::Readable => None,
        Content::Shredded => Some("the content of this run was shredded".into()),
        Content::NoKey(why) => Some(format!(
            "the content of this run is encrypted and cannot be read here: {why}"
        )),
    }
}

/// `1 run`, `2 runs`.
fn plural(count: usize, one: &str, many: &str) -> String {
    let word = if count == 1 { one } else { many };
    format!("{count} {word}")
}

fn runs(store: &Store, filter: RunFilter<'_>, limit: u32, json: bool) -> Result {
    let runs = store.runs(limit, filter)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&runs)?);
        return Ok(());
    }
    let rows: Vec<Vec<String>> = runs
        .iter()
        .map(|r| {
            vec![
                r.id.clone(),
                r.project.clone(),
                r.flow.clone(),
                view::run_state(r.state.map(|s| s.to_string()), r.tolerated_failures),
                output::time(r.created_at),
            ]
        })
        .collect();
    print!(
        "{}",
        output::table(&["RUN", "PROJECT", "FLOW", "STATE", "STARTED"], &rows)
    );
    Ok(())
}

fn replay(store: &mut Store, run: &str, from: Option<&str>, live: bool, json: bool) -> Result {
    let run_id = store.resolve_run(run)?;
    let mut how = Replay::new();
    if let Some(task) = from {
        how = how.from(task);
    }
    if live {
        how = how.live();
    }
    let id = store.replay(&run_id, &how)?;
    if json {
        let info = store.run_info(&id)?;
        let out = serde_json::json!({ "id": id, "replay": info.replay });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        println!(
            "run {id} replays {run_id}. A daemon that has the flow executes it, and `vetflow watch {id}` follows it"
        );
    }
    Ok(())
}

/// Which run a replay takes its answers from.
fn replay_note(replay: &ReplayInfo) -> String {
    let mut note = format!("replays run {}", replay.run);
    if let Some(task) = &replay.from {
        note += &format!(" from `{task}`");
    }
    if replay.live {
        note += " and makes the calls it has no answer for";
    }
    note
}

fn show(store: &Store, run: &str, all: bool, json: bool) -> Result {
    let run_id = store.resolve_run(run)?;
    let info = store.run_info(&run_id)?;
    let content = store.content(&run_id)?;
    let params = match content {
        Content::Readable => Some(store.params(&run_id)?),
        _ => None,
    };
    let history = store.history(&run_id)?;
    let now = now_ms();
    let run_row = view::run(&history, now);
    let tasks = view::tasks(&history, now);
    let verdicts = store.verdicts(&run_id)?;
    let step_usage = store.step_usage(&run_id)?;
    let mut budgets = store.budgets(&run_id)?;
    let pool_waits = store.pool_waits(&run_id)?;
    if json {
        let out = serde_json::json!({
            "id": run_id, "project": info.project, "flow": info.flow, "params": params,
            "content": content, "replay": info.replay, "run": run_row, "tasks": tasks, "verdicts": verdicts,
            "step_usage": step_usage, "budgets": budgets, "pool_waits": pool_waits,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!(
        "{run_id}  {}  {}  {}  started {}  duration {}\n",
        info.project,
        info.flow,
        view::run_state(run_row.state, run_row.tolerated_failures),
        output::or_dash(run_row.started_at.map(output::time)),
        output::or_dash(run_row.duration_ms.map(output::duration)),
    );
    if let Some(replay) = &info.replay {
        println!("{}\n", replay_note(replay));
    }
    if let Some(why) = unreadable(&content) {
        println!("{why}\n");
    }
    let reasons: Vec<String> = tasks
        .iter()
        .filter(|t| match t.state.as_str() {
            "failed" | "cancelled" | "waiting" => true,
            // The instances of a skipped task all have the reason it has.
            "skipped" => t.instance_of.is_none(),
            _ => false,
        })
        .filter_map(|t| {
            let reason = t.reason.as_deref()?;
            Some(match reason.strip_prefix("waiting for ") {
                Some(what) => format!("{} waits for {what}", t.task),
                None => format!("{} {}: {reason}", t.task, t.state),
            })
        })
        .collect();
    let rejections: Vec<String> = verdicts
        .iter()
        .filter(|v| !v.passed)
        .map(|v| {
            format!(
                "{} attempt {} rejected by {}: {}",
                v.task,
                v.attempt,
                v.verifier,
                output::or_dash(v.feedback.clone()),
            )
        })
        .collect();
    let counts: Vec<String> = tasks
        .iter()
        .filter_map(|t| {
            let count = t.instances?;
            Some(format!(
                "{} has {}, {} succeeded",
                t.task,
                plural(count.total, "instance", "instances"),
                count.succeeded
            ))
        })
        .collect();
    let every_task = tasks.len();
    let tasks = if all { tasks } else { view::fold(tasks) };
    let hidden = every_task - tasks.len();
    budgets.retain(|budget| {
        let listed = |task: &String| tasks.iter().any(|t| t.task == *task);
        budget.task.as_ref().is_none_or(listed)
    });
    let any_cached = tasks.iter().any(|t| t.cached);
    let mut headers = vec!["TASK", "STATE", "PREV", "ATTEMPT", "STARTED", "DURATION"];
    if any_cached {
        headers.push("CACHE");
    }
    let any_labels = tasks.iter().any(|t| !t.labels.is_empty());
    if any_labels {
        headers.push("LABELS");
    }
    if !step_usage.is_empty() {
        headers.extend(["TOKENS", "COST"]);
    }
    let rows: Vec<Vec<String>> = tasks
        .into_iter()
        .map(|t| {
            let used = step_usage.get(t.task.as_str());
            let mut row = vec![
                t.task,
                t.state,
                output::or_dash(t.previous),
                t.attempt.to_string(),
                output::or_dash(t.started_at.map(output::time)),
                output::or_dash(t.attempt_ms.map(output::duration)),
            ];
            if any_cached {
                row.push(output::or_dash(t.cached.then(|| "hit".to_owned())));
            }
            if any_labels {
                let labels = t.labels.join(", ");
                row.push(output::or_dash((!labels.is_empty()).then_some(labels)));
            }
            if !step_usage.is_empty() {
                row.push(output::or_dash(used.map(|u| view::tokens(u).to_string())));
                row.push(output::or_dash(used.and_then(|u| u.cost).map(output::cost)));
            }
            row
        })
        .collect();
    print!("{}", output::table(&headers, &rows));
    if !counts.is_empty() {
        println!("\n{}", counts.join("\n"));
    }
    if hidden > 0 {
        println!(
            "{hidden} that succeeded or have not started are not listed, `vetflow show {run_id} --all` lists them"
        );
    }
    for wait in &pool_waits {
        let waited = output::duration(now.saturating_sub(wait.since));
        println!(
            "\n{} has waited {waited} for its turn in the pool {}",
            wait.task, wait.pool
        );
    }
    if !step_usage.is_empty() {
        let tokens: u64 = step_usage.values().map(view::tokens).sum();
        let costs: Vec<f64> = step_usage.values().filter_map(|u| u.cost).collect();
        print!("\nthe calls to models used {tokens} tokens");
        if !costs.is_empty() {
            print!(" and cost {}", output::cost(costs.iter().sum()));
        }
        println!();
    }
    if !budgets.is_empty() {
        let rows: Vec<Vec<String>> = budgets.iter().flat_map(view::budget).collect();
        let table = output::table(&["BUDGET", "LIMIT", "USED", "LEFT"], &rows);
        print!("\n{table}");
    }
    for lines in [rejections, reasons] {
        if !lines.is_empty() {
            println!("\n{}", lines.join("\n"));
        }
    }
    Ok(())
}

fn task(store: &Store, target: &str, json: bool) -> Result {
    let (run, name) = target
        .split_once('/')
        .ok_or("expected <run>/<task>, for example 01JF3K8Q/summarize")?;
    let run_id = store.resolve_run(run)?;
    let history: Vec<_> = store
        .history(&run_id)?
        .into_iter()
        .filter(|e| e.task.as_deref() == Some(name))
        .collect();
    let row = view::tasks(&history, now_ms())
        .pop()
        .ok_or_else(|| format!("run {run_id} has no task `{name}`"))?;
    let content = store.content(&run_id)?;
    // Only what a task spawned is pending with content, the input it was given.
    let input = match history.iter().find(|e| e.state == "pending") {
        Some(HistoryEntry {
            output: Some(hash), ..
        }) if content == Content::Readable => Some(store.get_blob(&run_id, hash)?),
        _ => None,
    };
    let output = match history.iter().rev().find_map(|e| e.output.as_deref()) {
        Some(hash)
            if content == Content::Readable && (row.state == "done" || row.state == "verified") =>
        {
            Some(store.get_blob(&run_id, hash)?)
        }
        _ => None,
    };
    let verdicts: Vec<_> = store
        .verdicts(&run_id)?
        .into_iter()
        .filter(|v| v.task == name)
        .collect();
    let steps = store.steps(&run_id, name)?;
    if json {
        let out = serde_json::json!({
            "run": run_id,
            "task": row,
            "history": history,
            "steps": steps,
            "verdicts": verdicts,
            "input": input,
            "output": output,
            "content": content,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!(
        "{run_id}/{name}  {}  attempt {}  took {}  total {}\n",
        row.state,
        row.attempt,
        output::or_dash(row.attempt_ms.map(output::duration)),
        output::or_dash(row.duration_ms.map(output::duration)),
    );
    if !row.labels.is_empty() {
        println!("labelled {}\n", row.labels.join(", "));
    }
    if let Some(why) = unreadable(&content) {
        println!("{why}\n");
    }
    let rows: Vec<Vec<String>> = history
        .into_iter()
        .map(|e| {
            vec![
                output::time(e.at),
                e.attempt.to_string(),
                e.state,
                e.actor,
                e.reason.unwrap_or_default(),
            ]
        })
        .collect();
    print!(
        "{}",
        output::table(&["AT", "ATTEMPT", "STATE", "ACTOR", "REASON"], &rows)
    );
    if !steps.is_empty() {
        println!("\nsteps\n{}", steps_table(steps).trim_end());
    }
    if !verdicts.is_empty() {
        let rows: Vec<Vec<String>> = verdicts
            .into_iter()
            .map(|v| {
                vec![
                    output::time(v.at),
                    v.attempt.to_string(),
                    v.verifier,
                    if v.passed { "passed" } else { "rejected" }.to_string(),
                    v.feedback.unwrap_or_default(),
                ]
            })
            .collect();
        println!(
            "
verdicts"
        );
        print!(
            "{}",
            output::table(&["AT", "ATTEMPT", "VERIFIER", "VERDICT", "FEEDBACK"], &rows)
        );
    }
    if let Some(value) = input {
        println!("\nspawned with\n{}", serde_json::to_string_pretty(&value)?);
    }
    if let Some(value) = output {
        println!("\noutput\n{}", serde_json::to_string_pretty(&value)?);
    }
    Ok(())
}

/// The calls a task made, with what they used when any step recorded it.
fn steps_table(steps: Vec<StepEntry>) -> String {
    let any_usage = steps.iter().any(|s| s.usage.is_some());
    let mut headers = vec!["AT", "ATTEMPT", "STEP", "TOOK"];
    if any_usage {
        headers.extend(["TOKENS", "COST"]);
    }
    headers.push("RESULT");
    let rows: Vec<Vec<String>> = steps
        .into_iter()
        .map(|s| {
            let mut row = vec![
                output::time(s.started_at),
                s.attempt.to_string(),
                s.step,
                output::duration(s.took_ms),
            ];
            if any_usage {
                row.push(output::or_dash(
                    s.usage.map(|u| view::tokens(&u).to_string()),
                ));
                row.push(output::or_dash(
                    s.usage.and_then(|u| u.cost).map(output::cost),
                ));
            }
            row.push(match (s.failed, s.error) {
                (false, _) => "stored".to_owned(),
                (true, Some(error)) => format!("failed, {error}"),
                (true, None) => "failed".to_owned(),
            });
            row
        })
        .collect();
    output::table(&headers, &rows)
}

/// The command that starts this same `vetflow`, which is `python -m vetflow`
/// from the Python package.
fn this_vetflow() -> Result<Vec<String>> {
    Ok(match std::env::var("VETFLOW_PYTHON") {
        Ok(python) if !python.is_empty() => vec![python, "-m".into(), "vetflow".into()],
        _ => vec![std::env::current_exe()?.to_string_lossy().into_owned()],
    })
}

fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// Splits `<run>/<task>`.
fn run_and_task(target: &str) -> std::result::Result<(&str, &str), &'static str> {
    target
        .split_once('/')
        .ok_or("expected <run>/<task>, for example 01JF3K8Q/summarize")
}

fn parse_state(text: &str) -> std::result::Result<RunState, String> {
    text.parse().map_err(|_| {
        format!("unknown state `{text}`, expected running, paused, waiting, succeeded, failed or cancelled")
    })
}

/// Reads an address with its port, on this machine when it is only a port.
fn parse_address(text: &str) -> std::result::Result<SocketAddr, String> {
    if let Ok(port) = text.parse::<u16>() {
        return Ok(SocketAddr::from(([127, 0, 0, 1], port)));
    }
    text.parse()
        .map_err(|_| format!("`{text}` is not a port or an address such as 127.0.0.1:9464"))
}

/// Reads an age such as `45s`, `30m`, `6h`, `2d` or `1w`.
fn parse_age(text: &str) -> std::result::Result<Duration, String> {
    let invalid = || format!("`{text}` is not an age, write it like 30m, 6h, 2d or 1w");
    let unit_at = text
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(invalid)?;
    let (number, unit) = text.split_at(unit_at);
    let number: u64 = number.parse().map_err(|_| invalid())?;
    let seconds = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        "d" => 24 * 60 * 60,
        "w" => 7 * 24 * 60 * 60,
        _ => return Err(invalid()),
    };
    let seconds = number.checked_mul(seconds).ok_or_else(invalid)?;
    Ok(Duration::from_secs(seconds))
}

/// The time `age` ago, in Unix milliseconds.
fn ago(age: Duration) -> i64 {
    let age = i64::try_from(age.as_millis()).unwrap_or(i64::MAX);
    jiff::Timestamp::now().as_millisecond().saturating_sub(age)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ages_take_a_number_and_a_unit() {
        assert_eq!(parse_age("45s"), Ok(Duration::from_secs(45)));
        assert_eq!(parse_age("30m"), Ok(Duration::from_secs(30 * 60)));
        assert_eq!(parse_age("6h"), Ok(Duration::from_secs(6 * 3600)));
        assert_eq!(parse_age("2d"), Ok(Duration::from_secs(2 * 86400)));
        assert_eq!(parse_age("1w"), Ok(Duration::from_secs(7 * 86400)));
        for bad in [
            "",
            "2",
            "d",
            "2 d",
            "2days",
            "-1d",
            "1.5h",
            "99999999999999999999w",
        ] {
            assert!(parse_age(bad).is_err(), "{bad:?} was accepted");
        }
    }

    #[test]
    fn an_unknown_state_lists_the_valid_ones() {
        assert_eq!(parse_state("failed"), Ok(RunState::Failed));
        let err = parse_state("broken").unwrap_err();
        assert!(
            err.contains("`broken`") && err.contains("succeeded"),
            "{err}"
        );
    }

    #[test]
    fn a_port_alone_is_only_for_this_machine() {
        assert_eq!(parse_address("9464").unwrap().to_string(), "127.0.0.1:9464");
        let open = "0.0.0.0:9464";
        assert_eq!(parse_address(open).unwrap().to_string(), open);
        assert!(parse_address("localhost").is_err());
    }
}
