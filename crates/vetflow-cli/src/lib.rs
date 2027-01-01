//! The `vetflow` command, kept in a library so the Python package runs it too.

mod backfill;
mod control;
mod event;
mod graph;
mod key;
mod logs;
mod manifest;
mod output;
mod projects;
mod pull;
mod remote;
mod run;
mod serve;
mod service;
mod shim;
mod stats;
mod status;
mod supervise;
mod task;
mod timeline;
mod top;
mod verify;
mod view;
mod watch;
mod web;
mod workers;

use std::error::Error;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::control::Order;
use clap::{CommandFactory, Parser, Subcommand};
use vetflow_core::remote::Known;
use vetflow_core::{
    Backfill, Collector, Content, Pulled, Replay, ReplayInfo, RunFilter, RunState, SignedRequest,
    Store,
};

#[derive(Parser)]
#[command(name = "vetflow", version, about = "Inspect and control vetflow runs")]
struct Cli {
    /// Store file, or the address of one in Postgres, such as
    /// `postgres://db.example.com/runs`. Without it, `VETFLOW_STORE` or the store
    /// every vetflow program on this machine uses by default, in the user's data
    /// folder.
    #[arg(long, global = true)]
    store: Option<PathBuf>,
    /// Print JSON instead of tables.
    #[arg(long, global = true)]
    json: bool,
    /// Do it on the store of another machine, one that `vetflow remote add`
    /// remembers. See `vetflow remote`.
    #[arg(long, global = true, value_name = "NAME", conflicts_with = "store")]
    host: Option<String>,
    /// Leave out what is encrypted, for someone who may not see it.
    #[arg(long, global = true, hide = true)]
    metadata_only: bool,
    /// Print what there is to sign for a control command, and ask for nothing.
    #[arg(long, global = true, hide = true)]
    draft: bool,
    /// The same as somebody signed it, which is what is asked for then.
    #[arg(long, global = true, hide = true, value_parser = control::parse_signed)]
    signed: Option<SignedRequest>,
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
    /// The machines that run tasks for the daemons of this store, with what each one
    /// is running.
    Workers {
        /// Give this worker no more tasks, to turn it off once it has finished those
        /// it has.
        #[arg(long, value_name = "NAME", conflicts_with = "give_back")]
        retire: Option<String>,
        /// Give tasks again to a worker that was retired.
        #[arg(long = "return", value_name = "NAME", id = "give_back")]
        give_back: Option<String>,
    },
    /// How every flow is doing, with those that need attention first: what failed,
    /// waits, is late or was left halfway.
    Status {
        /// Count the runs created in this time, such as `12h` or `7d`, instead of
        /// those of today.
        #[arg(long, value_parser = parse_age)]
        since: Option<Duration>,
    },
    /// List runs, newest first.
    Runs {
        /// Only runs of this project.
        #[arg(long)]
        project: Option<String>,
        /// Only runs of flows with this name.
        #[arg(long)]
        flow: Option<String>,
        /// Only runs in this state: running, paused, waiting, stuck,
        /// succeeded, failed or cancelled.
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
    /// Go through the runs and their tasks on the whole terminal, and pause,
    /// cancel, retry, approve or reject them with a key.
    Top,
    /// Show the runs, their tasks and what happened in them on a web page that
    /// only this machine can open. It only reads.
    Ui {
        /// Port to listen on, or 0 for any that is free.
        #[arg(long, default_value_t = 8400)]
        port: u16,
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
    /// Send a run as a trace to the OpenTelemetry collector that
    /// `OTEL_EXPORTER_OTLP_ENDPOINT` names, such as one from before it was set.
    Export {
        /// Run id or a unique prefix of it.
        run: String,
    },
    /// Bring a finished run from another machine, the one that `--host` names, with
    /// its history, params, outputs, logs and steps. It can be read, verified and
    /// replayed here. It never goes on, and no schedule or number counts it.
    Pull {
        /// Run id or a unique prefix of it.
        run: String,
    },
    /// Write a finished run to stdout for the owner of a key, and nobody else can
    /// read it. It is for machines that cannot reach each other.
    Pack {
        /// Run id or a unique prefix of it.
        run: String,
        /// The key that `vetflow remote` prints on their machine, or the name that
        /// `vetflow remote allow` gave it.
        #[arg(long = "for", value_name = "KEY")]
        to: String,
    },
    /// Take a run that `vetflow pack` wrote for you, as `pull` does.
    Unpack { file: PathBuf },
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
    /// Continue a paused run, or try again with a stuck one.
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
    /// Your key and the machines you know. Its subcommands let others use the
    /// store of this machine, and remember the ones that `--host` reaches.
    Remote {
        #[command(subcommand)]
        action: Option<remote::RemoteAction>,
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

/// As much as a main thread has on Linux.
const STACK: usize = 8 * 1024 * 1024;

/// Runs the command with `args` and returns the exit code, after printing any
/// help, version or usage error.
pub fn main_with_args<I, T>(args: I) -> u8
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let args: Vec<OsString> = args.into_iter().map(Into::into).collect();
    // The main thread of a program has 1 MB of stack on Windows, and describing this
    // many commands takes more than that in a build without optimisations.
    let thread = std::thread::Builder::new().stack_size(STACK);
    match thread
        .spawn(move || main_with_room(&args))
        .map(JoinHandle::join)
    {
        Ok(Ok(code)) => code,
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(err) => {
            eprintln!("error: cannot start: {err}");
            1
        }
    }
}

fn main_with_room(args: &[OsString]) -> u8 {
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(err) => {
            // `--help` and `--version` also arrive here, with exit code 0.
            // If even printing fails there is nowhere left to report it.
            let _ = err.print();
            return u8::try_from(err.exit_code()).unwrap_or(2);
        }
    };
    let ended = match &cli.host {
        // It asks the other machine, and then writes to the store of this one.
        Some(_) if matches!(cli.command, Command::Pull { .. }) => run(&cli).map(|()| 0),
        Some(host) => remote::call(host, &cli, args),
        None => run(&cli).map(|()| 0),
    };
    match ended {
        Ok(code) => code,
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
        Command::Pull { run } => {
            let host = cli.host.as_deref().ok_or(
                "say which machine has it with --host, or take it from a file with `vetflow unpack`",
            )?;
            return pull::pull(&path, host, run, cli.json);
        }
        Command::Unpack { file } => return pull::unpack(&path, file, cli.json),
        Command::Remote { action } => return remote::remote(&path, action.as_ref(), cli.json),
        Command::Service { action } => {
            return match action {
                ServiceAction::Install { dry_run } => service::install(&path, *dry_run),
                ServiceAction::Uninstall { dry_run } => service::uninstall(*dry_run),
            };
        }
        _ => {}
    }
    let mut store = open(&path)?;
    if cli.metadata_only {
        store = store.without_key();
    }
    if let Some(order) = Order::of(&cli.command)? {
        return match &cli.signed {
            _ if cli.draft => control::draft(&store, &order),
            Some(signed) => control::send(&mut store, &order, signed, cli.json),
            None => control::request(&mut store, &order, cli.json),
        };
    }
    match &cli.command {
        Command::Runs {
            project,
            flow,
            state,
            since,
            limit,
        } => {
            mention_older_stores(cli)?;
            let filter = RunFilter::default()
                .project(project.as_deref())
                .flow(flow.as_deref())
                .state(*state)
                .since(since.map(ago));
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
        Command::Status { since } => {
            mention_older_stores(cli)?;
            status::status(&store, since.map(ago), cli.json)
        }
        Command::Flows => run::flows(&store, cli.json),
        Command::Schedules { restart, project } => {
            run::schedules(&store, restart.as_deref(), project.as_deref(), cli.json)
        }
        Command::Workers { retire, give_back } => match (retire, give_back) {
            (Some(name), _) => workers::retire(&store, name, cli.json),
            (None, Some(name)) => workers::give_back(&store, name, cli.json),
            (None, None) => workers::list(&store, cli.json),
        },
        Command::Pack { run, to } => pull::pack(&store, run, to),
        Command::Export { run } => export(&store, run, cli.json),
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
        Command::Top => top::top(store),
        Command::Ui { port } => web::serve(store, *port),
        Command::Watch { run } => watch::watch(&store, run.as_deref(), cli.json),
        Command::Task { target } => task::task(&store, target, cli.json),
        Command::Logs {
            target,
            attempt,
            follow,
        } => logs::logs(&store, target, *attempt, *follow, cli.json),
        Command::Replay { run, from, live } => {
            replay(&mut store, run, from.as_deref(), *live, cli.json)
        }
        Command::Pause { .. }
        | Command::Resume { .. }
        | Command::Cancel { .. }
        | Command::Retry { .. }
        | Command::Approve { .. }
        | Command::Reject { .. } => unreachable!("handled as an order"),
        Command::Register { .. }
        | Command::Supervise
        | Command::Serve { .. }
        | Command::Service { .. }
        | Command::Remote { .. }
        | Command::Pull { .. }
        | Command::Unpack { .. }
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
    if vetflow_core::is_server(path) {
        return Ok(Store::open(path)?);
    }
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

/// Sends a run to the collector of the environment, whatever state it is in.
fn export(store: &Store, run: &str, json: bool) -> Result {
    let run_id = store.resolve_run(run)?;
    let collector = Collector::from_env()?.ok_or(
        "no collector to send it to, set OTEL_EXPORTER_OTLP_ENDPOINT to its address, \
         such as http://localhost:4318",
    )?;
    let spans = collector.export(store, &run_id)?;
    if json {
        println!("{}", serde_json::json!({ "run": run_id, "spans": spans }));
    } else {
        println!("sent {run_id} with {spans} spans");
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
        let copies = store.copies(&run_id)?.len();
        if copies > 0 {
            let copies = plural(copies, "copy", "copies");
            println!("{copies} of it went to another machine, and stay as they are there");
        }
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
        _ => Some("the content of this run cannot be read".into()),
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
    let mut headers = vec!["RUN", "PROJECT", "FLOW", "STATE", "STARTED"];
    let any_pulled = runs.iter().any(|r| r.pulled.is_some());
    if any_pulled {
        headers.push("PULLED FROM");
    }
    let known = Known::read()?;
    let rows: Vec<Vec<String>> = runs
        .iter()
        .map(|r| {
            let mut row = vec![
                r.id.clone(),
                r.project.clone(),
                r.flow.clone(),
                view::run_state(r.state.map(|s| s.to_string()), r.tolerated_failures),
                output::time(r.created_at),
            ];
            if any_pulled {
                let from = r.pulled.as_ref().map(|p| pull::origin(p, &known));
                row.push(output::or_dash(from));
            }
            row
        })
        .collect();
    print!("{}", output::table(&headers, &rows));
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

/// Why a run is stuck, and what to do about it.
fn stuck_note(why: &str) -> String {
    format!(
        "nobody can go on with this run: {why}\n`vetflow resume` tries again, and `vetflow cancel` ends it"
    )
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

/// Why a task is in its state, such as `publish waits for approval by ana`.
fn told(task: &view::TaskRow) -> Option<String> {
    let reason = task.reason.as_deref()?;
    Some(match reason.strip_prefix("waiting for ") {
        Some(what) => format!("{} waits for {what}", task.task),
        None => format!("{} {}: {reason}", task.task, task.state),
    })
}

/// Where a run of another machine comes from.
fn pulled_note(pulled: &Pulled) -> Result<String> {
    let from = pull::origin(pulled, &Known::read()?);
    let at = output::time(pulled.at);
    Ok(format!(
        "ran on another machine, pulled from {from} on {at}"
    ))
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
    let worker_waits = store.worker_waits(&run_id)?;
    let asks = store.asks(&run_id)?;
    let copies = store.copies(&run_id)?;
    if json {
        let dependencies = store.dependencies(&run_id)?;
        let out = serde_json::json!({
            "id": run_id, "project": info.project, "flow": info.flow, "params": params,
            "content": content, "replay": info.replay, "run": run_row, "tasks": tasks, "verdicts": verdicts,
            "dependencies": dependencies,
            "step_usage": step_usage, "budgets": budgets, "pool_waits": pool_waits,
            "worker_waits": worker_waits, "asks": asks,
            "pulled": info.pulled, "copies": copies,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    let stuck_because = run_row.stuck_because;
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
    if let Some(pulled) = &info.pulled {
        println!("{}\n", pulled_note(pulled)?);
    }
    for copy in &copies {
        println!("{} took a copy on {}\n", copy.actor, output::time(copy.at));
    }
    if let Some(why) = &stuck_because {
        println!("{}\n", stuck_note(why));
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
        .filter_map(told)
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
    let (headers, rows) = view::task_table(tasks, &step_usage);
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
    for wait in &worker_waits {
        let waited = output::duration(now.saturating_sub(wait.since));
        println!("\n{} has waited {waited} for {}", wait.task, wait.needs);
    }
    for ask in asks.iter().filter(|ask| ask.next_at > now) {
        let left = output::duration(ask.next_at - now);
        println!("\n{} asks again in {left}", ask.task);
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
        format!("unknown state `{text}`, expected running, paused, waiting, stuck, succeeded, failed or cancelled")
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
