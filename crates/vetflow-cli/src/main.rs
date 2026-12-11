//! `vetflow`: inspect and control runs stored in a vetflow store.

mod output;
mod view;

use std::error::Error;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use vetflow_core::Store;

#[derive(Parser)]
#[command(name = "vetflow", version, about = "Inspect and control vetflow runs")]
struct Cli {
    /// Store file to read.
    #[arg(
        long,
        global = true,
        env = "VETFLOW_STORE",
        default_value = "vetflow.db"
    )]
    store: PathBuf,
    /// Print JSON instead of tables.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List runs, newest first.
    Runs {
        /// Only runs of this flow.
        #[arg(long)]
        flow: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
    /// Tasks of a run with their states and times.
    Show {
        /// Run id or a unique prefix of it.
        run: String,
    },
}

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(&cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(cli: &Cli) -> Result {
    let store = open(&cli.store)?;
    match &cli.command {
        Command::Runs { flow, limit } => runs(&store, flow.as_deref(), *limit, cli.json),
        Command::Show { run } => show(&store, run, cli.json),
    }
}

/// Opening a missing path would create an empty store; for inspection that
/// is always a mistake, so it is an error instead.
fn open(path: &Path) -> Result<Store> {
    if !path.is_file() {
        return Err(format!(
            "store not found: {} (set --store or VETFLOW_STORE)",
            path.display()
        )
        .into());
    }
    Ok(Store::open(path)?)
}

fn runs(store: &Store, flow: Option<&str>, limit: u32, json: bool) -> Result {
    let runs = store.runs(limit, flow)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&runs)?);
        return Ok(());
    }
    let rows: Vec<Vec<String>> = runs
        .iter()
        .map(|r| {
            vec![
                r.id.clone(),
                r.flow.clone(),
                output::or_dash(r.state.map(|s| s.to_string())),
                output::time(r.created_at),
            ]
        })
        .collect();
    print!(
        "{}",
        output::table(&["RUN", "FLOW", "STATE", "STARTED"], &rows)
    );
    Ok(())
}

fn show(store: &Store, run: &str, json: bool) -> Result {
    let run_id = store.resolve_run(run)?;
    let (flow, params) = store.run_info(&run_id)?;
    let history = store.history(&run_id)?;
    let now = now_ms();
    let run_row = view::run(&history, now);
    let tasks = view::tasks(&history, now);
    if json {
        let out = serde_json::json!({
            "id": run_id, "flow": flow, "params": params, "run": run_row, "tasks": tasks,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!(
        "{run_id}  {flow}  {}  started {}  duration {}\n",
        output::or_dash(run_row.state),
        output::or_dash(run_row.started_at.map(output::time)),
        output::or_dash(run_row.duration_ms.map(output::duration)),
    );
    let rows: Vec<Vec<String>> = tasks
        .into_iter()
        .map(|t| {
            vec![
                t.task,
                t.state,
                output::or_dash(t.previous),
                t.attempt.to_string(),
                output::or_dash(t.started_at.map(output::time)),
                output::or_dash(t.duration_ms.map(output::duration)),
            ]
        })
        .collect();
    print!(
        "{}",
        output::table(
            &["TASK", "STATE", "PREV", "ATTEMPT", "STARTED", "DURATION"],
            &rows
        )
    );
    Ok(())
}

fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}
