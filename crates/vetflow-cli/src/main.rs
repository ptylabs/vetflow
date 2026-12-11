//! `vetflow`: inspect and control runs stored in a vetflow store.

mod output;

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
