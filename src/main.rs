use std::path::PathBuf;

use clap::{Parser, Subcommand};
use xrpl_light_events::scan;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print the events in an xrpl-ingest log file. Needs no node and stores nothing.
    Scan {
        /// A `ledgers-*.jsonl` file.
        #[arg(long)]
        log: PathBuf,
        /// Account to print events for. Repeatable.
        #[arg(long = "account")]
        accounts: Vec<String>,
        /// Print only totals, for every account.
        #[arg(long, conflicts_with = "accounts")]
        all: bool,
    },
}

fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::Scan { log, accounts, all } => scan::run(&log, &accounts, all),
    }
}
