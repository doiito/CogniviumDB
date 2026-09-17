use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};
use cogniviumdb::hdd_benchmark::package_fixture::{PackageFixtureConfig, generate_package_fixture};
use cogniviumdb::hdd_benchmark::query_fixture::{QueryFixtureConfig, generate_query_fixture};

#[derive(Debug, Parser)]
#[command(
    about = "Create deterministic persistent inputs for physical-HDD replication certification",
    version
)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Generate the exact current/candidate by entropy six-package matrix.
    Packages {
        #[arg(long)]
        selection: PathBuf,
        #[arg(long)]
        workspace: PathBuf,
        #[arg(long)]
        output_root: PathBuf,
        #[arg(long, default_value_t = 6 * 60 * 60)]
        deadline_seconds: u64,
    },
    /// Generate a cache-overflow query database and an isolated checkpoint database.
    Query {
        #[arg(long)]
        selection: PathBuf,
        #[arg(long)]
        workspace: PathBuf,
        #[arg(long)]
        output_root: PathBuf,
        #[arg(long, default_value_t = 256 * 1024)]
        payload_bytes: usize,
        #[arg(long, default_value_t = 64 * 1024 * 1024)]
        row_group_cache_bytes: usize,
        #[arg(long, default_value_t = 16 * 1024 * 1024)]
        filter_cache_bytes: usize,
        #[arg(long, default_value_t = 256 * 1024)]
        checkpoint_payload_bytes: usize,
        #[arg(long, default_value_t = 6 * 60 * 60)]
        deadline_seconds: u64,
    },
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    match arguments.command {
        Command::Packages {
            selection,
            workspace,
            output_root,
            deadline_seconds,
        } => println!(
            "{}",
            serde_json::to_string(&generate_package_fixture(PackageFixtureConfig {
                selection,
                workspace,
                output_root,
                deadline: Duration::from_secs(deadline_seconds),
            })?)?
        ),
        Command::Query {
            selection,
            workspace,
            output_root,
            payload_bytes,
            row_group_cache_bytes,
            filter_cache_bytes,
            checkpoint_payload_bytes,
            deadline_seconds,
        } => println!(
            "{}",
            serde_json::to_string(&generate_query_fixture(QueryFixtureConfig {
                selection,
                workspace,
                output_root,
                payload_bytes,
                row_group_cache_bytes,
                filter_cache_bytes,
                checkpoint_payload_bytes,
                deadline: Duration::from_secs(deadline_seconds),
            })?)?
        ),
    }
    Ok(())
}
