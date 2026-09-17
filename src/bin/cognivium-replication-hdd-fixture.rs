use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};
use cogniviumdb::hdd_benchmark::package_fixture::{PackageFixtureConfig, generate_package_fixture};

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
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    let receipt = match arguments.command {
        Command::Packages {
            selection,
            workspace,
            output_root,
            deadline_seconds,
        } => generate_package_fixture(PackageFixtureConfig {
            selection,
            workspace,
            output_root,
            deadline: Duration::from_secs(deadline_seconds),
        })?,
    };
    println!("{}", serde_json::to_string(&receipt)?);
    Ok(())
}
