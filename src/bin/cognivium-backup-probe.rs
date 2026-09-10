//! Opt-in process-exit probe, excluded from deployment builds.
use clap::Parser;
use cognivium_backup_local::{FaultAction, FaultController, FaultPoint};
use cogniviumdb::{Database, DatabaseConfig};
use std::path::PathBuf;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    source: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long)]
    point: String,
    #[arg(long, default_value_t = 1)]
    occurrence: usize,
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let point: FaultPoint = serde_json::from_value(serde_json::Value::String(args.point))?;
    let database = Database::open(DatabaseConfig::new(args.source))?;
    let controller = FaultController::default();
    controller.arm(point, args.occurrence, FaultAction::Exit)?;
    database.backup_with_faults(&args.output, controller)?;
    Err("fault point was not reached".into())
}
