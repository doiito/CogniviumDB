//! Test-only independent-process checkpoint recovery-root fixture.
use clap::{Parser, ValueEnum};
use cognivium_recovery_pack_local::{
    FaultAction as PackFaultAction, FaultController as PackFaultController,
    FaultPoint as PackFaultPoint,
};
use cognivium_wal::{
    FaultAction as WalFaultAction, FaultController as WalFaultController,
    FaultPoint as WalFaultPoint,
};
use cogniviumdb::{Database, DatabaseConfig, model::ResourceWriteRequest};
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Seed,
    Crash,
    Verify,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Operation {
    Pack,
    Anchor,
}

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    directory: PathBuf,
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long, value_enum)]
    operation: Operation,
    #[arg(long, default_value = "before_file_sync")]
    point: String,
}

fn request() -> ResourceWriteRequest {
    serde_json::from_value(serde_json::json!({
        "id":"checkpoint-process-resource",
        "payload":{"kind":"resource","iri":"urn:checkpoint-process","scope":"test"}
    }))
    .unwrap()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    match args.mode {
        Mode::Seed => {
            let db = Database::open(DatabaseConfig::new(&args.directory))?;
            db.upsert_resource("tenant", "stable-key", &request())?;
        }
        Mode::Crash => {
            let mut config = DatabaseConfig::new(&args.directory);
            match args.operation {
                Operation::Pack => {
                    let point: PackFaultPoint =
                        serde_json::from_value(serde_json::Value::String(args.point.clone()))?;
                    let controller = PackFaultController::default();
                    controller.arm(point, 1, PackFaultAction::Exit)?;
                    config.recovery_pack_faults = Some(controller);
                }
                Operation::Anchor => {
                    let point: WalFaultPoint =
                        serde_json::from_value(serde_json::Value::String(args.point.clone()))?;
                    let controller = WalFaultController::default();
                    controller.arm(point, 1, WalFaultAction::Exit)?;
                    config.wal_faults = Some(controller);
                }
            }
            Database::open(config)?.checkpoint()?;
            return Err("armed process exit was not reached".into());
        }
        Mode::Verify => {
            let db = Database::open(DatabaseConfig::new(&args.directory))?;
            let report = db.verify()?;
            let recovery = db.metrics()?.recovery;
            assert_eq!(report.commit_seq, 1);
            assert!(
                db.upsert_resource("tenant", "stable-key", &request())?
                    .idempotent_replay
            );
            println!(
                "{}",
                serde_json::json!({
                    "commit_seq": report.commit_seq,
                    "pack_records": recovery.recovery_pack_records,
                    "tail_records": recovery.retained_wal_records
                })
            );
        }
    }
    Ok(())
}
