//! Test-only replication retention-control process fixture.
use std::path::PathBuf;

use clap::{Parser, ValueEnum};
use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_replication_api::{
    LineageId, ReplicaId, ReplicationSeed, ReplicationSourceState, SourceId,
};
use cognivium_replication_local::{
    FaultAction, LocalReplicationConfig, LocalRetentionControl, RetentionFaultController,
    RetentionFaultPoint,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Seed,
    InitialCrash,
    ReplaceCrash,
    Verify,
}

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    directory: PathBuf,
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long, default_value = "initial_created")]
    point: String,
}

fn config() -> LocalReplicationConfig {
    LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..LocalReplicationConfig::default()
    }
}

fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(
        config()
            .retention_state_update_memory_upper_bound()
            .expect("valid retention bound"),
    )
}

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).expect("valid test governor")
}

fn source() -> ReplicationSourceState {
    ReplicationSourceState::from_seed(ReplicationSeed {
        lineage_id: LineageId::parse("retention-process-lineage").expect("valid lineage"),
        source_id: SourceId::parse("retention-process-source").expect("valid source"),
        term: 1,
        base_commit_seq: 10,
        backup_manifest_digest: Digest::blake3(b"retention-process-seed"),
    })
    .expect("valid source")
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let source = source();
    match args.mode {
        Mode::Seed => {
            LocalRetentionControl::initialize(
                &args.directory,
                governor(),
                config(),
                memory(),
                &source,
            )?;
        }
        Mode::InitialCrash => {
            let point: RetentionFaultPoint =
                serde_json::from_value(serde_json::Value::String(args.point))?;
            let controller = RetentionFaultController::default();
            controller.arm(point, 1, FaultAction::Exit)?;
            LocalRetentionControl::initialize_with_faults(
                &args.directory,
                governor(),
                config(),
                memory(),
                &source,
                controller,
            )?;
            return Err("armed retention initial process exit was not reached".into());
        }
        Mode::ReplaceCrash => {
            let point: RetentionFaultPoint =
                serde_json::from_value(serde_json::Value::String(args.point))?;
            let controller = RetentionFaultController::default();
            let control = LocalRetentionControl::open_with_faults(
                &args.directory,
                governor(),
                config(),
                memory(),
                &source,
                controller.clone(),
            )?;
            controller.arm(point, 1, FaultAction::Exit)?;
            control.register(&source, ReplicaId::parse("required-replica")?)?;
            return Err("armed retention replacement process exit was not reached".into());
        }
        Mode::Verify => {
            let opened = LocalRetentionControl::open(
                &args.directory,
                governor(),
                config(),
                memory(),
                &source,
            );
            let replicas = match opened {
                Ok(control) => Some(control.state()?.replicas.len()),
                Err(error) if error.code == "REPLICATION_RETENTION_NOT_CONFIGURED" => None,
                Err(error) => return Err(error.into()),
            };
            let temporary = ["RETENTION.init", "RETENTION.next"]
                .into_iter()
                .any(|name| args.directory.join(name).exists());
            println!(
                "{}",
                serde_json::json!({"replicas": replicas, "temporary": temporary})
            );
        }
    }
    Ok(())
}
