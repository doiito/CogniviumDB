//! Test-only replication retention-control process fixture.
use std::path::PathBuf;

use clap::{Parser, ValueEnum};
use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_replication_api::{
    LineageId, PackageSink, REPLICATION_FORMAT_VERSION, ReplicaId, ReplicationBatch,
    ReplicationSeed, ReplicationSourceState, SourceId,
};
use cognivium_replication_local::{
    FaultAction, LocalPackageStore, LocalReplicationConfig, LocalRetentionControl,
    ReclamationFaultController, ReclamationFaultPoint, ReplicationRecord, RetentionFaultController,
    RetentionFaultPoint, encode_raw_page,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Seed,
    InitialCrash,
    ReplaceCrash,
    PrepareReclaim,
    ReclaimCrash,
    VerifyReclaim,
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

fn package(source: &ReplicationSourceState, commit_seq: u64) -> (ReplicationBatch, Vec<u8>) {
    let encoded = encode_raw_page(&[ReplicationRecord {
        commit_seq,
        payload: format!("retention-process-{commit_seq}").into_bytes(),
    }])
    .expect("valid package page");
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: source.seed.lineage_id.clone(),
        source_id: source.source_id.clone(),
        term: source.term,
        seed_digest: source.seed.canonical_digest(),
        first_commit_seq: commit_seq,
        last_commit_seq: commit_seq,
        record_count: 1,
        previous_package_digest: source.last_package_digest.clone(),
        payload_bytes: encoded.bytes.len() as u64,
        payload_digest: Digest::blake3(&encoded.bytes),
        pages: vec![encoded.descriptor(0, 0).expect("valid page descriptor")],
        package_digest: Digest::blake3(b"retention-process-pending"),
    };
    batch.package_digest = batch.canonical_digest();
    (batch, encoded.bytes)
}

fn package_chain() -> (ReplicationSourceState, Vec<(ReplicationBatch, Vec<u8>)>) {
    let mut source = source();
    let first = package(&source, 11);
    source
        .install(&first.0)
        .expect("install first source package");
    let second = package(&source, 12);
    source
        .install(&second.0)
        .expect("install second source package");
    (source, vec![first, second])
}

fn publish(store: &LocalPackageStore, batch: &ReplicationBatch, bytes: &[u8]) {
    let mut writer = store.begin(batch).expect("package writer");
    writer
        .write_page(&batch.pages[0], bytes)
        .expect("package page");
    writer.finish().expect("package publication");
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
        Mode::PrepareReclaim => {
            let store = LocalPackageStore::open(&args.directory, governor(), config())?;
            let (_, packages) = package_chain();
            for (batch, bytes) in &packages {
                publish(&store, batch, bytes);
            }
        }
        Mode::ReclaimCrash => {
            let point: ReclamationFaultPoint =
                serde_json::from_value(serde_json::Value::String(args.point))?;
            let controller = ReclamationFaultController::default();
            controller.arm(point, 1, FaultAction::Exit)?;
            let store = LocalPackageStore::open(&args.directory, governor(), config())?;
            let (source, _) = package_chain();
            store.reclaim_through_with_faults(&source, 11, controller)?;
            return Err("armed package reclamation process exit was not reached".into());
        }
        Mode::VerifyReclaim => {
            let store = LocalPackageStore::open(&args.directory, governor(), config())?;
            let (_, packages) = package_chain();
            let first = store.verify(&packages[0].0.package_digest).is_ok();
            let second = store.verify(&packages[1].0.package_digest).is_ok();
            let private = std::fs::read_dir(args.directory.join("packages"))?.any(|entry| {
                entry
                    .ok()
                    .and_then(|entry| entry.file_name().into_string().ok())
                    .is_some_and(|name| name.starts_with(".gc-"))
            });
            println!(
                "{}",
                serde_json::json!({"first": first, "second": second, "private": private})
            );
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
