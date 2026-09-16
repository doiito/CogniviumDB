//! Test-only replication source-control process fixture.
use clap::{Parser, ValueEnum};
use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_replication_api::{
    LineageId, PackageSink, PackageSource, REPLICATION_FORMAT_VERSION, ReplicationBatch,
    ReplicationSeed, SourceId,
};
use cognivium_replication_local::{
    FaultAction, LocalPackageStore, LocalReplicationConfig, LocalSourceControl, ReplicationRecord,
    SourceFaultController, SourceFaultPoint, encode_raw_page,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Seed,
    Prepare,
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
    #[arg(long)]
    reconcile: bool,
}

fn config() -> LocalReplicationConfig {
    LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..LocalReplicationConfig::default()
    }
}

fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(1024 * 1024)
}

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).expect("valid test governor")
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("source-process-lineage").expect("valid lineage"),
        source_id: SourceId::parse("source-process-source").expect("valid source"),
        term: 1,
        base_commit_seq: 10,
        backup_manifest_digest: Digest::blake3(b"source-process-seed"),
    }
}

fn package(control: &LocalSourceControl) -> ReplicationBatch {
    let state = control.state().expect("source state");
    let encoded = encode_raw_page(&[ReplicationRecord {
        commit_seq: 11,
        payload: b"source-process-record".to_vec(),
    }])
    .expect("valid fixture page");
    let descriptor = encoded.descriptor(0, 0).expect("valid descriptor");
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: state.seed.lineage_id.clone(),
        source_id: state.source_id.clone(),
        term: state.term,
        seed_digest: state.seed.canonical_digest(),
        first_commit_seq: 11,
        last_commit_seq: 11,
        record_count: 1,
        previous_package_digest: state.last_package_digest.clone(),
        payload_bytes: encoded.bytes.len() as u64,
        payload_digest: Digest::blake3(&encoded.bytes),
        pages: vec![descriptor],
        package_digest: Digest::blake3(b"source-process-pending"),
    };
    batch.package_digest = batch.canonical_digest();
    batch
}

fn publish(store: &LocalPackageStore, batch: &ReplicationBatch) {
    let encoded = encode_raw_page(&[ReplicationRecord {
        commit_seq: 11,
        payload: b"source-process-record".to_vec(),
    }])
    .expect("valid fixture page");
    let mut writer = store.begin(batch).expect("package writer");
    writer
        .write_page(&batch.pages[0], &encoded.bytes)
        .expect("package page");
    writer.finish().expect("package publication");
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let governor = governor();
    let store = LocalPackageStore::open(&args.directory, governor.clone(), config())?;
    match args.mode {
        Mode::Seed => {
            LocalSourceControl::initialize(&args.directory, governor, config(), memory(), seed())?;
        }
        Mode::Prepare => {
            let control = LocalSourceControl::initialize(
                &args.directory,
                governor,
                config(),
                memory(),
                seed(),
            )?;
            let batch = package(&control);
            publish(&store, &batch);
        }
        Mode::InitialCrash => {
            let point: SourceFaultPoint =
                serde_json::from_value(serde_json::Value::String(args.point))?;
            let controller = SourceFaultController::default();
            controller.arm(point, 1, FaultAction::Exit)?;
            LocalSourceControl::initialize_with_faults(
                &args.directory,
                governor,
                config(),
                memory(),
                seed(),
                controller,
            )?;
            return Err("armed initial process exit was not reached".into());
        }
        Mode::ReplaceCrash => {
            let point: SourceFaultPoint =
                serde_json::from_value(serde_json::Value::String(args.point))?;
            let controller = SourceFaultController::default();
            let control = LocalSourceControl::open_with_faults(
                &args.directory,
                governor,
                config(),
                memory(),
                controller.clone(),
            )?;
            let batch = store.next_batch(10)?.ok_or("missing prepared package")?;
            controller.arm(point, 1, FaultAction::Exit)?;
            control
                .begin_operation()?
                .record_published(&store, &batch)?;
            return Err("armed replacement process exit was not reached".into());
        }
        Mode::Verify => {
            let opened = LocalSourceControl::open(&args.directory, governor, config(), memory());
            let head = match opened {
                Ok(control) => {
                    if args.reconcile {
                        control.reconcile(&store)?;
                    }
                    Some(control.state()?.exported_head)
                }
                Err(error) if error.code == "REPLICATION_NOT_CONFIGURED" => None,
                Err(error) => return Err(error.into()),
            };
            let temporary = ["SOURCE.init", "SOURCE.next"]
                .into_iter()
                .any(|name| args.directory.join(name).exists());
            println!(
                "{}",
                serde_json::json!({"head": head, "temporary": temporary})
            );
        }
    }
    Ok(())
}
