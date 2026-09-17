//! Test-only managed-replica generation process fixture.
use clap::{Parser, ValueEnum};
use cognivium_common::{Digest, SharedMemoryBudget, stream_io::FileIntegrity};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_replication_local::{
    FaultAction, FaultController, FaultPoint, GenerationFile, GenerationReclamationFaultController,
    GenerationReclamationFaultPoint, GenerationStaging, LocalGenerationStore, LocalReceiverControl,
    LocalReplicationConfig, RECEIVER_CONTROL_PATH, ReplicaGenerationManifest,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use std::{fs, io::Write, path::PathBuf, time::Duration};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Seed,
    Crash,
    Verify,
    ReclaimSeed,
    ReclaimCrash,
    ReclaimVerify,
    HoldLease,
}

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    directory: PathBuf,
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long, default_value = "generation_manifest_created")]
    point: String,
}

fn config() -> LocalReplicationConfig {
    LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..LocalReplicationConfig::default()
    }
}

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).expect("valid test governor")
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("generation-process-lineage").expect("valid lineage"),
        source_id: SourceId::parse("generation-process-source").expect("valid source"),
        term: 1,
        base_commit_seq: 10,
        backup_manifest_digest: Digest::blake3(b"generation-process-seed"),
    }
}

fn staged_generation(
    store: &LocalGenerationStore,
    governor: &DeviceIoGovernor,
    state: &ReplicationReceiverState,
    format: &[u8],
) -> Result<GenerationStaging, Box<dyn std::error::Error>> {
    let staging = store.begin_staging()?;
    fs::create_dir(staging.database_path())?;
    fs::write(staging.database_path().join("LOCK"), b"")?;
    LocalReceiverControl::initialize(
        staging.path(),
        governor.clone(),
        config(),
        SharedMemoryBudget::new(1024 * 1024),
        state.clone(),
    )?;
    fs::write(staging.database_path().join("FORMAT"), format)?;
    Ok(staging)
}

fn manifest(
    staging: &GenerationStaging,
    parent: Option<Digest>,
    state: ReplicationReceiverState,
) -> Result<ReplicaGenerationManifest, Box<dyn std::error::Error>> {
    let files = [RECEIVER_CONTROL_PATH, "database/FORMAT", "database/LOCK"]
        .into_iter()
        .map(|relative| {
            let bytes = fs::read(staging.path().join(relative))?;
            Ok(GenerationFile::new(
                relative,
                FileIntegrity {
                    bytes: bytes.len() as u64,
                    digest: Digest::blake3(&bytes),
                },
            )?)
        })
        .collect::<Result<Vec<_>, Box<dyn std::error::Error>>>()?;
    Ok(ReplicaGenerationManifest::new(parent, state, files)?)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let governor = governor();
    match args.mode {
        Mode::Seed => {
            let mut store =
                LocalGenerationStore::initialize(&args.directory, governor.clone(), config())?;
            if store.current()?.is_some() {
                return Err("seed fixture requires an empty replica root".into());
            }
            let state = ReplicationReceiverState::from_seed(seed())?;
            let staging = staged_generation(&store, &governor, &state, b"process-old")?;
            let next = manifest(&staging, None, state)?;
            store.publish(staging, &next)?;
        }
        Mode::Crash => {
            let point: FaultPoint =
                serde_json::from_value(serde_json::Value::String(args.point.clone()))?;
            let controller = FaultController::default();
            let mut store = LocalGenerationStore::open_with_faults(
                &args.directory,
                governor.clone(),
                config(),
                controller.clone(),
            )?;
            let current = store.current()?.ok_or("missing seeded generation")?;
            let mut state = current.manifest.receiver.clone();
            state.installed_head += 1;
            state.last_package_digest = Digest::blake3(b"process-next-package");
            state.revision += 1;
            state.validate()?;
            let staging = staged_generation(&store, &governor, &state, b"process-new")?;
            let next = manifest(&staging, Some(current.manifest.generation_digest), state)?;
            controller.arm(point, 1, FaultAction::Exit)?;
            store.publish(staging, &next)?;
            return Err("armed process exit was not reached".into());
        }
        Mode::Verify => {
            let store = LocalGenerationStore::open(&args.directory, governor, config())?;
            let current = store.current()?.ok_or("missing current generation")?;
            let head = current.manifest.receiver.installed_head;
            let expected = match head {
                10 => b"process-old".as_slice(),
                11 => b"process-new".as_slice(),
                _ => return Err(format!("unexpected installed head {head}").into()),
            };
            if fs::read(current.path.join("database/FORMAT"))? != expected {
                return Err("current generation contents do not match its receiver head".into());
            }
            let staging_entries = fs::read_dir(args.directory.join("staging"))?.count();
            if staging_entries != 0 {
                return Err("recovery left private staging entries".into());
            }
            println!(
                "{}",
                serde_json::json!({"head": head, "staging_entries": 0})
            );
        }
        Mode::ReclaimSeed => {
            let mut store =
                LocalGenerationStore::initialize(&args.directory, governor.clone(), config())?;
            let state = ReplicationReceiverState::from_seed(seed())?;
            let staging = staged_generation(&store, &governor, &state, b"reclaim-old")?;
            let first_manifest = manifest(&staging, None, state)?;
            let first = store.publish(staging, &first_manifest)?;
            let mut state = first.manifest.receiver.clone();
            state.installed_head += 1;
            state.last_package_digest = Digest::blake3(b"reclaim-next-package");
            state.revision += 1;
            state.validate()?;
            let staging = staged_generation(&store, &governor, &state, b"reclaim-current")?;
            let next = manifest(
                &staging,
                Some(first.manifest.generation_digest.clone()),
                state,
            )?;
            store.publish(staging, &next)?;
        }
        Mode::ReclaimCrash => {
            let point: GenerationReclamationFaultPoint =
                serde_json::from_value(serde_json::Value::String(args.point.clone()))?;
            let controller = GenerationReclamationFaultController::default();
            let store = LocalGenerationStore::open(&args.directory, governor.clone(), config())?;
            controller.arm(point, 1, FaultAction::Exit)?;
            store.reclaim_retired_with_faults(8, controller)?;
            return Err("armed generation reclamation exit was not reached".into());
        }
        Mode::ReclaimVerify => {
            let store = LocalGenerationStore::open(&args.directory, governor, config())?;
            let current = store.current()?.ok_or("missing current generation")?;
            if current.manifest.receiver.installed_head != 11
                || fs::read(current.path.join("database/FORMAT"))? != b"reclaim-current"
            {
                return Err("reclamation changed the current generation".into());
            }
            let staging_entries = fs::read_dir(args.directory.join("staging"))?.count();
            let generation_entries = fs::read_dir(args.directory.join("generations"))?.count();
            if staging_entries != 0 || generation_entries != 1 {
                return Err("reclamation recovery did not converge".into());
            }
            println!(
                "{}",
                serde_json::json!({
                    "head": 11,
                    "staging_entries": staging_entries,
                    "generation_entries": generation_entries
                })
            );
        }
        Mode::HoldLease => {
            let lock = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(args.directory.join("LOCK"))?;
            lock.try_lock_shared()?;
            println!("ready");
            std::io::stdout().flush()?;
            loop {
                std::thread::sleep(Duration::from_secs(60));
            }
        }
    }
    Ok(())
}
