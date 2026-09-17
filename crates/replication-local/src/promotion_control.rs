use std::{
    fs,
    ops::Deref,
    path::{Path, PathBuf},
    sync::Arc,
};

use cognivium_common::{
    Digest, MemoryReservation, Result, SharedMemoryBudget, stream_io::FileIntegrity,
};
use cognivium_replication_api::{ReplicationPromotionRecord, ReplicationSourceState};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext, filesystem_capacity,
    stream_io::metadata_result_operation,
};
use serde::{Deserialize, Serialize};

use crate::{
    ReplicationBackupFile, bounded_json, capacity, corrupt, error, io,
    store::LocalReplicationConfig,
};

pub const PROMOTION_FILE: &str = "PROMOTION.json";
const INITIAL_FILE: &str = "PROMOTION.init";
const ENVELOPE_FORMAT_VERSION: u16 = 1;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PromotionEnvelope {
    format_version: u16,
    record: ReplicationPromotionRecord,
    record_digest: Digest,
}

#[derive(Debug)]
struct ResidentPromotionRecord {
    record: ReplicationPromotionRecord,
    _memory: MemoryReservation,
}

#[derive(Debug, Clone)]
pub struct PromotionRecordHandle(Arc<ResidentPromotionRecord>);

impl Deref for PromotionRecordHandle {
    type Target = ReplicationPromotionRecord;

    fn deref(&self) -> &Self::Target {
        &self.0.record
    }
}

/// Immutable audit authority installed in a promoted replication source.
#[derive(Debug)]
pub struct LocalPromotionControl {
    root: PathBuf,
    governor: DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    memory: SharedMemoryBudget,
    record: PromotionRecordHandle,
}

impl LocalPromotionControl {
    pub fn initialize(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        record: ReplicationPromotionRecord,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        record.validate()?;
        let handle = resident(&memory, config, record)?;
        let control = Self {
            root,
            governor,
            context,
            config,
            memory,
            record: handle,
        };
        if io::path_exists(
            &control.root.join(PROMOTION_FILE),
            &control.governor,
            context,
        )? {
            let installed = control.load_handle()?.0;
            if *installed != *control.record {
                return Err(error(
                    "REPLICATION_PROMOTION_CONFLICT",
                    "replication source already has another promotion record",
                ));
            }
            control.remove_stale_initial()?;
            return Ok(Self {
                record: installed,
                ..control
            });
        }
        control.remove_stale_initial()?;
        control.publish_initial()?;
        Ok(control)
    }

    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        memory: SharedMemoryBudget,
        source: &ReplicationSourceState,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        if !io::path_exists(&root.join(PROMOTION_FILE), &governor, context)? {
            return Err(error(
                "REPLICATION_PROMOTION_MISSING",
                "replication promotion record is absent",
            ));
        }
        let (record, _) = load_handle_at(&root, &governor, context, config, &memory)?;
        validate_source_binding(&record, source)?;
        let control = Self {
            root,
            governor,
            context,
            config,
            memory,
            record,
        };
        control.remove_stale_initial()?;
        Ok(control)
    }

    pub fn record(&self) -> PromotionRecordHandle {
        self.record.clone()
    }

    pub fn backup_file(&self) -> Result<ReplicationBackupFile> {
        let (durable, integrity) = self.load_handle()?;
        if *durable != *self.record {
            return Err(corrupt(
                "durable replication promotion record differs from resident authority",
            ));
        }
        Ok(ReplicationBackupFile::new(
            PROMOTION_FILE,
            self.root.join(PROMOTION_FILE),
            integrity,
        ))
    }

    fn load_handle(&self) -> Result<(PromotionRecordHandle, FileIntegrity)> {
        load_handle_at(
            &self.root,
            &self.governor,
            self.context,
            self.config,
            &self.memory,
        )
    }

    fn publish_initial(&self) -> Result<()> {
        let bytes = encode(&self.record, self.config)?;
        let _capacity = self.reserve_capacity()?;
        let temporary = self.root.join(INITIAL_FILE);
        let mut cleanup = PendingFile::new(temporary.clone());
        let mut file = io::create_new_file(&temporary, &self.governor, self.context)?;
        io::write_bytes(&mut file, &bytes, &self.governor, self.context)?;
        io::sync_file(&file, &self.governor, self.context)?;
        drop(file);
        if !io::rename_no_replace(
            &temporary,
            &self.root.join(PROMOTION_FILE),
            &self.governor,
            self.context,
        )? {
            return Err(error(
                "REPLICATION_PROMOTION_CONFLICT",
                "replication promotion record was initialized concurrently",
            ));
        }
        cleanup.installed = true;
        io::sync_directory(&self.root, &self.governor, self.context)
    }

    fn reserve_capacity(&self) -> Result<DeviceCapacityPermit> {
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.root)
        })?;
        let requested = capacity::file_publication_upper_bound(
            self.config.max_control_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        self.governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            self.config.capacity_emergency_reserve_bytes,
        )
    }

    fn remove_stale_initial(&self) -> Result<()> {
        let path = self.root.join(INITIAL_FILE);
        if io::path_exists(&path, &self.governor, self.context)? {
            io::remove_file(&path, &self.governor, self.context)?;
            io::sync_directory(&self.root, &self.governor, self.context)?;
        }
        Ok(())
    }
}

fn resident(
    memory: &SharedMemoryBudget,
    config: LocalReplicationConfig,
    record: ReplicationPromotionRecord,
) -> Result<PromotionRecordHandle> {
    let reservation = memory.reserve(config.control_state_memory_upper_bound()?)?;
    Ok(PromotionRecordHandle(Arc::new(ResidentPromotionRecord {
        record,
        _memory: reservation,
    })))
}

fn encode(record: &ReplicationPromotionRecord, config: LocalReplicationConfig) -> Result<Vec<u8>> {
    let envelope = PromotionEnvelope {
        format_version: ENVELOPE_FORMAT_VERSION,
        record: record.clone(),
        record_digest: record.canonical_digest(),
    };
    bounded_json::serialize(&envelope, config.max_control_bytes).map_err(|value| {
        error(
            "REPLICATION_PROMOTION_WRITE",
            format!("replication promotion serialization failed: {value}"),
        )
    })
}

fn load_handle_at(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    memory: &SharedMemoryBudget,
) -> Result<(PromotionRecordHandle, FileIntegrity)> {
    let bytes = io::read_bounded(
        &root.join(PROMOTION_FILE),
        config.max_control_bytes,
        "promotion control",
        governor,
        context,
    )?;
    let envelope: PromotionEnvelope = serde_json::from_slice(&bytes)
        .map_err(|value| corrupt(format!("replication promotion control is invalid: {value}")))?;
    if envelope.format_version != ENVELOPE_FORMAT_VERSION
        || envelope.record_digest != envelope.record.canonical_digest()
    {
        return Err(corrupt(
            "replication promotion envelope version or digest is invalid",
        ));
    }
    envelope.record.validate()?;
    let record = resident(memory, config, envelope.record)?;
    Ok((
        record,
        FileIntegrity {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
        },
    ))
}

fn validate_source_binding(
    record: &ReplicationPromotionRecord,
    source: &ReplicationSourceState,
) -> Result<()> {
    source.validate()?;
    if source.seed != record.initial_source.seed
        || source.exported_head < record.initial_source.exported_head
        || source.term < record.initial_source.term
    {
        return Err(corrupt(
            "replication promotion record is not bound to the source state",
        ));
    }
    Ok(())
}

#[derive(Debug)]
struct PendingFile {
    path: PathBuf,
    installed: bool,
}

impl PendingFile {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            installed: false,
        }
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        if !self.installed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_replication_api::{
        LineageId, PromotionAuthorityId, PromotionDecisionId, ReplicationPromotionAuthorization,
        ReplicationPromotionChallenge, ReplicationReceiverState, ReplicationSeed,
        ReplicationSourceState, SourceId,
    };
    use cognivium_resource_governor::IoGovernorConfig;

    fn digest(value: &str) -> Digest {
        Digest::blake3(value.as_bytes())
    }

    fn record() -> ReplicationPromotionRecord {
        let receiver = ReplicationReceiverState::from_seed(ReplicationSeed {
            lineage_id: LineageId::parse("old-lineage").unwrap(),
            source_id: SourceId::parse("old-source").unwrap(),
            term: 1,
            base_commit_seq: 11,
            backup_manifest_digest: digest("old-seed"),
        })
        .unwrap();
        let next_seed = ReplicationSeed {
            lineage_id: LineageId::parse("new-lineage").unwrap(),
            source_id: SourceId::parse("new-source").unwrap(),
            term: 1,
            base_commit_seq: 11,
            backup_manifest_digest: digest("new-seed"),
        };
        let challenge =
            ReplicationPromotionChallenge::new(digest("generation"), receiver, next_seed.clone())
                .unwrap();
        let authorization = ReplicationPromotionAuthorization {
            format_version: 1,
            challenge_digest: challenge.canonical_digest(),
            authority_id: PromotionAuthorityId::parse("authority").unwrap(),
            decision_id: PromotionDecisionId::parse("decision").unwrap(),
            fence_token: 3,
            authorized_at_millis: 100,
            expires_at_millis: 200,
            evidence_digest: digest("evidence"),
        };
        ReplicationPromotionRecord::new(
            challenge,
            authorization,
            ReplicationSourceState::from_seed(next_seed).unwrap(),
        )
        .unwrap()
    }

    fn governor() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
    }

    #[test]
    fn immutable_promotion_control_is_idempotent_backup_visible_and_source_bound() {
        let root = tempfile::tempdir().unwrap();
        let record = record();
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let control = LocalPromotionControl::initialize(
            root.path(),
            governor(),
            LocalReplicationConfig::default(),
            memory.clone(),
            record.clone(),
        )
        .unwrap();
        assert_eq!(*control.record(), record);
        assert_eq!(
            control.backup_file().unwrap().relative_path,
            Path::new(PROMOTION_FILE)
        );

        let reopened = LocalPromotionControl::open(
            root.path(),
            governor(),
            LocalReplicationConfig::default(),
            memory,
            &record.initial_source,
        )
        .unwrap();
        assert_eq!(*reopened.record(), record);

        let mut wrong = record.initial_source.clone();
        wrong.seed.lineage_id = LineageId::parse("wrong-lineage").unwrap();
        assert!(
            LocalPromotionControl::open(
                root.path(),
                governor(),
                LocalReplicationConfig::default(),
                SharedMemoryBudget::new(1024 * 1024),
                &wrong,
            )
            .is_err()
        );
    }

    #[test]
    fn promotion_control_rejects_conflict_and_corruption() {
        let root = tempfile::tempdir().unwrap();
        let record = record();
        LocalPromotionControl::initialize(
            root.path(),
            governor(),
            LocalReplicationConfig::default(),
            SharedMemoryBudget::new(1024 * 1024),
            record.clone(),
        )
        .unwrap();
        let mut conflict = record.clone();
        conflict.authorization.fence_token += 1;
        conflict.authorization_digest = conflict.authorization.canonical_digest();
        conflict.record_digest = conflict.canonical_digest();
        assert_eq!(
            LocalPromotionControl::initialize(
                root.path(),
                governor(),
                LocalReplicationConfig::default(),
                SharedMemoryBudget::new(1024 * 1024),
                conflict,
            )
            .unwrap_err()
            .code,
            "REPLICATION_PROMOTION_CONFLICT"
        );

        fs::write(root.path().join(PROMOTION_FILE), b"{}").unwrap();
        assert!(
            LocalPromotionControl::open(
                root.path(),
                governor(),
                LocalReplicationConfig::default(),
                SharedMemoryBudget::new(1024 * 1024),
                &record.initial_source,
            )
            .is_err()
        );
    }
}
