use std::{
    fs,
    path::PathBuf,
    sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard},
};

use cognivium_common::{Deadline, Digest, SharedMemoryBudget, StableError};
use cognivium_replication_api::{
    LineageId, ReplicaId, ReplicationAcknowledgement, ReplicationBatch, ReplicationSeed, SourceId,
};
use cognivium_replication_local::{
    LocalPackageStore, LocalPromotionControl, LocalReplicationConfig, LocalRetentionControl,
    LocalSourceControl, PROMOTION_FILE, PackageReclamationReceipt, SourceStateHandle,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, ResourceGovernor, stream_io::metadata_result_operation,
};

use super::*;

#[cfg(test)]
mod generation_tests;
mod install;
#[cfg(test)]
mod promotion_tests;
mod repair_authority;
mod repair_candidate;
mod repair_certification;
mod repair_orchestrator;
mod repair_query_oracle;
mod repair_receipt;
mod repair_resource;
mod repair_semantic;
mod repair_transport;
mod retention_ops;
pub(in crate::engine) mod serialization;
#[cfg(test)]
mod tests;
mod transfer;
mod wal_export;

pub use cognivium_replication_local::ReplicationExportEncoding;
pub use install::{
    EncryptedManagedReplicaInstallReceipt, EncryptedManagedReplicaInstallRequest,
    EncryptedManagedReplicaQueryLease, EncryptedManagedReplicaSeedReceipt,
    EncryptedManagedReplicaService, EncryptedPackageSource, GenerationReclamationReceipt,
    ManagedGenerationBuildSummary, ManagedReplicaInstallReceipt, ManagedReplicaInstallRequest,
    ManagedReplicaPromotionReceipt, ManagedReplicaPromotionRequest, ManagedReplicaQueryLease,
    ManagedReplicaRefreshReceipt, ManagedReplicaScrubReceipt, ManagedReplicaScrubStatus,
    ManagedReplicaSeedReceipt, ManagedReplicaSeedRequest, ManagedReplicaService, PackageSource,
    ReplicationGenerationConfig, ReplicationGenerationFormat, ReplicationInstallConfig,
    ReplicationInstallPlanSummary, ReplicationScrubConfig,
};
pub use repair_authority::RepairAuthorityProof;
pub use repair_candidate::{RepairCandidateCoreProof, RepairCandidateCoreRequest};
pub use repair_certification::{
    ManagedReplicaRepairSemanticCertificationReceipt,
    ManagedReplicaRepairSemanticCertificationRequest,
    ManagedReplicaRepairSemanticCertificationResourceReceipt,
};
pub use repair_orchestrator::{ManagedReplicaRepairConfig, ManagedReplicaRepairRequest};
pub use repair_query_oracle::{
    RepairQueryOracleLimits, RepairQueryOracleProof, RepairQueryWitness,
};
pub use repair_receipt::{ManagedReplicaRepairPublishedReceipt, ManagedReplicaRepairReceipt};
pub use repair_resource::{ManagedReplicaRepairResourceReceipt, ManagedReplicaRepairSourceReceipt};
pub use repair_semantic::{EngineRepairSemanticConfig, EngineRepairSemanticVerifier};

const REPLICATION_DIRECTORY: &str = "replication";
const SOURCE_FILE: &str = "SOURCE.json";

#[derive(Debug, Clone)]
pub struct ReplicationSourceEnableRequest {
    pub backup_directory: PathBuf,
    pub lineage_id: LineageId,
    pub source_id: SourceId,
    pub term: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationExportRequest {
    pub last_commit_seq: Option<u64>,
    pub target_page_bytes: u32,
    pub maximum_pages: usize,
    pub maximum_payload_bytes: u64,
    pub encoding: ReplicationExportEncoding,
}

impl Default for ReplicationExportRequest {
    fn default() -> Self {
        Self {
            last_commit_seq: None,
            target_page_bytes: 64 * 1024,
            maximum_pages: 65_536,
            maximum_payload_bytes: 4 * 1024 * 1024 * 1024,
            encoding: ReplicationExportEncoding::raw(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ReplicationSourceStatus {
    pub lineage_id: LineageId,
    pub source_id: SourceId,
    pub term: u64,
    pub seed_base_commit_seq: u64,
    pub seed_digest: Digest,
    pub exported_head: u64,
    pub last_package_digest: Digest,
    pub revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationRetentionStatus {
    pub required_replicas: usize,
    pub acknowledged_replicas: usize,
    pub reclamation_floor: Option<u64>,
    pub revision: u64,
}

#[derive(Debug)]
struct SourceComponents {
    control: LocalSourceControl,
    packages: LocalPackageStore,
    retention: Option<LocalRetentionControl>,
    promotion: Option<LocalPromotionControl>,
}

#[derive(Debug)]
pub(super) struct ReplicationRuntime {
    operation: Mutex<()>,
    source: RwLock<Option<SourceComponents>>,
    control_memory: SharedMemoryBudget,
    export_memory: SharedMemoryBudget,
    transfer_memory: transfer::ReplicationTransferMemory,
    config: LocalReplicationConfig,
    root: PathBuf,
    governor: DeviceIoGovernor,
}

impl ReplicationRuntime {
    pub(super) fn open(
        config: &DatabaseConfig,
        resources: &ResourceGovernor,
        durable_head: u64,
    ) -> Result<Self> {
        let control_memory = resources
            .memory_pool(config.replication_control_memory_hard_bytes)
            .map_err(replication_error)?;
        let export_memory = resources
            .memory_pool(config.replication_export_memory_hard_bytes)
            .map_err(replication_error)?;
        let transfer_memory = transfer::ReplicationTransferMemory::new(
            resources
                .memory_pool(config.replication_transfer_memory_hard_bytes)
                .map_err(replication_error)?,
            config.replication_transfer_max_concurrent_requests,
            config.replication.max_manifest_bytes,
        )
        .map_err(replication_error)?;
        let root = config.data_dir.join(REPLICATION_DIRECTORY);
        let governor = resources.device_io().clone();
        // A read-only replica must not reconcile, clean or republish source
        // control files embedded in its immutable generation.
        let source = if config.access_mode.writable() && source_present(&root, &governor)? {
            let packages = LocalPackageStore::open(&root, governor.clone(), config.replication)
                .map_err(replication_error)?;
            let control = LocalSourceControl::open(
                &root,
                governor.clone(),
                config.replication,
                control_memory.clone(),
            )
            .map_err(replication_error)?;
            let session = control.begin_operation().map_err(replication_error)?;
            session
                .reconcile_through(&packages, durable_head)
                .map_err(replication_error)?;
            let state = session.state().map_err(replication_error)?;
            validate_source_head(&state, durable_head)?;
            let retention = if retention_present(&root, &governor)? {
                Some(
                    LocalRetentionControl::open(
                        &root,
                        governor.clone(),
                        config.replication,
                        control_memory.clone(),
                        &state,
                    )
                    .map_err(replication_error)?,
                )
            } else {
                None
            };
            let promotion = if promotion_present(&root, &governor)? {
                Some(
                    LocalPromotionControl::open(
                        &root,
                        governor.clone(),
                        config.replication,
                        control_memory.clone(),
                        &state,
                    )
                    .map_err(replication_error)?,
                )
            } else {
                None
            };
            drop(state);
            drop(session);
            Some(SourceComponents {
                control,
                packages,
                retention,
                promotion,
            })
        } else {
            None
        };
        Ok(Self {
            operation: Mutex::new(()),
            source: RwLock::new(source),
            control_memory,
            export_memory,
            transfer_memory,
            config: config.replication,
            root,
            governor,
        })
    }

    fn begin_operation(&self) -> Result<MutexGuard<'_, ()>> {
        self.operation.lock().map_err(lock_error)
    }

    pub(super) fn backup_view(&self) -> Result<ReplicationBackupView<'_>> {
        let operation = self.begin_operation()?;
        let source = self.source.read().map_err(lock_error)?;
        let mut files = Vec::new();
        if let Some(components) = source.as_ref() {
            let state = components.control.state().map_err(replication_error)?;
            files.push(
                components
                    .control
                    .backup_file()
                    .map_err(replication_error)?,
            );
            if state.exported_head > state.seed.base_commit_seq {
                files.extend(
                    components
                        .packages
                        .backup_anchor(&state.last_package_digest)
                        .map_err(replication_error)?,
                );
            }
            if let Some(retention) = &components.retention {
                files.push(retention.backup_file().map_err(replication_error)?);
            }
            if let Some(promotion) = &components.promotion {
                files.push(promotion.backup_file().map_err(replication_error)?);
            }
        }
        Ok(ReplicationBackupView {
            _operation: operation,
            _source: source,
            files,
        })
    }

    /// The caller holds the runtime operation lease and must acquire `source`
    /// before the database commit barrier. Export and backup use the same
    /// outer-to-inner order, preventing lock-order inversion.
    fn initialize_locked(
        &self,
        source: &mut Option<SourceComponents>,
        seed: ReplicationSeed,
        durable_head: u64,
    ) -> Result<ReplicationSourceStatus> {
        if let Some(existing) = source.as_ref() {
            let state = existing.control.state().map_err(replication_error)?;
            if state.seed != seed {
                return Err(Error::CodedConflict {
                    code: "REPLICATION_SOURCE_CONFLICT".into(),
                    message: "database already has another replication source identity".into(),
                });
            }
            return Ok(status(&state));
        }
        if seed.base_commit_seq != durable_head {
            return Err(Error::CodedConflict {
                code: "REPLICATION_SEED_HEAD".into(),
                message: "replication seed backup is not at the current durable head".into(),
            });
        }
        let packages = LocalPackageStore::open(&self.root, self.governor.clone(), self.config)
            .map_err(replication_error)?;
        let control = LocalSourceControl::initialize(
            &self.root,
            self.governor.clone(),
            self.config,
            self.control_memory.clone(),
            seed,
        )
        .map_err(replication_error)?;
        let state = control.state().map_err(replication_error)?;
        let result = status(&state);
        drop(state);
        *source = Some(SourceComponents {
            control,
            packages,
            retention: None,
            promotion: None,
        });
        Ok(result)
    }

    fn initialize_promoted_locked(
        &self,
        source: &mut Option<SourceComponents>,
        record: cognivium_replication_api::ReplicationPromotionRecord,
        durable_head: u64,
    ) -> Result<ReplicationSourceStatus> {
        record.validate().map_err(replication_error)?;
        if record.initial_source.exported_head != durable_head {
            return Err(Error::CodedConflict {
                code: "REPLICATION_PROMOTION_HEAD".into(),
                message: "promotion source does not match the database durable head".into(),
            });
        }
        if let Some(existing) = source.as_ref() {
            let state = existing.control.state().map_err(replication_error)?;
            let installed = existing
                .promotion
                .as_ref()
                .ok_or_else(|| Error::CodedConflict {
                    code: "REPLICATION_PROMOTION_CONFLICT".into(),
                    message: "database source was not initialized by this promotion".into(),
                })?;
            if *state != record.initial_source || *installed.record() != record {
                return Err(Error::CodedConflict {
                    code: "REPLICATION_PROMOTION_CONFLICT".into(),
                    message: "database already has another promoted source identity".into(),
                });
            }
            return Ok(status(&state));
        }
        let packages = LocalPackageStore::open(&self.root, self.governor.clone(), self.config)
            .map_err(replication_error)?;
        let control = LocalSourceControl::initialize(
            &self.root,
            self.governor.clone(),
            self.config,
            self.control_memory.clone(),
            record.initial_source.seed.clone(),
        )
        .map_err(replication_error)?;
        let state = control.state().map_err(replication_error)?;
        if *state != record.initial_source {
            return Err(corrupt_message(
                "promoted source initialization differs from its promotion record",
            ));
        }
        let promotion = LocalPromotionControl::initialize(
            &self.root,
            self.governor.clone(),
            self.config,
            self.control_memory.clone(),
            record,
        )
        .map_err(replication_error)?;
        let result = status(&state);
        drop(state);
        *source = Some(SourceComponents {
            control,
            packages,
            retention: None,
            promotion: Some(promotion),
        });
        Ok(result)
    }

    fn status(&self) -> Result<ReplicationSourceStatus> {
        let source = self.source.read().map_err(lock_error)?;
        let source = source.as_ref().ok_or_else(not_configured)?;
        let state = source.control.state().map_err(replication_error)?;
        Ok(status(&state))
    }

    fn promotion_record(&self) -> Result<cognivium_replication_api::ReplicationPromotionRecord> {
        let source = self.source.read().map_err(lock_error)?;
        let source = source.as_ref().ok_or_else(not_configured)?;
        let promotion = source
            .promotion
            .as_ref()
            .ok_or_else(|| Error::CodedConflict {
                code: "REPLICATION_PROMOTION_MISSING".into(),
                message: "replication source has no promotion audit record".into(),
            })?;
        Ok((*promotion.record()).clone())
    }
}

pub(super) fn minimum_transfer_memory_bytes(
    config: LocalReplicationConfig,
) -> std::result::Result<usize, StableError> {
    transfer::minimum_transfer_memory_bytes(config)
}

pub(super) struct ReplicationBackupView<'a> {
    _operation: MutexGuard<'a, ()>,
    _source: RwLockReadGuard<'a, Option<SourceComponents>>,
    pub(super) files: Vec<cognivium_replication_local::ReplicationBackupFile>,
}

fn source_present(root: &std::path::Path, governor: &DeviceIoGovernor) -> Result<bool> {
    metadata_result_operation(
        governor,
        IoContext::commit_recovery(),
        || match fs::symlink_metadata(root.join(SOURCE_FILE)) {
            Ok(_) => Ok(true),
            Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(value) => Err(StableError::new("REPLICATION_IO", value.to_string())),
        },
    )
    .map_err(replication_error)
}

fn retention_present(root: &std::path::Path, governor: &DeviceIoGovernor) -> Result<bool> {
    metadata_result_operation(
        governor,
        IoContext::commit_recovery(),
        || match fs::symlink_metadata(root.join(cognivium_replication_local::RETENTION_FILE)) {
            Ok(_) => Ok(true),
            Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(value) => Err(StableError::new("REPLICATION_IO", value.to_string())),
        },
    )
    .map_err(replication_error)
}

fn promotion_present(root: &std::path::Path, governor: &DeviceIoGovernor) -> Result<bool> {
    metadata_result_operation(
        governor,
        IoContext::commit_recovery(),
        || match fs::symlink_metadata(root.join(PROMOTION_FILE)) {
            Ok(_) => Ok(true),
            Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(value) => Err(StableError::new("REPLICATION_IO", value.to_string())),
        },
    )
    .map_err(replication_error)
}

fn validate_source_head(state: &SourceStateHandle, durable_head: u64) -> Result<()> {
    if state.seed.base_commit_seq > durable_head || state.exported_head > durable_head {
        Err(corrupt_message(
            "replication source state exceeds the database durable head",
        ))
    } else {
        Ok(())
    }
}

fn status(state: &SourceStateHandle) -> ReplicationSourceStatus {
    ReplicationSourceStatus {
        lineage_id: state.seed.lineage_id.clone(),
        source_id: state.source_id.clone(),
        term: state.term,
        seed_base_commit_seq: state.seed.base_commit_seq,
        seed_digest: state.seed.canonical_digest(),
        exported_head: state.exported_head,
        last_package_digest: state.last_package_digest.clone(),
        revision: state.revision,
    }
}

fn not_configured() -> Error {
    Error::CodedConflict {
        code: "REPLICATION_NOT_CONFIGURED".into(),
        message: "replication source is not configured".into(),
    }
}

pub(in crate::engine) fn replication_error(error: StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.code == "REPLICA_ALREADY_OPEN" || error.code == "REPLICA_SERVICE_ALREADY_OPEN" {
        Error::AlreadyOpen(error.message)
    } else if error.code == "REPLICATION_PACKAGE_MISSING"
        || error.code == "REPLICATION_PAGE_MISSING"
    {
        Error::NotFound
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if error.code.contains("CORRUPT") || error.code == "REPLICATION_SOURCE_AHEAD" {
        corrupt_message(format!("{}: {}", error.code, error.message))
    } else if error.code.contains("CONFLICT")
        || error.code.contains("CONTINUITY")
        || error.code.contains("TERM")
        || error.code.starts_with("REPLICATION_ACK")
        || error.code.starts_with("REPLICATION_REPLICA")
        || error.code.starts_with("REPLICATION_RETENTION")
        || error.code == "REPLICATION_NOT_CONFIGURED"
        || error.code == "HOOK_TRUST_SNAPSHOT_REQUIRED"
        || error.code.starts_with("REPLICA_")
    {
        Error::CodedConflict {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::InvalidInput(format!("{}: {}", error.code, error.message))
    }
}
