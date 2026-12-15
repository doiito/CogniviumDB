//! Locked, fail-closed handoff between encrypted WAL and Storage bootstrap.
//! Database::open cannot use this until every other persistent owner is encrypted.

use std::{
    fs,
    mem::size_of,
    path::{Path, PathBuf},
    sync::Arc,
};

use cognivium_backup_local::{
    BackupIo, BackupLimits, BackupManifest, BackupPlan, EncryptedReplicationBackup,
    EncryptedReplicationBackupMode,
};
use cognivium_common::{
    Deadline, Digest, MemoryReservation, ResourceBudget, SharedMemoryBudget, StableError,
    catalog_scan::MAX_CATALOG_SCAN_EXAMINED, stream_io::FileIntegrity,
};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestBody, ArtifactReclamationOutcome, descriptor_digest,
};
use cognivium_index_artifact_local::{
    ArtifactLoadMemory, EncryptedArtifactPhysicalBinding, EncryptedArtifactRootConfig,
    EncryptedLocalArtifactStore,
};
#[cfg(test)]
use cognivium_index_artifact_local::{
    DEFAULT_ARTIFACT_EMERGENCY_RESERVE_BYTES, DEFAULT_MAX_ARTIFACT_FILE_BYTES,
    DEFAULT_MAX_ARTIFACT_GENERATION_BYTES,
};
use cognivium_index_catalog::{
    GenerationArtifact, GenerationRecord, IndexReclamationFilter, IndexReclamationPageRequest,
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_replication_encrypted_local::{EncryptedSourceBackupMode, EncryptedSourceBackupView};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use cognivium_storage_local::{
    LocalStorage, LocalStorageConfig, StorageResources, TrustedEncryptedStorageRoot,
};
use cognivium_types::CommitSeq;
use cognivium_wal::{
    EncryptedWalReadOnly, EncryptedWalResources, EncryptedWalRuntime, EncryptedWalSettlementProof,
    OwnedEncryptedRoot, WalConfig, WalRecoveryMemory,
};

use super::{
    DatabaseLock, DatabaseLockMode,
    encrypted_history::{
        EncryptedHistoryReadContext, EncryptedHistorySource, EncryptedReadOnlyHistorySource,
    },
    encrypted_root,
};
use crate::engine::recovery_pack::encrypted_anchor::owned::{PackHistory, PackOwners};
use crate::engine::{
    DatabaseConfig, Error, IndexMemoryRuntime, PagedFullTextResources, PagedVectorResources,
    Result, State,
    indexes::{
        build_index_registry,
        encrypted_active::{EncryptedActiveIndexSet, build_encrypted_active_index_set},
    },
    memory_consolidation_memory::MemoryConsolidationMemory,
    recovery::RecoveryProofMemory,
    storage_error,
};

fn encrypted_replication_metadata(
    view: &EncryptedSourceBackupView<'_>,
) -> EncryptedReplicationBackup {
    match view.mode() {
        EncryptedSourceBackupMode::TailOnly => {
            EncryptedReplicationBackup::tail_only(view.available_after())
        }
        EncryptedSourceBackupMode::RetainedInventory => {
            EncryptedReplicationBackup::retained_inventory(view.available_after())
        }
    }
}

#[allow(dead_code)] // Later public encrypted operation slices remain private here.
mod index_runtime;
mod read_only_runtime;
#[cfg(test)]
pub(in crate::engine) use index_runtime::EncryptedCheckpointExecutionResult;
pub(in crate::engine) use index_runtime::EncryptedDatabaseRuntime;
pub(in crate::engine) use index_runtime::{
    EncryptedCheckpointExecutionResources, EncryptedCheckpointRetirementReport,
    EncryptedCheckpointRetirementState,
};
#[cfg(unix)]
pub(in crate::engine) use index_runtime::{
    EncryptedRetentionBuildFault, EncryptedRetentionBuildRequest, EncryptedRetentionCandidate,
};
pub(in crate::engine) use read_only_runtime::EncryptedReadOnlyRuntime;

mod artifact_backup;
mod backup_history_digest;
mod backup_restore;
mod backup_verification;
mod captured_backup_data;
mod online_backup;
mod retention_artifacts;
#[cfg(unix)]
#[allow(dead_code)] // Private durable capability; Some writer follows recovery gates.
mod root_upgrade;
#[cfg(unix)]
pub(in crate::engine) use root_upgrade::retention::{
    DurableRetentionWal, ReservedRetentionWal, RetentionRootCommit,
};
#[cfg(all(test, unix))]
#[path = "encrypted_bootstrap/tests/root_upgrade_backup.rs"]
mod root_upgrade_backup_tests;
#[cfg(all(test, unix))]
#[path = "encrypted_bootstrap/tests/root_upgrade_fixture.rs"]
mod root_upgrade_fixture;
#[cfg(all(test, unix))]
#[path = "encrypted_bootstrap/tests/root_upgrade_process.rs"]
mod root_upgrade_process_tests;
#[cfg(unix)]
mod upgrade_debt;
mod wal_backup_sources;
mod wal_owner;
#[cfg(test)]
pub(in crate::engine) use artifact_backup::CapturedIndexArtifactBackup;
mod review_directory;

#[derive(Clone)]
pub(in crate::engine) struct EncryptedBootstrapRoot {
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub active_key_id: String,
    pub historical_key_ids: Vec<String>,
}

#[derive(Clone)]
pub(in crate::engine) struct EncryptedBootstrapResources {
    pub wal_config: WalConfig,
    pub wal_memory: WalRecoveryMemory,
    pub storage_config: LocalStorageConfig,
    pub storage_resources: StorageResources,
    pub governor: DeviceIoGovernor,
    pub provider: Arc<dyn KeyProvider>,
    pub artifact_load_memory: ArtifactLoadMemory,
    pub artifact_encryption_memory: SharedMemoryBudget,
    pub encrypted_replication_control_memory: SharedMemoryBudget,
    pub encrypted_replication_export_memory: SharedMemoryBudget,
    pub encrypted_replication_backup_memory: SharedMemoryBudget,
    pub artifact_max_file_bytes: u64,
    pub artifact_max_generation_bytes: u64,
    pub artifact_capacity_emergency_reserve_bytes: u64,
    pub root: EncryptedBootstrapRoot,
}

pub(in crate::engine) struct EncryptedBootstrap {
    pub wal: EncryptedWalRuntime,
    pub storage: LocalStorage,
    pub artifact_store: EncryptedLocalArtifactStore,
    // Field order keeps the exclusive root lock alive through all owners' drop.
    _lock: DatabaseLock,
}

#[derive(Clone, Copy)]
enum BackupTargetLayout {
    Unpublished,
    Published,
    Installed,
}

#[derive(Clone)]
pub(in crate::engine) struct EncryptedReplayResources<'a> {
    pub page_codecs: PageCodecRuntime,
    pub proof_memory: RecoveryProofMemory,
    pub catalog_memory: &'a SharedMemoryBudget,
    pub replay_memory: &'a MemoryConsolidationMemory,
    pub projection_memory: SharedMemoryBudget,
}

pub(in crate::engine) struct EncryptedIndexRuntimeResources<'a> {
    pub index_memory: &'a IndexMemoryRuntime,
    pub metadata_memory: &'a SharedMemoryBudget,
    pub paged_vector: &'a PagedVectorResources,
    pub paged_fulltext: &'a PagedFullTextResources,
    pub learned_sparse: Option<&'a crate::engine::learned_sparse::LearnedSparseRuntime>,
}

/// All semantic state is private and Storage remains recovery-pending. The
/// lock outlives all physical owners and the private State.
pub(in crate::engine) struct EncryptedReplayedBootstrap {
    config: DatabaseConfig,
    pack_owners: PackOwners,
    wal: wal_owner::WalOwnerSlot,
    storage: Arc<LocalStorage>,
    state: State,
    artifact_store: Arc<EncryptedLocalArtifactStore>,
    unresolved: Option<super::encrypted_unresolved::UnresolvedReplayEvidence>,
    pack_reclaim: cognivium_recovery_pack_local::ReclaimReport,
    wal_reclaim: cognivium_wal::EncryptedReclaimReport,
    database_dir: PathBuf,
    backup_wal_memory: WalRecoveryMemory,
    backup_storage_config: LocalStorageConfig,
    backup_storage_resources: StorageResources,
    backup_governor: DeviceIoGovernor,
    backup_provider: Arc<dyn KeyProvider>,
    backup_artifact_load_memory: ArtifactLoadMemory,
    backup_artifact_encryption_memory: SharedMemoryBudget,
    backup_catalog_memory: SharedMemoryBudget,
    encrypted_replication_control_memory: SharedMemoryBudget,
    encrypted_replication_export_memory: SharedMemoryBudget,
    encrypted_replication_backup_memory: SharedMemoryBudget,
    backup_root: EncryptedBootstrapRoot,
    storage_replay_ready: bool,
    _lock: DatabaseLock,
}

/// Fully authenticated physical and semantic owners for an installed
/// encrypted database opened without any write capability.
pub(in crate::engine) struct EncryptedReadOnlyBootstrap {
    retention_config: crate::engine::retention_runtime::RetentionRuntimeConfig,
    wal: EncryptedWalReadOnly,
    storage: Arc<LocalStorage>,
    state: State,
    artifact_store: Arc<EncryptedLocalArtifactStore>,
    // Field order keeps the shared database lock alive through every reader.
    _lock: DatabaseLock,
}

struct EncryptedReadOnlyTarget {
    wal: EncryptedWalReadOnly,
    storage: Arc<LocalStorage>,
    state: State,
    artifact_store: Option<Arc<EncryptedLocalArtifactStore>>,
}

impl EncryptedReplayedBootstrap {
    #[allow(dead_code)] // Production Database handoff follows this private proof.
    pub(super) fn open_active_indexes(
        &self,
        resources: EncryptedIndexRuntimeResources<'_>,
    ) -> Result<EncryptedActiveIndexSet> {
        let registry = build_index_registry(
            resources.paged_vector,
            resources.paged_fulltext,
            resources.learned_sparse,
        )?;
        build_encrypted_active_index_set(
            &self.state,
            registry,
            &self.artifact_store,
            resources.index_memory,
            resources.metadata_memory,
            resources.learned_sparse,
        )
    }

    /// Retain captured root and physical-input owners through copy/verification.
    pub(in crate::engine) fn with_private_backup_plan<T>(
        &mut self,
        config: &DatabaseConfig,
        replay: &EncryptedReplayResources<'_>,
        encrypted_replication: Option<&EncryptedSourceBackupView<'_>>,
        run: impl FnOnce(BackupPlan) -> Result<T>,
    ) -> Result<T> {
        if config.data_dir != self.database_dir
            || self.state.commit_seq != self.wal.head()
            || self.storage.head().map_err(storage_error)?.0 != self.wal.head()
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted backup owner paths or heads disagree".into(),
            });
        }
        if !self
            .backup_catalog_memory
            .shares_account(replay.catalog_memory)
        {
            return Err(Error::CodedConflict {
                code: "ENCRYPTED_BACKUP_CATALOG_ACCOUNT".into(),
                message: "encrypted backup requires its original catalog account".into(),
            });
        }
        let artifacts = self.capture_index_artifact_backup(Deadline::unbounded())?;
        let data = self.capture_root_backup_data(artifacts.clone())?;
        encrypted_root::validate(
            &self.database_dir,
            self.backup_root.database_id,
            &self.backup_governor,
            IoContext::maintenance(),
        )?;
        let mut plan = BackupPlan::new(BackupLimits::default())
            .and_then(|plan| plan.with_source_owner_memory(&self.backup_catalog_memory))
            .map_err(crate::engine::backup::backup_error)?;
        if let Some(digest) = crate::engine::backup::hook_trust_snapshot_digest(config)? {
            plan = plan
                .with_hook_trust_snapshot_digest(digest)
                .map_err(crate::engine::backup::backup_error)?;
        }
        if let Some(view) = encrypted_replication {
            plan = plan
                .with_encrypted_replication(encrypted_replication_metadata(view))
                .map_err(crate::engine::backup::backup_error)?;
            for file in view.files() {
                crate::engine::backup::add_source(
                    &mut plan,
                    format!("replication-encrypted/{}", file.relative_path()),
                    file.source().to_path_buf(),
                    Some(&FileIntegrity {
                        bytes: file.bytes(),
                        digest: file.digest().clone(),
                    }),
                    &self.backup_governor,
                )?;
            }
        }
        for name in ["FORMAT", "DATABASE_ID"] {
            crate::engine::backup::add_source(
                &mut plan,
                name.into(),
                self.database_dir.join(name),
                None,
                &self.backup_governor,
            )?;
        }
        data.authenticate_into_plan(config, replay, &mut plan)?;
        artifacts.authenticate()?.add_to_plan(&mut plan)?;
        run(plan)
    }

    /// Extends the portable backup inventory with the fixed, owner-known
    /// control members retained only by a writable installed database. No
    /// directory discovery or orphan adoption is performed.
    pub(in crate::engine) fn with_private_generation_plan<T>(
        &mut self,
        config: &DatabaseConfig,
        replay: &EncryptedReplayResources<'_>,
        run: impl FnOnce(BackupPlan, Vec<PathBuf>) -> Result<T>,
    ) -> Result<T> {
        let database_dir = self.database_dir.clone();
        let governor = self.backup_governor.clone();
        self.with_private_backup_plan(config, replay, None, |plan| {
            let fixed = [
                "wal/MANIFEST-0.enc",
                "wal/MANIFEST-1.enc",
                "base/MANIFEST-0.enc",
                "base/MANIFEST-1.enc",
                "index-artifacts/FORMAT",
            ];
            let mut private = Vec::new();
            private
                .try_reserve_exact(fixed.len())
                .map_err(|_| Error::Backpressure {
                    code: "MEMORY_ALLOCATION_FAILED".into(),
                    message: "encrypted generation private inventory allocation failed".into(),
                })?;
            for relative in fixed {
                if plan.sources().contains_key(relative) {
                    continue;
                }
                let path = database_dir.join(relative);
                let present = super::io::metadata(&governor, IoContext::maintenance(), || {
                    match fs::symlink_metadata(&path) {
                        Ok(metadata)
                            if metadata.file_type().is_file()
                                && !metadata.file_type().is_symlink() =>
                        {
                            Ok(true)
                        }
                        Ok(_) => Err(std::io::Error::other(
                            "encrypted generation control member is not a regular file",
                        )),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
                        Err(error) => Err(error),
                    }
                })?;
                if present {
                    private.push(path);
                }
            }
            if !private
                .iter()
                .any(|path| path.ends_with("index-artifacts/FORMAT"))
                && !plan.sources().contains_key("index-artifacts/FORMAT")
            {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "installed encrypted index namespace marker is absent".into(),
                });
            }
            run(plan, private)
        })
    }

    fn backup_target_resources(
        &self,
        config: &DatabaseConfig,
        destination_io: DeviceIoGovernor,
    ) -> EncryptedBootstrapResources {
        EncryptedBootstrapResources {
            wal_config: config.wal.clone(),
            wal_memory: self.backup_wal_memory.clone(),
            storage_config: self.backup_storage_config.clone(),
            storage_resources: StorageResources::new_with_memory_domains(
                self.backup_storage_resources.retained_memory().clone(),
                self.backup_storage_resources.columnar_read_memory().clone(),
                self.backup_storage_resources.metadata_memory().clone(),
                self.backup_storage_resources.column_codecs().clone(),
                destination_io.clone(),
            ),
            governor: destination_io.clone(),
            provider: self.backup_provider.clone(),
            artifact_load_memory: self.backup_artifact_load_memory.clone(),
            artifact_encryption_memory: self.backup_artifact_encryption_memory.clone(),
            encrypted_replication_control_memory: self.encrypted_replication_control_memory.clone(),
            encrypted_replication_export_memory: self.encrypted_replication_export_memory.clone(),
            encrypted_replication_backup_memory: self.encrypted_replication_backup_memory.clone(),
            artifact_max_file_bytes: config.index_artifact_max_file_bytes,
            artifact_max_generation_bytes: config.index_artifact_max_generation_bytes,
            artifact_capacity_emergency_reserve_bytes: config
                .index_artifact_emergency_reserve_bytes,
            root: self.backup_root.clone(),
        }
    }

    /// Publish a private encrypted snapshot while every source owner remains
    /// pinned. The destination governor must be resolved by the caller.
    #[cfg(test)]
    fn publish_private_backup(
        &mut self,
        config: &DatabaseConfig,
        replay: &EncryptedReplayResources<'_>,
        output: &Path,
        destination_io: DeviceIoGovernor,
        encrypted_replication: Option<&EncryptedSourceBackupView<'_>>,
    ) -> Result<BackupManifest> {
        let expected_head = self.wal.head();
        let target_config = config.clone();
        let replication_metadata = encrypted_replication.map(encrypted_replication_metadata);
        let target_resources = self.backup_target_resources(config, destination_io.clone());
        let backup_io = BackupIo::new(
            self.backup_governor.clone(),
            destination_io,
            IoContext::bulk(),
        )
        .with_capacity_emergency_reserve_bytes(config.backup_capacity_emergency_reserve_bytes)
        .map_err(crate::engine::backup::backup_error)?;
        self.with_private_backup_plan(config, replay, encrypted_replication, |plan| {
            cognivium_backup_local::publish_with_io(
                plan,
                output,
                expected_head,
                crate::engine::now_millis(),
                &backup_io,
                |target| {
                    let mut config = target_config;
                    config.data_dir = target.to_path_buf();
                    let result = if let Some(metadata) = &replication_metadata {
                        EncryptedBootstrap::verify_encrypted_replication_backup(
                            &config,
                            &target_resources,
                            metadata,
                            None,
                        )
                        .and_then(|_| {
                            EncryptedBootstrap::validate_backup_target(
                                &config,
                                &target_resources,
                                replay,
                                expected_head,
                                BackupTargetLayout::Unpublished,
                                true,
                            )
                        })
                    } else {
                        EncryptedBootstrap::validate_existing_backup_target(
                            &config,
                            &target_resources,
                            replay,
                            expected_head,
                        )
                    };
                    result.map_err(|error| match error {
                        Error::Backpressure { code, message } => StableError {
                            code,
                            message,
                            retryable: true,
                        },
                        other => StableError::new("BACKUP_CORRUPT", other.to_string()),
                    })
                },
            )
            .map_err(crate::engine::backup::backup_error)
        })
    }

    /// Consume the private bootstrap so any failed WAL publication also drops
    /// Storage, State and the root lock. This never opens Storage's write gate.
    fn publish_unresolved_settlement(self) -> Result<Self> {
        let Some(candidate) = self.unresolved else {
            return Ok(self);
        };
        let previous = self
            .wal
            .access()?
            .settlement_checkpoint()
            .map_err(crate::wal::map_error)?;
        if previous
            .as_ref()
            .is_some_and(|checkpoint| checkpoint.covered_range_count == candidate.range_count)
        {
            return Ok(self);
        }
        let proof = EncryptedWalSettlementProof {
            covered_range_count: candidate.range_count,
            covered_head: candidate.wal_head,
            record_count: candidate.record_count,
            replay_digest: candidate.digest,
        };
        self.wal
            .access()?
            .publish_settlement(proof)
            .map_err(crate::wal::map_error)?;
        if self
            .wal
            .access()?
            .settlement_checkpoint()
            .map_err(crate::wal::map_error)?
            != Some(proof)
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted WAL settlement publication differs".into(),
            });
        }
        Ok(self)
    }
}

impl EncryptedBootstrapResources {
    fn require_shared_io_domain(&self) -> Result<()> {
        if !self
            .storage_resources
            .device_io()
            .shares_domain(&self.governor)
        {
            return Err(Error::InvalidInput(
                "encrypted WAL and Storage must share the device I/O domain".into(),
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn wal_resources(&self) -> EncryptedWalResources {
        EncryptedWalResources {
            config: self.wal_config.clone(),
            governor: self.governor.clone(),
            memory: self.wal_memory.clone(),
            provider: self.provider.clone(),
            root: OwnedEncryptedRoot {
                database_id: self.root.database_id,
                security_domain: self.root.security_domain,
                key_id: self.root.active_key_id.clone(),
                historical_key_ids: self.root.historical_key_ids.clone(),
            },
        }
    }

    fn storage_root<'a>(
        root: &'a EncryptedBootstrapRoot,
        historical_keys: &'a [&'a str],
    ) -> TrustedEncryptedStorageRoot<'a> {
        TrustedEncryptedStorageRoot {
            database_id: root.database_id,
            security_domain: root.security_domain,
            active_key_id: &root.active_key_id,
            historical_key_ids: historical_keys,
        }
    }

    fn artifact_root(&self) -> EncryptedArtifactRootConfig {
        EncryptedArtifactRootConfig {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            active_key_id: self.root.active_key_id.clone(),
            historical_key_ids: self.root.historical_key_ids.clone(),
        }
    }

    fn open_artifact_store(&self, database_dir: &Path) -> Result<EncryptedLocalArtifactStore> {
        EncryptedLocalArtifactStore::open_writable_with_resources(
            database_dir.join("index-artifacts"),
            self.governor.clone(),
            self.artifact_load_memory.clone(),
            self.artifact_encryption_memory.clone(),
            self.provider.clone(),
            self.artifact_root(),
        )
        .and_then(|store| {
            store.with_limits(
                self.artifact_max_file_bytes,
                self.artifact_max_generation_bytes,
            )
        })
        .map(|store| {
            store.with_capacity_emergency_reserve_bytes(
                self.artifact_capacity_emergency_reserve_bytes,
            )
        })
        .map_err(encrypted_index_artifact_error)
    }

    fn open_existing_artifact_store_read_only(
        &self,
        database_dir: &Path,
    ) -> Result<EncryptedLocalArtifactStore> {
        EncryptedLocalArtifactStore::open_existing_read_only_with_resources(
            database_dir.join("index-artifacts"),
            self.governor.clone(),
            self.artifact_load_memory.clone(),
            self.artifact_encryption_memory.clone(),
            self.provider.clone(),
            self.artifact_root(),
        )
        .and_then(|store| {
            store.with_limits(
                self.artifact_max_file_bytes,
                self.artifact_max_generation_bytes,
            )
        })
        .map(|store| {
            store.with_capacity_emergency_reserve_bytes(
                self.artifact_capacity_emergency_reserve_bytes,
            )
        })
        .map_err(encrypted_index_artifact_error)
    }
}

pub(in crate::engine) fn encrypted_index_artifact_error(error: StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.code == "BUDGET_EXCEEDED" || error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if error.code == "INCOMPATIBLE_FORMAT" {
        Error::IncompatibleFormat(error.message)
    } else {
        Error::Corruption {
            offset: 0,
            reason: format!("encrypted index artifact {}: {}", error.code, error.message),
        }
    }
}

#[cfg(feature = "fault-injection")]
fn attach_index_reencryption_faults(
    config: &DatabaseConfig,
    store: EncryptedLocalArtifactStore,
) -> EncryptedLocalArtifactStore {
    match &config.index_reencryption_faults {
        Some(faults) => store.with_fault_controllers(faults.publication(), faults.reclamation()),
        None => store,
    }
}

pub(in crate::engine) fn encrypted_index_artifact_physical_binding(
    artifact: &GenerationArtifact,
) -> Result<EncryptedArtifactPhysicalBinding> {
    let encryption = artifact.encryption.as_deref().ok_or_else(|| {
        Error::IncompatibleFormat(
            "encrypted database catalog contains a plaintext index artifact binding".into(),
        )
    })?;
    EncryptedArtifactPhysicalBinding::new(
        encryption.format_version,
        encryption.encrypted_manifest_digest.clone(),
    )
    .map_err(encrypted_index_artifact_error)
}

fn require_encrypted_index_artifact_bindings(state: &State) -> Result<()> {
    state
        .catalog
        .index_catalog
        .visit_bound_generation_artifacts(|_, artifact| {
            if artifact.encryption.is_none() {
                Err(Error::IncompatibleFormat(
                    "encrypted database catalog contains a plaintext index artifact binding".into(),
                ))
            } else {
                Ok(())
            }
        })
        .map_err(encrypted_index_artifact_error)??;
    retention_artifacts::require_bindings(state)?;
    Ok(())
}

fn authenticate_encrypted_index_artifacts(
    state: &State,
    store: &EncryptedLocalArtifactStore,
) -> Result<()> {
    state
        .catalog
        .index_catalog
        .visit_bound_generation_artifacts(|generation, artifact| {
            let binding = encrypted_index_artifact_physical_binding(artifact)?;
            let key = ArtifactKey {
                index_id: generation.descriptor.id.clone(),
                generation: generation.descriptor.generation,
            };
            let snapshot = store
                .open_range_bound(&key, &binding)
                .map_err(encrypted_index_artifact_error)?;
            validate_encrypted_index_artifact_binding(
                &snapshot.manifest.body,
                &snapshot.manifest.manifest_digest,
                generation,
                artifact,
            )
        })
        .map_err(encrypted_index_artifact_error)??;
    retention_artifacts::authenticate(state, store)?;
    Ok(())
}

fn reconcile_unbound_encrypted_index_artifacts(
    state: &State,
    store: &EncryptedLocalArtifactStore,
) -> Result<cognivium_index_artifact_local::EncryptedArtifactReconcileReport> {
    retention_artifacts::require_bindings(state)?;
    let maximum = retention_artifacts::generation_count(state)?;
    let mut snapshot = store
        .prepare_catalog_snapshot(maximum)
        .map_err(encrypted_index_artifact_error)?;
    retention_artifacts::bind_snapshot(state, &mut snapshot, store.load_memory_budget())?;
    snapshot.reconcile().map_err(encrypted_index_artifact_error)
}

#[derive(Debug)]
struct ReclaimedEncryptedArtifact {
    key: ArtifactKey,
    logical_manifest_digest: Digest,
    binding: EncryptedArtifactPhysicalBinding,
    _memory: MemoryReservation,
}

#[derive(Debug, Default)]
struct ReclaimedEncryptedArtifactPage {
    items: Vec<ReclaimedEncryptedArtifact>,
    _memory: Option<MemoryReservation>,
}

impl ReclaimedEncryptedArtifactPage {
    fn push(
        &mut self,
        id: &cognivium_types::IndexId,
        generation: cognivium_types::Generation,
        artifact: &GenerationArtifact,
        memory: &SharedMemoryBudget,
    ) -> cognivium_common::Result<()> {
        if self.items.len() == MAX_CATALOG_SCAN_EXAMINED {
            return Err(StableError::new(
                "ARTIFACT_LIMIT",
                "encrypted reclamation page exceeds its bound",
            ));
        }
        let binding = encrypted_index_artifact_physical_binding(artifact).map_err(|_| {
            StableError::new(
                "INCOMPATIBLE_FORMAT",
                "encrypted reclaimed artifact binding is invalid",
            )
        })?;
        if self._memory.is_none() {
            let bytes = size_of::<ReclaimedEncryptedArtifact>()
                .checked_mul(MAX_CATALOG_SCAN_EXAMINED)
                .and_then(|bytes| bytes.checked_add(size_of::<Self>() + 256))
                .ok_or_else(|| {
                    StableError::new(
                        "ARTIFACT_MEMORY_SIZE",
                        "encrypted reclamation page charge overflows",
                    )
                })?;
            let reservation = memory.reserve(bytes)?;
            self.items
                .try_reserve_exact(MAX_CATALOG_SCAN_EXAMINED)
                .map_err(|_| {
                    StableError::new(
                        "ARTIFACT_MEMORY",
                        "encrypted reclamation page allocation failed",
                    )
                })?;
            self._memory = Some(reservation);
        }
        let reservation = memory.reserve(
            id.as_str()
                .len()
                .checked_add(2 * ("blake3".len() + 64) + 256)
                .ok_or_else(|| {
                    StableError::new(
                        "ARTIFACT_MEMORY_SIZE",
                        "encrypted reclamation identity charge overflows",
                    )
                })?,
        )?;
        self.items.push(ReclaimedEncryptedArtifact {
            key: ArtifactKey {
                index_id: id.clone(),
                generation,
            },
            logical_manifest_digest: artifact.manifest_digest.clone(),
            binding,
            _memory: reservation,
        });
        Ok(())
    }
}

/// Removes only authenticated terminal generations. Unknown generations are
/// handled by the later full namespace reconciliation, never conflated with a
/// Catalog-authorized reclamation.
fn reconcile_reclaimed_encrypted_index_artifacts(
    state: &State,
    store: &EncryptedLocalArtifactStore,
) -> Result<cognivium_index_artifact_local::EncryptedArtifactReconcileReport> {
    let total = state
        .catalog
        .index_catalog
        .generation_count()
        .map_err(encrypted_index_artifact_error)?;
    let candidates = total
        .checked_mul(2)
        .and_then(|count| count.checked_add(1))
        .ok_or_else(|| Error::InvalidInput("encrypted reclamation work overflows".into()))?;
    let io_bytes = u64::try_from(total)
        .ok()
        .and_then(|count| {
            count.checked_mul(cognivium_index_artifact_local::MAX_MANIFEST_BYTES as u64 + 1)
        })
        .ok_or_else(|| Error::InvalidInput("encrypted reclamation I/O work overflows".into()))?;
    let mut work = ResourceBudget::new(candidates, io_bytes, Deadline::unbounded());
    let filter = IndexReclamationFilter {
        index_id: None,
        reclaimed_through: CommitSeq(state.commit_seq),
        excluded_commit: None,
    };
    let mut cursor = None;
    let mut report = cognivium_index_artifact_local::EncryptedArtifactReconcileReport::default();
    loop {
        let mut page = ReclaimedEncryptedArtifactPage::default();
        let progress = state
            .catalog
            .index_catalog
            .visit_reclamation_artifact_page(
                IndexReclamationPageRequest {
                    after: cursor.as_ref(),
                    filter: &filter,
                    maximum_examined: MAX_CATALOG_SCAN_EXAMINED,
                },
                store.load_memory_budget(),
                &mut work,
                |id, generation, artifact| {
                    page.push(id, generation, artifact, store.load_memory_budget())
                },
            )
            .map_err(encrypted_index_artifact_error)?;
        if !page.items.is_empty() {
            let mut session = store
                .begin_reclamation_recovery(&mut work)
                .map_err(encrypted_index_artifact_error)?;
            for identity in &page.items {
                match session
                    .reconcile_bound(
                        &identity.key,
                        &identity.logical_manifest_digest,
                        &identity.binding,
                        "catalog reclaimed encrypted artifact",
                    )
                    .map_err(encrypted_index_artifact_error)?
                {
                    ArtifactReclamationOutcome::Quarantined(receipt) => {
                        report.quarantined = report.quarantined.saturating_add(1);
                        report.quarantined_bytes =
                            report.quarantined_bytes.saturating_add(receipt.moved_bytes);
                    }
                    ArtifactReclamationOutcome::AbsentAfterBarrier => {}
                }
            }
        }
        report.examined = report.examined.saturating_add(page.items.len());
        cursor = progress.into_continuation();
        if cursor.is_none() {
            break;
        }
    }
    Ok(report)
}

pub(in crate::engine) fn validate_encrypted_index_artifact_binding(
    logical_body: &ArtifactManifestBody,
    logical_manifest_digest: &Digest,
    generation: &GenerationRecord,
    artifact: &GenerationArtifact,
) -> Result<()> {
    let expected_descriptor_digest =
        descriptor_digest(&generation.descriptor).map_err(encrypted_index_artifact_error)?;
    let seed = &logical_body.seed;
    if logical_manifest_digest != &artifact.manifest_digest
        || seed.key.index_id != generation.descriptor.id
        || seed.key.generation != generation.descriptor.generation
        || seed.provider != generation.descriptor.provider
        || seed.format != generation.descriptor.format
        || seed.descriptor_digest != expected_descriptor_digest
        || seed.config_digest != generation.descriptor.config_digest
        || seed.watermark != artifact.watermark
        || logical_body.total_bytes != artifact.total_bytes
    {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted index artifact differs from its authenticated catalog binding"
                .into(),
        });
    }
    Ok(())
}

fn has_bound_encrypted_artifacts(state: &State) -> Result<bool> {
    let mut present = false;
    state
        .catalog
        .index_catalog
        .visit_bound_generation_artifacts(|_, _| {
            present = true;
            Ok::<(), Error>(())
        })
        .map_err(encrypted_index_artifact_error)??;
    state
        .catalog
        .retention_catalog
        .visit_bound_generations(|_, _| {
            present = true;
            Ok::<(), Error>(())
        })
        .map_err(encrypted_index_artifact_error)??;
    Ok(present)
}

fn validate_encrypted_index_artifact_backup_namespace(
    state: &State,
    store: &EncryptedLocalArtifactStore,
    allow_runtime_directories: bool,
) -> Result<()> {
    retention_artifacts::require_bindings(state)?;
    let maximum = retention_artifacts::generation_count(state)?;
    let mut snapshot = store
        .prepare_catalog_validation_snapshot(maximum)
        .map_err(encrypted_index_artifact_error)?;
    retention_artifacts::bind_snapshot(state, &mut snapshot, store.load_memory_budget())?;
    if allow_runtime_directories {
        snapshot
            .validate_installed_authority_exact()
            .map_err(encrypted_index_artifact_error)?;
    } else {
        snapshot
            .validate_backup_exact()
            .map_err(encrypted_index_artifact_error)?;
    }
    authenticate_encrypted_index_artifacts(state, store)
}

impl EncryptedBootstrap {
    /// Selects the authenticated zero-head or nonempty replay path and returns
    /// one representation suitable for the live encrypted runtime handoff.
    pub(in crate::engine) fn open_replayed_for_runtime(
        config: &DatabaseConfig,
        resources: EncryptedBootstrapResources,
        replay: EncryptedReplayResources<'_>,
    ) -> Result<EncryptedReplayedBootstrap> {
        match Self::open_empty(&config.data_dir, resources.clone()) {
            Ok(empty) => {
                let pack_owners = PackOwners::new(
                    replay.catalog_memory,
                    resources.root.database_id,
                    resources.root.security_domain,
                    &resources.root.active_key_id,
                )?;
                let mut state = State::for_retention_recovery(
                    replay.catalog_memory,
                    config.retention_catalog_limits,
                    config.history_directory_limit(),
                    config.hook_trust_roots.clone(),
                    config.hook_trust_snapshot.clone(),
                )?;
                state.finish_retention_recovery(config.retention_catalog_limits)?;
                let EncryptedBootstrap {
                    _lock: mut lock,
                    wal,
                    storage,
                    artifact_store,
                } = empty;
                #[cfg(feature = "fault-injection")]
                let artifact_store = attach_index_reencryption_faults(config, artifact_store);
                Ok(EncryptedReplayedBootstrap {
                    config: config.clone(),
                    pack_owners,
                    wal: wal_owner::WalOwnerSlot::new(wal, replay.catalog_memory, &mut lock)?,
                    storage: Arc::new(storage),
                    state,
                    artifact_store: Arc::new(artifact_store),
                    unresolved: None,
                    pack_reclaim: cognivium_recovery_pack_local::ReclaimReport::default(),
                    wal_reclaim: cognivium_wal::EncryptedReclaimReport::default(),
                    database_dir: config.data_dir.clone(),
                    backup_wal_memory: resources.wal_memory,
                    backup_storage_config: resources.storage_config,
                    backup_storage_resources: resources.storage_resources,
                    backup_governor: resources.governor,
                    backup_provider: resources.provider,
                    backup_artifact_load_memory: resources.artifact_load_memory,
                    backup_artifact_encryption_memory: resources.artifact_encryption_memory,
                    backup_catalog_memory: replay.catalog_memory.clone(),
                    encrypted_replication_control_memory: resources
                        .encrypted_replication_control_memory,
                    encrypted_replication_export_memory: resources
                        .encrypted_replication_export_memory,
                    encrypted_replication_backup_memory: resources
                        .encrypted_replication_backup_memory,
                    backup_root: resources.root,
                    storage_replay_ready: true,
                    _lock: lock,
                })
            }
            Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_REPLAY_REQUIRED" => {
                Self::open_nonempty_replayed(config, resources, replay)
            }
            Err(error) => Err(error),
        }
    }

    /// Verify one private backup target without a writable restart. The caller
    /// must keep the target namespace stable throughout this complete scan.
    pub(super) fn validate_existing_backup_target(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
        expected_head: u64,
    ) -> Result<()> {
        Self::validate_backup_target(
            config,
            resources,
            replay,
            expected_head,
            BackupTargetLayout::Unpublished,
            false,
        )
    }

    pub(in crate::engine) fn validate_installed_restore_target_locked(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
        expected_head: u64,
    ) -> Result<()> {
        Self::validate_backup_target(
            config,
            resources,
            replay,
            expected_head,
            BackupTargetLayout::Installed,
            false,
        )
    }

    /// Opens one installed encrypted generation under a shared database lock.
    /// Every returned owner is immutable; replay may extend only the private
    /// in-memory Storage suffix and never opens the Storage write gate.
    pub(in crate::engine) fn open_installed_read_only(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
        expected_head: u64,
    ) -> Result<EncryptedReadOnlyBootstrap> {
        let lock = DatabaseLock::acquire_with_mode(
            &config.data_dir,
            &resources.governor,
            IoContext::commit_recovery(),
            DatabaseLockMode::ExistingReadOnly,
        )?;
        let target = Self::open_backup_target_read_only(
            config,
            resources,
            replay,
            expected_head,
            BackupTargetLayout::Installed,
            false,
        )?;
        let artifact_store = target.artifact_store.ok_or_else(|| Error::Corruption {
            offset: 0,
            reason: "installed encrypted target has no index artifact namespace".into(),
        })?;
        Ok(EncryptedReadOnlyBootstrap {
            retention_config: config.retention_runtime,
            wal: target.wal,
            storage: target.storage,
            state: target.state,
            artifact_store,
            _lock: lock,
        })
    }

    fn validate_backup_target(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
        expected_head: u64,
        layout: BackupTargetLayout,
        encrypted_replication_present: bool,
    ) -> Result<()> {
        let _target = Self::open_backup_target_read_only(
            config,
            resources,
            replay,
            expected_head,
            layout,
            encrypted_replication_present,
        )?;
        Ok(())
    }

    fn open_backup_target_read_only(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
        expected_head: u64,
        layout: BackupTargetLayout,
        encrypted_replication_present: bool,
    ) -> Result<EncryptedReadOnlyTarget> {
        resources.require_shared_io_domain()?;
        if resources.wal_config != config.wal || resources.storage_config != config.storage {
            return Err(Error::InvalidInput(
                "encrypted backup target resources differ from database policy".into(),
            ));
        }
        let context = IoContext::commit_recovery();
        encrypted_root::validate(
            &config.data_dir,
            resources.root.database_id,
            &resources.governor,
            context,
        )?;
        let mut allowed = match layout {
            BackupTargetLayout::Published => vec![
                "FORMAT",
                "DATABASE_ID",
                "wal",
                "base",
                "recovery-encrypted",
                "index-artifacts",
                cognivium_backup_local::MANIFEST,
            ],
            BackupTargetLayout::Installed => vec![
                "LOCK",
                "FORMAT",
                "DATABASE_ID",
                "wal",
                "base",
                "recovery-encrypted",
                "index-artifacts",
                "projection-scratch",
            ],
            BackupTargetLayout::Unpublished => vec![
                "FORMAT",
                "DATABASE_ID",
                "wal",
                "base",
                "recovery-encrypted",
                "index-artifacts",
            ],
        };
        if encrypted_replication_present {
            allowed.push("replication-encrypted");
        }
        encrypted_root::require_only_root_entries(
            &config.data_dir,
            &allowed,
            &resources.governor,
            context,
        )?;
        let wal = EncryptedWalReadOnly::open_existing_with_resources(
            &config.data_dir,
            resources.wal_resources(),
        )
        .map_err(crate::wal::map_error)?;
        if wal.head() != expected_head {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted backup target WAL head differs from source snapshot".into(),
            });
        }
        let historical_keys: Vec<_> = resources
            .root
            .historical_key_ids
            .iter()
            .map(String::as_str)
            .collect();
        let storage_root =
            EncryptedBootstrapResources::storage_root(&resources.root, &historical_keys);
        let storage = LocalStorage::open_existing_encrypted_read_only_with_resources(
            &config.data_dir,
            resources.storage_config.clone(),
            resources.storage_resources.clone(),
            resources.provider.as_ref(),
            storage_root,
        )
        .map_err(storage_error)?;
        let history = EncryptedReadOnlyHistorySource {
            wal: &wal,
            read: EncryptedHistoryReadContext {
                database_dir: &config.data_dir,
                pack_config: &config.recovery.pack,
                governor: &resources.governor,
                page_codecs: &replay.page_codecs,
                provider: resources.provider.as_ref(),
                root: &resources.root,
                memory: replay.catalog_memory,
            },
        };
        let (storage, state, unresolved) =
            super::encrypted_replay::replay_storage_suffix_read_only(
                &history,
                storage,
                config,
                replay.page_codecs.clone(),
                replay.proof_memory.clone(),
                replay.catalog_memory,
                replay.replay_memory,
            )?;
        if state.commit_seq != expected_head
            || storage.head().map_err(storage_error)? != CommitSeq(expected_head)
        {
            return Err(Error::Corruption {
                offset: 0,
                reason:
                    "encrypted backup target State or Storage head differs from source snapshot"
                        .into(),
            });
        }
        let checkpoint = wal.settlement_checkpoint().map_err(crate::wal::map_error)?;
        match (unresolved, checkpoint) {
            (None, None) => {}
            (Some(verified), Some(checkpoint))
                if verified.wal_head == checkpoint.covered_head
                    && verified.range_count == checkpoint.covered_range_count
                    && verified.record_count == checkpoint.record_count
                    && verified.digest == checkpoint.replay_digest => {}
            _ => {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "encrypted backup target settlement replay proof differs".into(),
                });
            }
        }
        require_encrypted_index_artifact_bindings(&state)?;
        let has_bound_artifacts = has_bound_encrypted_artifacts(&state)?;
        let artifact_store =
            if has_bound_artifacts || matches!(layout, BackupTargetLayout::Installed) {
                let artifact_store =
                    Arc::new(resources.open_existing_artifact_store_read_only(&config.data_dir)?);
                validate_encrypted_index_artifact_backup_namespace(
                    &state,
                    &artifact_store,
                    matches!(layout, BackupTargetLayout::Installed),
                )?;
                Some(artifact_store)
            } else if root_file_present(
                &config.data_dir,
                "index-artifacts",
                &resources.governor,
                context,
            )? {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "encrypted backup contains an unbound index artifact namespace".into(),
                });
            } else {
                None
            };
        Ok(EncryptedReadOnlyTarget {
            wal,
            storage: Arc::new(storage),
            state,
            artifact_store,
        })
    }

    /// Restart an existing nonempty encrypted WAL under one root lock. All
    /// returned business and Storage state stays private and recovery-pending.
    pub(super) fn open_nonempty_replayed(
        config: &DatabaseConfig,
        resources: EncryptedBootstrapResources,
        replay: EncryptedReplayResources<'_>,
    ) -> Result<EncryptedReplayedBootstrap> {
        resources.require_shared_io_domain()?;
        if resources.wal_config != config.wal || resources.storage_config != config.storage {
            return Err(Error::InvalidInput(
                "encrypted restart resources differ from database WAL or Storage policy".into(),
            ));
        }
        let database_dir = &config.data_dir;
        let context = IoContext::commit_recovery();
        let mut lock = DatabaseLock::acquire_with_mode(
            database_dir,
            &resources.governor,
            context,
            DatabaseLockMode::WritableOwner,
        )?;
        #[cfg(unix)]
        let pending_upgrade = upgrade_debt::inspect(&lock, database_dir, &resources)?;
        let stage = encrypted_root::classify_after_markers(
            database_dir,
            resources.root.database_id,
            &resources.governor,
            context,
        )?;
        if matches!(stage, encrypted_root::BootstrapState::InitializeWal) {
            return Err(Error::IncompatibleFormat(
                "nonempty encrypted restart requires a published WAL head".into(),
            ));
        }
        if matches!(stage, encrypted_root::BootstrapState::OpenExisting) {
            encrypted_root::require_only_root_entries(
                database_dir,
                &[
                    "LOCK",
                    "FORMAT",
                    "DATABASE_ID",
                    "wal",
                    "base",
                    "recovery-encrypted",
                    "index-artifacts",
                    "replication-encrypted",
                    "projection-scratch",
                    #[cfg(unix)]
                    ".FORMAT.retention-v3.upgrade",
                ],
                &resources.governor,
                context,
            )?;
        }
        let historical_keys: Vec<&str> = resources
            .root
            .historical_key_ids
            .iter()
            .map(String::as_str)
            .collect();
        let storage_root =
            EncryptedBootstrapResources::storage_root(&resources.root, &historical_keys);
        let wal_resources = resources.wal_resources();
        let inspected_head =
            EncryptedWalRuntime::inspect_existing_with_resources(database_dir, &wal_resources)
                .map_err(crate::wal::map_error)?;
        if inspected_head == 0 {
            return Err(Error::InvalidInput(
                "empty encrypted WAL belongs to the empty bootstrap path".into(),
            ));
        }
        // A legacy reader would erase encrypted Retention selectors. Prove
        // their absence through the complete read-only pack + WAL history
        // before constructing any writable WAL/Storage or reclaim capability.
        let needs_legacy_inspection = !encrypted_root::checked_format(
            database_dir,
            resources.root.database_id,
            &resources.governor,
            context,
        )?
        .supports_encrypted_retention();
        #[cfg(unix)]
        let upgrade_repair = pending_upgrade
            .map(|pending| pending.repair_nonempty(config, &resources, &replay, inspected_head))
            .transpose()?;
        #[cfg(unix)]
        let needs_legacy_inspection = needs_legacy_inspection && upgrade_repair.is_none();
        if needs_legacy_inspection {
            use super::encrypted_history::EncryptedRecordSource;
            let inspected = EncryptedWalReadOnly::open_existing_with_resources(
                database_dir,
                resources.wal_resources(),
            )
            .map_err(crate::wal::map_error)?;
            if inspected.head() != inspected_head {
                return Err(Error::Conflict(
                    "encrypted WAL changed during legacy capability inspection".into(),
                ));
            }
            let history = EncryptedReadOnlyHistorySource {
                wal: &inspected,
                read: EncryptedHistoryReadContext {
                    database_dir,
                    pack_config: &config.recovery.pack,
                    governor: &resources.governor,
                    page_codecs: &replay.page_codecs,
                    provider: resources.provider.as_ref(),
                    root: &resources.root,
                    memory: replay.catalog_memory,
                },
            };
            history.visit_decoded(|_| Ok(()))?;
        }
        #[cfg(unix)]
        {
            if upgrade_repair
                .as_ref()
                .is_some_and(|receipt| receipt.head != inspected_head)
            {
                return Err(Error::IncompatibleFormat(
                    "root upgrade recovery head differs".into(),
                ));
            }
        }
        if matches!(stage, encrypted_root::BootstrapState::OpenExisting) {
            let read_only = LocalStorage::open_existing_encrypted_read_only_with_resources(
                database_dir,
                resources.storage_config.clone(),
                resources.storage_resources.clone(),
                resources.provider.as_ref(),
                storage_root,
            )
            .map_err(storage_error)?;
            if read_only.head().map_err(storage_error)?.0 > inspected_head {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "encrypted Storage head exceeds authenticated WAL head".into(),
                });
            }
        }
        let (wal, _) =
            EncryptedWalRuntime::open_existing_with_resources(database_dir, wal_resources, |_| {
                Ok(())
            })
            .map_err(crate::wal::map_error)?;
        if wal.head() != inspected_head {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted WAL changed between inspection and writable restart".into(),
            });
        }
        let history_provider = resources.provider.clone();
        let backup_wal_memory = resources.wal_memory.clone();
        let backup_storage_config = resources.storage_config.clone();
        let backup_storage_resources = resources.storage_resources.clone();
        let backup_governor = resources.governor.clone();
        let backup_provider = resources.provider.clone();
        let backup_artifact_load_memory = resources.artifact_load_memory.clone();
        let backup_artifact_encryption_memory = resources.artifact_encryption_memory.clone();
        let encrypted_replication_control_memory =
            resources.encrypted_replication_control_memory.clone();
        let encrypted_replication_export_memory =
            resources.encrypted_replication_export_memory.clone();
        let encrypted_replication_backup_memory =
            resources.encrypted_replication_backup_memory.clone();
        let backup_root = resources.root.clone();
        let pack_owners = PackOwners::new(
            replay.catalog_memory,
            resources.root.database_id,
            resources.root.security_domain,
            &resources.root.active_key_id,
        )?;
        let history = EncryptedHistorySource {
            wal: &wal,
            database_dir,
            pack_config: &config.recovery.pack,
            governor: &resources.governor,
            page_codecs: &replay.page_codecs,
            provider: history_provider.as_ref(),
            root: &resources.root,
            memory: replay.catalog_memory,
            root_lock: &lock,
            pack_owners: Some(PackHistory::Startup(&pack_owners)),
        };
        // A retained pack must be authenticated before an absent Storage owner
        // can be initialized or an existing one can reconcile orphan files.
        let verified_history = history.authenticate_for_reclaim()?;
        let wal_reclaim = wal
            .reconcile_unreferenced_segments()
            .map_err(crate::wal::map_error)?;
        let pack_reclaim = verified_history.reconcile_unreferenced_packs()?;
        let storage = match stage {
            encrypted_root::BootstrapState::InitializeStorage => {
                LocalStorage::initialize_empty_encrypted_writable_with_resources(
                    database_dir,
                    resources.storage_config.clone(),
                    resources.storage_resources.clone(),
                    resources.provider.clone(),
                    storage_root,
                )
            }
            encrypted_root::BootstrapState::OpenExisting => {
                LocalStorage::open_existing_encrypted_writable_with_resources(
                    database_dir,
                    resources.storage_config.clone(),
                    resources.storage_resources.clone(),
                    resources.provider.clone(),
                    storage_root,
                )
            }
            encrypted_root::BootstrapState::InitializeWal => unreachable!(),
        }
        .map_err(storage_error)?;
        let super::encrypted_replay::ReplayedStorageSuffix {
            storage,
            state,
            unresolved,
            directory,
        } = super::encrypted_replay::replay_storage_suffix(
            &history,
            storage,
            config,
            replay.page_codecs.clone(),
            replay.proof_memory.clone(),
            replay.catalog_memory,
            replay.replay_memory,
        )?;
        if let Some(checkpoint) = wal.settlement_checkpoint().map_err(crate::wal::map_error)? {
            let verified = super::encrypted_unresolved::verify_prefix(
                &history,
                &storage,
                &state,
                checkpoint.covered_head,
                checkpoint.covered_range_count,
            )?;
            if verified.record_count != checkpoint.record_count
                || verified.digest != checkpoint.replay_digest
            {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "encrypted WAL settlement replay proof differs".into(),
                });
            }
        }
        review_directory::finish_startup(
            config, &resources, &replay, &history, &storage, directory,
        )?;
        require_encrypted_index_artifact_bindings(&state)?;
        let artifact_store = resources.open_artifact_store(database_dir)?;
        let reclaimed_artifacts =
            reconcile_reclaimed_encrypted_index_artifacts(&state, &artifact_store)?;
        tracing::debug!(
            examined = reclaimed_artifacts.examined,
            quarantined = reclaimed_artifacts.quarantined,
            quarantined_bytes = reclaimed_artifacts.quarantined_bytes,
            "encrypted index artifact reclaimed generation reconciliation"
        );
        let artifact_reconcile =
            reconcile_unbound_encrypted_index_artifacts(&state, &artifact_store)?;
        tracing::debug!(
            examined = artifact_reconcile.examined,
            quarantined = artifact_reconcile.quarantined,
            quarantined_bytes = artifact_reconcile.quarantined_bytes,
            "encrypted index artifact startup reconciliation"
        );
        authenticate_encrypted_index_artifacts(&state, &artifact_store)?;
        #[cfg(feature = "fault-injection")]
        let artifact_store = attach_index_reencryption_faults(config, artifact_store);
        EncryptedReplayedBootstrap {
            config: config.clone(),
            pack_owners,
            wal: wal_owner::WalOwnerSlot::new(wal, replay.catalog_memory, &mut lock)?,
            storage: Arc::new(storage),
            state,
            artifact_store: Arc::new(artifact_store),
            unresolved,
            pack_reclaim,
            wal_reclaim,
            database_dir: database_dir.to_path_buf(),
            backup_wal_memory,
            backup_storage_config,
            backup_storage_resources,
            backup_governor,
            backup_provider,
            backup_artifact_load_memory,
            backup_artifact_encryption_memory,
            backup_catalog_memory: replay.catalog_memory.clone(),
            encrypted_replication_control_memory,
            encrypted_replication_export_memory,
            encrypted_replication_backup_memory,
            backup_root,
            storage_replay_ready: false,
            _lock: lock,
        }
        .publish_unresolved_settlement()
    }

    /// Only an empty, fully authenticated WAL/Storage pair can pass this
    /// initial handoff. Nonempty replay remains closed until Engine can apply
    /// semantic records and settle unresolved commits.
    pub(super) fn open_empty(
        database_dir: &Path,
        resources: EncryptedBootstrapResources,
    ) -> Result<Self> {
        resources.require_shared_io_domain()?;
        let context = IoContext::commit_recovery();
        let lock = DatabaseLock::acquire_with_mode(
            database_dir,
            &resources.governor,
            context,
            DatabaseLockMode::WritableOwner,
        )?;
        if !root_file_present(database_dir, "FORMAT", &resources.governor, context)?
            || !root_file_present(database_dir, "DATABASE_ID", &resources.governor, context)?
        {
            encrypted_root::provision_before_wal(
                database_dir,
                resources.root.database_id,
                &resources.governor,
                context,
            )?;
        }
        #[cfg(unix)]
        let pending_upgrade = upgrade_debt::inspect(&lock, database_dir, &resources)?;
        let stage = encrypted_root::classify_after_markers(
            database_dir,
            resources.root.database_id,
            &resources.governor,
            context,
        )?;
        #[cfg(unix)]
        if pending_upgrade.is_some()
            && !matches!(stage, encrypted_root::BootstrapState::OpenExisting)
        {
            return Err(Error::IncompatibleFormat(
                "root upgrade debt requires an installed WAL and Storage".into(),
            ));
        }
        let allowed_root_entries = match stage {
            encrypted_root::BootstrapState::OpenExisting => &[
                "LOCK",
                "FORMAT",
                "DATABASE_ID",
                "wal",
                "base",
                "recovery-encrypted",
                "index-artifacts",
                "replication-encrypted",
                "projection-scratch",
                #[cfg(unix)]
                ".FORMAT.retention-v3.upgrade",
            ][..],
            encrypted_root::BootstrapState::InitializeWal
            | encrypted_root::BootstrapState::InitializeStorage => &[
                "LOCK",
                "FORMAT",
                "DATABASE_ID",
                "wal",
                "base",
                "index-artifacts",
            ][..],
        };
        encrypted_root::require_only_root_entries(
            database_dir,
            allowed_root_entries,
            &resources.governor,
            context,
        )?;
        #[cfg(unix)]
        if let Some(pending) = pending_upgrade {
            let receipt = pending.repair_zero(&resources)?;
            if receipt.head != 0 {
                return Err(Error::IncompatibleFormat(
                    "root upgrade zero recovery head differs".into(),
                ));
            }
        }
        let historical_keys: Vec<&str> = resources
            .root
            .historical_key_ids
            .iter()
            .map(String::as_str)
            .collect();
        let storage_root =
            EncryptedBootstrapResources::storage_root(&resources.root, &historical_keys);
        let wal_resources = resources.wal_resources();
        let wal = match stage {
            encrypted_root::BootstrapState::InitializeWal => {
                EncryptedWalRuntime::initialize_empty_with_resources(database_dir, wal_resources)
            }
            encrypted_root::BootstrapState::InitializeStorage
            | encrypted_root::BootstrapState::OpenExisting => {
                let inspected_head = EncryptedWalRuntime::inspect_existing_with_resources(
                    database_dir,
                    &wal_resources,
                )
                .map_err(crate::wal::map_error)?;
                if inspected_head != 0 {
                    return Err(replay_required());
                }
                EncryptedWalRuntime::open_existing_with_resources(
                    database_dir,
                    wal_resources,
                    |_| Err(replay_pending()),
                )
                .map(|(wal, _coverage)| wal)
            }
        }
        .map_err(|error| {
            if error.code == "ENCRYPTED_REPLAY_REQUIRED" {
                replay_required()
            } else {
                crate::wal::map_error(error)
            }
        })?;
        if wal.head() != 0 {
            return Err(replay_required());
        }
        let storage = match stage {
            encrypted_root::BootstrapState::InitializeWal
            | encrypted_root::BootstrapState::InitializeStorage => {
                LocalStorage::initialize_empty_encrypted_writable_with_resources(
                    database_dir,
                    resources.storage_config.clone(),
                    resources.storage_resources.clone(),
                    resources.provider.clone(),
                    storage_root,
                )
            }
            encrypted_root::BootstrapState::OpenExisting => {
                let read_only = LocalStorage::open_existing_encrypted_read_only_with_resources(
                    database_dir,
                    resources.storage_config.clone(),
                    resources.storage_resources.clone(),
                    resources.provider.as_ref(),
                    storage_root,
                )
                .map_err(storage_error)?;
                if read_only.head().map_err(storage_error)? != CommitSeq(0) {
                    return Err(replay_required());
                }
                drop(read_only);
                LocalStorage::open_existing_encrypted_writable_with_resources(
                    database_dir,
                    resources.storage_config.clone(),
                    resources.storage_resources.clone(),
                    resources.provider.clone(),
                    storage_root,
                )
            }
        }
        .map_err(storage_error)?;
        if storage.head().map_err(storage_error)? != CommitSeq(0) {
            return Err(replay_required());
        }
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(0))
            .map_err(storage_error)?;
        let artifact_store = resources.open_artifact_store(database_dir)?;
        let artifact_reconcile = artifact_store
            .prepare_catalog_snapshot(0)
            .map_err(encrypted_index_artifact_error)?
            .reconcile()
            .map_err(encrypted_index_artifact_error)?;
        tracing::debug!(
            examined = artifact_reconcile.examined,
            quarantined = artifact_reconcile.quarantined,
            quarantined_bytes = artifact_reconcile.quarantined_bytes,
            "empty encrypted index artifact startup reconciliation"
        );
        Ok(Self {
            wal,
            storage,
            artifact_store,
            _lock: lock,
        })
    }
}

fn root_file_present(
    database_dir: &Path,
    name: &str,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<bool> {
    super::io::metadata(governor, context, || {
        match fs::symlink_metadata(database_dir.join(name)) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    })
}

fn replay_pending() -> StableError {
    StableError::new(
        "ENCRYPTED_REPLAY_REQUIRED",
        "encrypted WAL contains commits that require Engine replay",
    )
}

fn replay_required() -> Error {
    Error::RecoveryRequired {
        code: "ENCRYPTED_REPLAY_REQUIRED".into(),
        message: "encrypted database requires semantic WAL replay".into(),
    }
}

#[cfg(test)]
#[path = "encrypted_bootstrap/tests.rs"]
mod tests;
#[cfg(test)]
pub(in crate::engine) use tests::resources as test_bootstrap_resources;

#[cfg(test)]
pub(in crate::engine) use index_runtime::test_retention_registration_durable;

#[cfg(test)]
pub(in crate::engine) fn test_retention_read_only(
    config: &DatabaseConfig,
    resources: EncryptedBootstrapResources,
    head: u64,
) -> Result<cognivium_retention_catalog::RetentionGenerationRecord> {
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let replay = crate::engine::memory_consolidation_memory::MemoryConsolidationMemory::new_replay(
        memory.clone(),
    );
    let read = EncryptedBootstrap::open_installed_read_only(
        config,
        &resources,
        &tests::replay_resources(config, &memory, &replay),
        head,
    )?;
    let generation = read
        .state
        .catalog
        .retention_catalog
        .get(cognivium_types::Generation(1))
        .map_err(|e| Error::InvalidInput(e.to_string()))?
        .ok_or(Error::NotFound)?
        .clone();
    drop((read, replay));
    assert_eq!(memory.usage().used, 0);
    Ok(generation)
}

#[cfg(test)]
pub(in crate::engine) fn test_open_empty_bootstrap(
    path: &Path,
    resources: EncryptedBootstrapResources,
) -> Result<EncryptedBootstrap> {
    EncryptedBootstrap::open_empty(path, resources)
}
