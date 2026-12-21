//! Public owner for the first operational encrypted database surface.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, atomic::AtomicBool};

use bytes::Bytes;
use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_index_artifact_local::ArtifactLoadMemory;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_replication_local::LocalGenerationReader;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, ResourceGovernor};
use cognivium_storage_columnar::ColumnCodecRegistry;
use cognivium_storage_local::StorageResources;

use super::*;
mod retention;
pub use retention::EncryptedRetentionCaughtUpGeneration;
#[cfg(test)]
pub(in crate::engine) use retention::retention_visibility_public_probe_for_test;
mod security_anchor;
#[cfg(test)]
#[path = "encrypted_database/tests/security_anchor.rs"]
mod security_anchor_tests;
mod security_history;
mod semantic;
mod semantic_results;
pub(crate) use semantic::EncryptedSemanticWrite;

/// Minimal current Claim view for compare-and-set governance operations.
/// Business payload, text, vectors and attributes are intentionally omitted.
#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
pub struct EncryptedClaimGovernanceSnapshot {
    pub claim_id: String,
    pub status: ClaimStatus,
    pub system_from: u64,
    pub evidence_ids: Vec<String>,
}

/// Bounded public metadata for one authenticated encrypted index generation.
/// Provider configuration and artifact digests remain private.
#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
pub struct EncryptedIndexGenerationSnapshot {
    pub index_id: String,
    pub provider: String,
    pub generation: u64,
    pub state: LifecycleState,
    pub target_seq: u64,
    pub base_seq: u64,
    pub delta_seq: u64,
    pub artifact_bytes: Option<u64>,
    pub activated_at: Option<u64>,
    pub retired_at: Option<u64>,
    pub reclaimed_at: Option<u64>,
}

/// Bounded low-cardinality progress for one encrypted physical-maintenance
/// window. Counts are cumulative only within the current retained cycle.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
pub struct EncryptedMaintenanceProgress {
    /// Storage Control generation observed after this tick, when enabled.
    pub storage_generation: Option<u64>,
    /// Whether this tick durably published a successor Storage Control.
    pub storage_manifest_advanced: Option<bool>,
    /// Whether this tick replaced one active historical-key Base or Run.
    pub storage_file_reencrypted: Option<bool>,
    /// Active historical-key Storage files remaining after this tick.
    pub storage_remaining_historical_files: Option<usize>,
    /// Whether active Storage files and selected Control use the active key.
    ///
    /// This is not a whole-database key-retirement decision: WAL, index
    /// artifacts, recovery packs and external backups remain separate owners.
    pub storage_retirement_ready: Option<bool>,
    pub index_phase: Option<IndexReencryptionPhase>,
    pub index_scanned: bool,
    pub index_migrated: bool,
    pub index_source_historical_files: usize,
    pub index_replacement_files: usize,
    pub index_replacement_physical_bytes: u64,
    pub index_active_handle_replaced: bool,
    pub index_remaining_historical_generations: Option<u64>,
    pub index_remaining_historical_files: Option<u64>,
    pub index_retirement_ready: Option<bool>,
    pub index_cleanup_pending: bool,
    pub index_cleanup_quarantined: bool,
    pub index_deferred_busy: u32,
    pub index_deferred_stale: u32,
    pub index_deferred_resource: u32,
    pub scan_complete: bool,
    pub complete: bool,
    pub deferred_busy: u32,
    pub scanned: u32,
    pub purged: u32,
    pub purged_bytes: u64,
}

/// Authenticated, low-cardinality local dependencies on historical encryption
/// keys. This never authorizes KMS key disablement or deletion.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
pub struct EncryptedKeyDependencySnapshot {
    pub snapshot_seq: u64,
    pub storage_generation: u64,
    pub storage_historical_files: u64,
    pub storage_control_uses_historical_key: bool,
    pub storage_historical_version_owners: u64,
    pub wal_historical_objects: u64,
    pub recovery_pack_uses_historical_key: bool,
    pub recovery_pack_historical_version_owners: u64,
    pub index_historical_generations: u64,
    pub index_historical_files: u64,
    pub retention_historical_generations: u64,
    pub retention_historical_files: u64,
    pub replication_source_head_historical_objects: u64,
    pub replication_retention_head_historical_objects: u64,
    pub replication_catalog_historical_objects: u64,
    pub replication_package_manifest_historical_objects: u64,
    pub replication_package_payload_historical_objects: u64,
    pub replication_historical_control_snapshot_owners: u64,
    pub replication_historical_catalog_snapshot_owners: u64,
    pub replication_retirement_ready: bool,
    pub local_retirement_ready: bool,
    pub external_backup_attestation_required: bool,
}

/// Sanitized per-database device telemetry. The configurable device label is
/// intentionally omitted because it may contain deployment-local identity.
#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
pub struct EncryptedDeviceIoMetricsSnapshot {
    pub fenced: bool,
    pub inflight_operations: usize,
    pub inflight_bytes: u64,
    pub peak_inflight_operations: usize,
    pub peak_inflight_bytes: u64,
    pub max_inflight_operations: usize,
    pub max_inflight_bytes: u64,
    pub max_request_bytes: u64,
    pub max_queued_operations: usize,
    pub deadline_slack_millis: u64,
    pub capacity: cognivium_resource_governor::DeviceCapacitySnapshot,
    pub classes: BTreeMap<
        cognivium_resource_governor::IoClass,
        cognivium_resource_governor::IoClassSnapshot,
    >,
}

/// Fixed-shape encrypted Storage telemetry without paths or record identity.
#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
pub struct EncryptedStorageMetricsSnapshot {
    pub base_watermark: u64,
    pub durable_delta_watermark: u64,
    pub range_watermark_bands: usize,
    pub maximum_range_watermark: u64,
    pub memtable_rows: usize,
    pub memtable_bytes: usize,
    pub memtable_retained_bytes: usize,
    pub memtable_retained_peak_bytes: usize,
    pub memtable_retained_limit_bytes: usize,
    pub metadata_scan_memory: cognivium_common::MemoryUsage,
    pub metadata_scan_memory_rejections: u64,
    pub prepared_write_pending: bool,
    pub base_segments: usize,
    pub base_rows: u64,
    pub base_bytes: u64,
    pub point_gets_total: u64,
    pub point_batch_requests_total: u64,
    pub source_read_calls: u64,
    pub source_read_bytes: u64,
    pub source_read_errors: u64,
    pub freezes_total: u64,
    pub compactions_total: u64,
    pub retired_pending: usize,
    pub lease_skips_total: u64,
    pub quarantined_files_total: u64,
    pub quarantined_bytes_total: u64,
    pub purged_files_total: u64,
    pub purged_bytes_total: u64,
    pub active_bytes: u64,
    pub managed_bytes: u64,
    pub physical_amplification_millis: u64,
}

/// Logical history transition requested by an encrypted checkpoint.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EncryptedCheckpointMode {
    Advance,
    Refresh,
}

/// Bounded control inputs for one encrypted checkpoint execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedCheckpointOptions {
    pub mode: EncryptedCheckpointMode,
    pub deadline: Deadline,
}

/// Durable outcome of the public checkpoint operation.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EncryptedCheckpointDisposition {
    NoOp,
    Advanced,
    Refreshed,
}

/// Caller interruption observed only after a checkpoint anchor committed.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EncryptedCheckpointInterruption {
    None,
    Cancelled,
    DeadlineExceeded,
}

/// Bounded physical-retirement state for one encrypted format owner.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EncryptedCheckpointRetirementState {
    Complete,
    RetryablePending,
    OperatorRequired,
    SkippedPending,
}

/// Sanitized retirement result without paths, keys or physical identities.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
pub struct EncryptedCheckpointRetirementReport {
    pub state: EncryptedCheckpointRetirementState,
    pub deleted_objects: u64,
    pub deleted_bytes: u64,
    pub pending_objects: u64,
    pub directory_sync_pending: bool,
    pub verified_active_key_only: bool,
}

/// Fixed-shape public result for one online encrypted history checkpoint.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
pub struct EncryptedHistoryCheckpointReport {
    pub disposition: EncryptedCheckpointDisposition,
    pub checkpoint_seq: Option<u64>,
    pub candidate_physical_bytes: Option<u64>,
    pub interruption: EncryptedCheckpointInterruption,
    pub wal: EncryptedCheckpointRetirementReport,
    pub recovery_pack: EncryptedCheckpointRetirementReport,
}

/// Low-cardinality process-lifetime telemetry for one live encrypted database.
/// Independent counter groups are eventually consistent; the ready/head tuple
/// is captured under the transaction mutex.
#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
pub struct EncryptedDatabaseMetricsSnapshot {
    pub ready: bool,
    pub wal_head: u64,
    pub storage_head: u64,
    pub state_head: u64,
    pub active_index_generations: usize,
    pub retained_memory: cognivium_common::MemoryUsage,
    pub transaction_memory: cognivium_common::MemoryUsage,
    pub query_result_memory: cognivium_common::MemoryUsage,
    pub query_wire_memory: cognivium_common::MemoryUsage,
    pub query_wire_memory_admissions_total: u64,
    pub query_wire_memory_rejections: u64,
    pub query_wire_encoded_responses_total: u64,
    pub query_wire_encoded_bytes_total: u64,
    pub query_wire_allocation_failures_total: u64,
    pub query_wire_serialization_failures_total: u64,
    pub query_wire_contract_failures_total: u64,
    pub index_source_memory: cognivium_common::MemoryUsage,
    pub artifact_encryption_memory: cognivium_common::MemoryUsage,
    pub wal_recovery_memory: cognivium_wal::WalRecoveryMemorySnapshot,
    pub recovery_proof_memory: recovery::RecoveryProofMemorySnapshot,
    pub recovery_pack_envelope_memory: cognivium_common::MemoryUsage,
    pub recovery_pack_capacity: cognivium_recovery_pack_local::RecoveryPackCapacitySnapshot,
    pub recovery_pack_namespace: cognivium_recovery_pack_local::RecoveryPackNamespaceSnapshot,
    pub consolidation_memory: memory_consolidation_memory::MemoryConsolidationMemorySnapshot,
    pub replay_memory: memory_consolidation_memory::MemoryConsolidationMemorySnapshot,
    pub page_codec_memory: cognivium_page_codec::PageCodecMemorySnapshot,
    pub device_io: EncryptedDeviceIoMetricsSnapshot,
    pub storage: EncryptedStorageMetricsSnapshot,
    pub artifact_load: cognivium_index_artifact_local::ArtifactLoadMemorySnapshot,
    pub artifact_capacity: cognivium_index_artifact_local::ArtifactCapacitySnapshot,
    pub artifact_range_read: cognivium_index_artifact_local::ArtifactRangeReadSnapshot,
    pub index_provider: cognivium_index_runtime::IndexMemoryRuntimeSnapshot,
    pub index_generations_reclaimed_total: u64,
    pub index_reclaim_lease_skips_total: u64,
    pub index_artifact_quarantines_total: u64,
    pub index_artifact_quarantined_bytes_total: u64,
    pub index_artifact_physical_pending_total: u64,
    pub index_quarantine_purged_total: u64,
    pub index_quarantine_purged_bytes_total: u64,
    pub memory_ttl_reaper_runs_total: u64,
    pub memory_ttl_reaper_candidates_total: u64,
    pub memory_ttl_reaper_reaped_total: u64,
    pub memory_ttl_reaper_failures_total: u64,
    pub memory_ttl_reaper_last_cutoff: i64,
    pub memory_ttl_reaper_last_commit_seq: u64,
}

/// A live envelope-encrypted database with an intentionally narrow public API.
///
/// The general `Database` type remains plaintext-only until all of its public
/// operations have an encrypted implementation. This owner never falls back
/// to plaintext persistence.
pub struct EncryptedDatabase {
    schema_page_signer: super::schema_page::token::SchemaPageSigner,
    semantic_page_signer: super::semantic_page::token::SemanticPageSigner,
    history_scratch: Mutex<Option<Arc<projection_migration::ProjectionMigrationRuntime>>>,
    // Drop the runtime and its physical owners before their process parents.
    runtime: EncryptedDatabaseRuntime,
    config: DatabaseConfig,
    instance: Arc<instance::DatabaseInstance>,
    resources: EncryptedOperationResources,
    device_runtime: DatabaseRuntime,
}

/// Private query-only owner for one immutable encrypted managed generation.
/// Public callers can reach it only through `EncryptedManagedReplicaQueryLease`.
pub(in crate::engine) struct EncryptedManagedReplicaQueryOwner {
    runtime: EncryptedReadOnlyRuntime,
    _instance: Arc<instance::DatabaseInstance>,
    _resources: EncryptedOperationResources,
    _generation_lease: Arc<LocalGenerationReader>,
}

struct EncryptedAdmission {
    provider: Arc<dyn KeyProvider>,
    root: EncryptedBootstrapRoot,
    recovery_proof_memory_limit: usize,
}

#[derive(Clone, Copy)]
enum RestoreOperation {
    Install,
    Finalize,
}

struct EncryptedOperationResources {
    wal_memory: cognivium_wal::WalRecoveryMemory,
    proof_memory: recovery::RecoveryProofMemory,
    projection_memory: SharedMemoryBudget,
    recovery_pack_envelope_memory: SharedMemoryBudget,
    recovery_pack_capacity: RecoveryPackCapacityCounters,
    recovery_pack_namespace: Arc<RecoveryPackNamespaceCounters>,
    #[cfg(feature = "fault-injection")]
    recovery_pack_reclaim_faults: cognivium_recovery_pack_local::ReclaimFaultController,
    page_codecs: PageCodecRuntime,
    storage_retained_memory: SharedMemoryBudget,
    storage_metadata_memory: SharedMemoryBudget,
    column_codecs: Arc<ColumnCodecRegistry>,
    artifact_load_memory: ArtifactLoadMemory,
    artifact_encryption_memory: SharedMemoryBudget,
    encrypted_replication_control_memory: SharedMemoryBudget,
    encrypted_replication_export_memory: SharedMemoryBudget,
    encrypted_replication_backup_memory: SharedMemoryBudget,
    query_memory: SharedMemoryBudget,
    retention_control_memory: SharedMemoryBudget,
    query_wire_memory: query_wire::QueryWireMemory,
    index_source_memory: SharedMemoryBudget,
    replay_memory: memory_consolidation_memory::MemoryConsolidationMemory,
    provider: Arc<dyn KeyProvider>,
    root: EncryptedBootstrapRoot,
    // Drop the parent after every child memory and device capability.
    resource_governor: ResourceGovernor,
}

pub(in crate::engine) struct EncryptedPhysicalBackupPlan {
    pub(in crate::engine) plan: cognivium_backup_local::BackupPlan,
    pub(in crate::engine) private_files: Vec<PathBuf>,
    pub(in crate::engine) commit_seq: u64,
}

/// Exclusive WAL-only owner for one unpublished encrypted generation clone.
/// Storage and the transaction coordinator are deliberately absent; a full
/// `EncryptedDatabase` recovery must follow before generation publication.
pub(in crate::engine) struct EncryptedOfflineWalAppendOwner {
    wal: cognivium_wal::EncryptedWalRuntime,
    recovery_memory: cognivium_wal::WalRecoveryMemory,
    _instance: Arc<instance::DatabaseInstance>,
    _resources: EncryptedOperationResources,
    _lock: DatabaseLock,
}

impl EncryptedOfflineWalAppendOwner {
    pub(in crate::engine) fn head(&self) -> u64 {
        self.wal.head()
    }

    pub(in crate::engine) fn append_canonical_payload(
        &mut self,
        commit_seq: u64,
        payload: &[u8],
        canonical_buffer: &mut [u8],
    ) -> Result<()> {
        crate::wal::validate_canonical_payload(
            commit_seq,
            payload,
            canonical_buffer,
            &self.recovery_memory,
        )?;
        let observed = self.wal.append(payload).map_err(crate::wal::map_error)?;
        if observed != commit_seq {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted offline WAL append sequence differs from package".into(),
            });
        }
        Ok(())
    }
}

impl fmt::Debug for EncryptedDatabase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedDatabase")
            .field("profile", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for EncryptedManagedReplicaQueryOwner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedManagedReplicaQueryOwner")
            .field("profile", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl EncryptedManagedReplicaQueryOwner {
    pub(in crate::engine) fn open(
        mut config: DatabaseConfig,
        runtime: DatabaseRuntime,
        expected_head: u64,
        generation_lease: Arc<LocalGenerationReader>,
        resources: ResourceGovernor,
    ) -> Result<Self> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "encrypted managed query owner requires ReadOnlyReplica access mode".into(),
            ));
        }
        config.access_mode = DatabaseAccessMode::ReadWrite;
        let admission = validate_encrypted_admission(&config, &runtime)?;
        let device_io =
            runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?;
        let resources =
            EncryptedOperationResources::new_with_governor(&config, admission, resources)?;
        let instance =
            instance::DatabaseInstance::new(resources.resource_governor.retained_memory())?;
        let index_memory = index_resources::provider_memory(&resources.resource_governor, &config)?;
        let paged_resources = index_resources::paged_index_resources(
            &resources.resource_governor,
            &config,
            &resources.page_codecs,
        )?;
        let bootstrap = EncryptedBootstrap::open_installed_read_only(
            &config,
            &resources.bootstrap_resources(&config, device_io),
            &resources.replay_resources(),
            expected_head,
        )?;
        let query_runtime = bootstrap.into_read_only_runtime(EncryptedIndexRuntimeResources {
            index_memory: &index_memory,
            metadata_memory: resources.resource_governor.retained_memory(),
            paged_vector: &paged_resources.vector,
            paged_fulltext: &paged_resources.fulltext,
            learned_sparse: None,
        })?;
        Ok(Self {
            runtime: query_runtime,
            _instance: instance,
            _resources: resources,
            _generation_lease: generation_lease,
        })
    }

    pub(in crate::engine) fn commit_seq(&self) -> Result<u64> {
        self.runtime.common_ready_head()
    }

    pub(in crate::engine) fn active_index_count(&self) -> Result<usize> {
        self.runtime.active_index_count()
    }

    pub(in crate::engine) fn memories(
        &self,
        tenant: &str,
        agent_id: Option<&str>,
    ) -> Result<EncryptedMemoryList> {
        self.runtime
            .memories(tenant, agent_id, &self._resources.query_memory)
    }

    pub(in crate::engine) fn hook_rule_observation(
        &self,
        sequence: u64,
        deadline_ms: u64,
    ) -> Result<EncryptedHookRuleCommitReceipt> {
        self.runtime
            .hook_rule_observation(sequence, deadline_ms, &self._resources.query_memory)
    }

    pub(in crate::engine) fn resource_observation(
        &self,
        sequence: u64,
        deadline_ms: u64,
    ) -> Result<EncryptedResourceCommitReceipt> {
        self.runtime
            .resource_observation(sequence, deadline_ms, &self._resources.query_memory)
    }
}

impl EncryptedDatabase {
    pub fn open(config: DatabaseConfig, runtime: DatabaseRuntime) -> Result<Self> {
        let admission = validate_encrypted_admission(&config, &runtime)?;

        let bootstrap_io =
            runtime.acquire_target_directory(&config.data_dir, &config.resources.io)?;
        let root_context = IoContext::commit_recovery();
        create_data_directory(&config.data_dir, &bootstrap_io, root_context)?;
        let device_io =
            runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?;
        let resources = EncryptedOperationResources::new(&config, admission, device_io.clone())?;
        let instance =
            instance::DatabaseInstance::new(resources.resource_governor.retained_memory())?;
        let index_memory = index_resources::provider_memory(&resources.resource_governor, &config)?;
        let paged_resources = index_resources::paged_index_resources(
            &resources.resource_governor,
            &config,
            &resources.page_codecs,
        )?;
        let transaction_memory = resources
            .resource_governor
            .memory_pool(config.resources.retained_memory_hard_bytes)
            .map_err(resource_error)?;

        let bootstrap = EncryptedBootstrap::open_replayed_for_runtime(
            &config,
            resources.bootstrap_resources(&config, device_io),
            resources.replay_resources(),
        )?;
        let runtime_owner = bootstrap.into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: resources.resource_governor.retained_memory(),
                paged_vector: &paged_resources.vector,
                paged_fulltext: &paged_resources.fulltext,
                learned_sparse: None,
            },
            transaction_memory,
        )?;
        Ok(Self {
            runtime: runtime_owner,
            history_scratch: Mutex::new(None),
            schema_page_signer: Default::default(),
            semantic_page_signer: Default::default(),
            config,
            instance,
            resources,
            device_runtime: runtime,
        })
    }

    pub(in crate::engine) fn verify_managed_seed_backup(
        backup: &Path,
        config: &DatabaseConfig,
        runtime: &DatabaseRuntime,
    ) -> Result<(BackupManifest, cognivium_backup_local::BackupVerification)> {
        let mut private_config = config.clone();
        private_config.data_dir = backup.to_path_buf();
        private_config.access_mode = DatabaseAccessMode::ReadWrite;
        let admission = validate_encrypted_admission(&private_config, runtime)?;
        let device_io = runtime.acquire_existing_directory(backup, &private_config.resources.io)?;
        let resources =
            EncryptedOperationResources::new(&private_config, admission, device_io.clone())?;
        let _instance =
            instance::DatabaseInstance::new(resources.resource_governor.retained_memory())?;
        EncryptedBootstrap::verify_published_backup_seed(
            &private_config,
            &resources.bootstrap_resources(&private_config, device_io),
            &resources.replay_resources(),
        )
    }

    pub(in crate::engine) fn verify_managed_generation_read_only(
        config: &DatabaseConfig,
        runtime: &DatabaseRuntime,
        expected_head: u64,
    ) -> Result<()> {
        let mut private_config = config.clone();
        private_config.access_mode = DatabaseAccessMode::ReadWrite;
        let admission = validate_encrypted_admission(&private_config, runtime)?;
        let device_io = runtime
            .acquire_existing_directory(&private_config.data_dir, &private_config.resources.io)?;
        let resources =
            EncryptedOperationResources::new(&private_config, admission, device_io.clone())?;
        let _instance =
            instance::DatabaseInstance::new(resources.resource_governor.retained_memory())?;
        let _lock = DatabaseLock::acquire_with_mode(
            &private_config.data_dir,
            &device_io,
            IoContext::commit_recovery(),
            DatabaseLockMode::ExistingReadOnly,
        )?;
        EncryptedBootstrap::validate_installed_restore_target_locked(
            &private_config,
            &resources.bootstrap_resources(&private_config, device_io),
            &resources.replay_resources(),
            expected_head,
        )
    }

    pub(in crate::engine) fn open_offline_wal_append_owner(
        mut config: DatabaseConfig,
        runtime: DatabaseRuntime,
        expected_head: u64,
    ) -> Result<EncryptedOfflineWalAppendOwner> {
        config.access_mode = DatabaseAccessMode::ReadWrite;
        let admission = validate_encrypted_admission(&config, &runtime)?;
        let device_io =
            runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?;
        let resources = EncryptedOperationResources::new(&config, admission, device_io.clone())?;
        let instance =
            instance::DatabaseInstance::new(resources.resource_governor.retained_memory())?;
        let wal_resources = resources
            .bootstrap_resources(&config, device_io.clone())
            .wal_resources();
        let lock = DatabaseLock::acquire_with_mode(
            &config.data_dir,
            &device_io,
            IoContext::commit_recovery(),
            DatabaseLockMode::WritableOwner,
        )?;
        let (wal, _) = cognivium_wal::EncryptedWalRuntime::open_existing_with_resources(
            &config.data_dir,
            wal_resources,
            |_| Ok(()),
        )
        .map_err(crate::wal::map_error)?;
        if wal.head() != expected_head {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted offline WAL head differs from receiver".into(),
            });
        }
        Ok(EncryptedOfflineWalAppendOwner {
            recovery_memory: resources.wal_memory.clone(),
            wal,
            _instance: instance,
            _resources: resources,
            _lock: lock,
        })
    }

    pub(in crate::engine) fn with_replica_physical_backup_plan<T>(
        &self,
        run: impl FnOnce(EncryptedPhysicalBackupPlan) -> Result<T>,
    ) -> Result<T> {
        self.runtime.with_replica_physical_backup_plan(
            &self.config,
            &self.resources.replay_resources(),
            |plan, private_files, commit_seq| {
                run(EncryptedPhysicalBackupPlan {
                    plan,
                    private_files,
                    commit_seq,
                })
            },
        )
    }

    /// Authenticates and reports every local encrypted key dependency without
    /// constructing a writable database owner. The existing root is held by a
    /// shared lock for the complete inspection, so multiple inspectors may run
    /// concurrently while any writable owner is excluded.
    pub fn inspect_key_dependencies(
        config: DatabaseConfig,
        runtime: DatabaseRuntime,
    ) -> Result<EncryptedKeyDependencySnapshot> {
        let admission = validate_encrypted_admission(&config, &runtime)?;
        let device_io =
            runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?;
        let resources = EncryptedOperationResources::new(&config, admission, device_io.clone())?;
        let _instance =
            instance::DatabaseInstance::new(resources.resource_governor.retained_memory())?;
        EncryptedBootstrap::inspect_key_dependencies(
            &config,
            &resources.bootstrap_resources(&config, device_io),
            &resources.replay_resources(),
        )
    }

    /// Authenticates and installs one published encrypted backup into an
    /// absent target below an existing real parent directory. Source and
    /// target roots must be disjoint; an existing target is never replaced.
    pub fn restore(
        backup: &Path,
        target_config: DatabaseConfig,
        runtime: DatabaseRuntime,
    ) -> Result<BackupManifest> {
        Self::restore_operation(backup, target_config, runtime, RestoreOperation::Install)
    }

    /// Authenticates and durably finalizes an already installed restore after
    /// a rename-before-parent-sync uncertainty. It is safe after normal
    /// successful restore as well. The target must exist and the private
    /// restore staging name must be absent.
    pub fn finalize_restore(
        backup: &Path,
        target_config: DatabaseConfig,
        runtime: DatabaseRuntime,
    ) -> Result<BackupManifest> {
        Self::restore_operation(backup, target_config, runtime, RestoreOperation::Finalize)
    }

    fn restore_operation(
        backup: &Path,
        target_config: DatabaseConfig,
        runtime: DatabaseRuntime,
        operation: RestoreOperation,
    ) -> Result<BackupManifest> {
        let admission = validate_encrypted_admission(&target_config, &runtime)?;
        reject_overlapping_restore_paths(backup, &target_config.data_dir)?;
        let source_io = runtime.acquire_existing_directory(backup, &target_config.resources.io)?;
        let target_io = runtime
            .acquire_target_directory(&target_config.data_dir, &target_config.resources.io)?;
        let resources =
            EncryptedOperationResources::new(&target_config, admission, target_io.clone())?;
        let _instance =
            instance::DatabaseInstance::new(resources.resource_governor.retained_memory())?;
        let source_resources = resources.bootstrap_resources(&target_config, source_io);
        let target_resources = resources.bootstrap_resources(&target_config, target_io);
        let replay = resources.replay_resources();
        match operation {
            RestoreOperation::Finalize => EncryptedBootstrap::finalize_private_restore_install(
                backup,
                &target_config,
                &source_resources,
                &target_resources,
                &replay,
            ),
            RestoreOperation::Install => EncryptedBootstrap::restore_published_backup_privately(
                backup,
                &target_config,
                &source_resources,
                target_resources,
                replay,
            ),
        }
    }

    /// Verifies and returns the common authenticated WAL/Storage/State head.
    pub fn commit_seq(&self) -> Result<u64> {
        self.runtime.common_ready_head()
    }

    pub fn ready(&self) -> Result<()> {
        self.commit_seq().map(|_| ())
    }

    /// Initializes the unique encrypted source from a fully authenticated
    /// format-2 backup at the current durable head.
    pub fn enable_replication_source(
        &self,
        request: ReplicationSourceEnableRequest,
    ) -> Result<ReplicationSourceStatus> {
        reject_overlapping_replication_seed_paths(
            &self.config.data_dir,
            &request.backup_directory,
        )?;
        let backup_io = self
            .device_runtime
            .acquire_existing_directory(&request.backup_directory, &self.config.resources.io)?;
        let mut backup_config = self.config.clone();
        backup_config.data_dir = request.backup_directory;
        let (_manifest, verification) = EncryptedBootstrap::verify_published_backup_seed(
            &backup_config,
            &self
                .resources
                .bootstrap_resources(&backup_config, backup_io),
            &self.resources.replay_resources(),
        )?;
        let seed = cognivium_replication_api::ReplicationSeed {
            lineage_id: request.lineage_id,
            source_id: request.source_id,
            term: request.term,
            base_commit_seq: verification.commit_seq,
            backup_manifest_digest: verification.manifest_digest,
        };
        seed.validate().map_err(replication::replication_error)?;
        self.runtime.enable_encrypted_replication_source(seed)
    }

    /// Returns the authenticated resident encrypted-source state.
    pub fn replication_source_status(&self) -> Result<ReplicationSourceStatus> {
        self.runtime.encrypted_replication_source_status()
    }

    /// Captures a catalog-authorized encrypted package source through the
    /// current durable database head. The returned owner retains independent
    /// bounded memory, I/O and deadline capabilities.
    pub fn replication_package_source(
        &self,
        deadline: Deadline,
    ) -> Result<cognivium_replication_encrypted_local::EncryptedPackageSource> {
        self.runtime.encrypted_replication_package_source(deadline)
    }

    /// Publishes one encrypted package from the authenticated encrypted WAL.
    pub fn export_replication_package(
        &self,
        request: ReplicationExportRequest,
        deadline: Deadline,
    ) -> Result<Option<cognivium_replication_api::ReplicationBatch>> {
        self.runtime
            .export_owned_encrypted_replication_package(request, deadline)
    }

    /// Adds one required receiver to the encrypted source retention set.
    pub fn register_replication_replica(
        &self,
        replica_id: cognivium_replication_api::ReplicaId,
    ) -> Result<ReplicationRetentionStatus> {
        self.runtime
            .register_encrypted_replication_replica(replica_id)
    }

    /// Installs one receiver acknowledgement after resolving its digest from
    /// the authenticated encrypted source catalog.
    pub fn acknowledge_replication_replica(
        &self,
        acknowledgement: cognivium_replication_api::ReplicationAcknowledgement,
    ) -> Result<ReplicationRetentionStatus> {
        self.runtime
            .acknowledge_encrypted_replication_replica(acknowledgement)
    }

    /// Returns the authenticated encrypted-source retention state summary.
    pub fn replication_retention_status(&self) -> Result<ReplicationRetentionStatus> {
        self.runtime.encrypted_replication_retention_status()
    }

    /// Advances the encrypted source physical floor through the largest
    /// acknowledged non-anchor prefix and reclaims its ciphertext objects.
    pub fn reclaim_replication_packages(
        &self,
    ) -> Result<cognivium_replication_local::PackageReclamationReceipt> {
        self.runtime.reclaim_encrypted_replication_packages()
    }

    /// Builds and publishes one online encrypted history checkpoint. The
    /// caller owns the cancellation flag and one absolute deadline for the
    /// complete maintenance, publication, proof and retirement sequence.
    pub fn checkpoint(
        &self,
        options: EncryptedCheckpointOptions,
        cancel: &AtomicBool,
    ) -> Result<EncryptedHistoryCheckpointReport> {
        use initialization::EncryptedCheckpointExecutionResources;

        let mode = match options.mode {
            EncryptedCheckpointMode::Advance => {
                cognivium_wal::EncryptedWalRetentionPlanMode::Advance
            }
            EncryptedCheckpointMode::Refresh => {
                cognivium_wal::EncryptedWalRetentionPlanMode::Refresh
            }
        };
        let result = self.runtime.execute_encrypted_checkpoint_until(
            mode,
            EncryptedCheckpointExecutionResources {
                database_dir: &self.config.data_dir,
                recovery: &self.config.recovery,
                device_io: self.resources.resource_governor.device_io(),
                page_codecs: &self.resources.page_codecs,
                proof_memory: &self.resources.proof_memory,
                envelope_memory: &self.resources.recovery_pack_envelope_memory,
                capacity_counters: &self.resources.recovery_pack_capacity,
                namespace_counters: self.resources.recovery_pack_namespace.as_ref(),
                #[cfg(feature = "fault-injection")]
                recovery_pack_reclaim_faults: &self.resources.recovery_pack_reclaim_faults,
                provider: &self.resources.provider,
                root: &self.resources.root,
            },
            options.deadline,
            cancel,
        )?;
        Ok(match result {
            Some(result) => EncryptedHistoryCheckpointReport {
                disposition: match result.mode {
                    cognivium_wal::EncryptedWalRetentionPlanMode::Advance => {
                        EncryptedCheckpointDisposition::Advanced
                    }
                    cognivium_wal::EncryptedWalRetentionPlanMode::Refresh => {
                        EncryptedCheckpointDisposition::Refreshed
                    }
                },
                checkpoint_seq: Some(result.head),
                candidate_physical_bytes: Some(result.candidate_physical_bytes),
                interruption: result.interruption,
                wal: checkpoint_retirement_report(result.wal_retirement),
                recovery_pack: checkpoint_retirement_report(result.pack_retirement),
            },
            None => EncryptedHistoryCheckpointReport {
                disposition: EncryptedCheckpointDisposition::NoOp,
                checkpoint_seq: None,
                candidate_physical_bytes: None,
                interruption: EncryptedCheckpointInterruption::None,
                wal: empty_checkpoint_retirement_report(),
                recovery_pack: empty_checkpoint_retirement_report(),
            },
        })
    }

    #[cfg(test)]
    fn checkpoint_internal(
        &self,
        mode: cognivium_wal::EncryptedWalRetentionPlanMode,
    ) -> Result<Option<initialization::EncryptedCheckpointExecutionResult>> {
        use initialization::EncryptedCheckpointExecutionResources;

        self.runtime.execute_encrypted_checkpoint(
            mode,
            EncryptedCheckpointExecutionResources {
                database_dir: &self.config.data_dir,
                recovery: &self.config.recovery,
                device_io: self.resources.resource_governor.device_io(),
                page_codecs: &self.resources.page_codecs,
                proof_memory: &self.resources.proof_memory,
                envelope_memory: &self.resources.recovery_pack_envelope_memory,
                capacity_counters: &self.resources.recovery_pack_capacity,
                namespace_counters: self.resources.recovery_pack_namespace.as_ref(),
                #[cfg(feature = "fault-injection")]
                recovery_pack_reclaim_faults: &self.resources.recovery_pack_reclaim_faults,
                provider: &self.resources.provider,
                root: &self.resources.root,
            },
        )
    }

    /// Returns a bounded, sanitized operational snapshot without filesystem
    /// scans, artifact reads or KMS calls. A fenced owner returns
    /// `ready=false` so operators can observe the durable head divergence.
    pub fn metrics(&self) -> Result<EncryptedDatabaseMetricsSnapshot> {
        let runtime = self.runtime.metrics_snapshot()?;
        let query_wire = self.resources.query_wire_memory.snapshot();
        let device = self
            .resources
            .resource_governor
            .device_io()
            .snapshot()
            .map_err(resource_error)?;
        Ok(EncryptedDatabaseMetricsSnapshot {
            ready: runtime.ready,
            wal_head: runtime.wal_head,
            storage_head: runtime.storage_head,
            state_head: runtime.state_head,
            active_index_generations: runtime.active_index_generations,
            retained_memory: self.resources.resource_governor.retained_memory().usage(),
            transaction_memory: runtime.transaction_memory,
            query_result_memory: self.resources.query_memory.usage(),
            query_wire_memory: query_wire.memory,
            query_wire_memory_admissions_total: query_wire.admissions,
            query_wire_memory_rejections: query_wire.rejections,
            query_wire_encoded_responses_total: query_wire.encoded_responses,
            query_wire_encoded_bytes_total: query_wire.encoded_bytes,
            query_wire_allocation_failures_total: query_wire.allocation_failures,
            query_wire_serialization_failures_total: query_wire.serialization_failures,
            query_wire_contract_failures_total: query_wire.contract_failures,
            index_source_memory: self.resources.index_source_memory.usage(),
            artifact_encryption_memory: self.resources.artifact_encryption_memory.usage(),
            wal_recovery_memory: self.resources.wal_memory.snapshot(),
            recovery_proof_memory: self.resources.proof_memory.snapshot(),
            recovery_pack_envelope_memory: self.resources.recovery_pack_envelope_memory.usage(),
            recovery_pack_capacity: self.resources.recovery_pack_capacity.snapshot(),
            recovery_pack_namespace: self.resources.recovery_pack_namespace.snapshot(),
            consolidation_memory: runtime.consolidation_memory,
            replay_memory: self.resources.replay_memory.snapshot(),
            page_codec_memory: self.resources.page_codecs.memory_snapshot(),
            device_io: encrypted_device_io_metrics(device),
            storage: encrypted_storage_metrics(&runtime.storage),
            artifact_load: runtime.artifact_load,
            artifact_capacity: runtime.artifact_capacity,
            artifact_range_read: runtime.artifact_range_read,
            index_provider: runtime.index_provider,
            index_generations_reclaimed_total: runtime
                .reclamation
                .index_generations_reclaimed_total,
            index_reclaim_lease_skips_total: runtime.reclamation.index_reclaim_lease_skips_total,
            index_artifact_quarantines_total: runtime.reclamation.index_artifact_quarantines_total,
            index_artifact_quarantined_bytes_total: runtime
                .reclamation
                .index_artifact_quarantined_bytes_total,
            index_artifact_physical_pending_total: runtime
                .reclamation
                .index_artifact_physical_pending_total,
            index_quarantine_purged_total: runtime.reclamation.index_quarantine_purged_total,
            index_quarantine_purged_bytes_total: runtime
                .reclamation
                .index_quarantine_purged_bytes_total,
            memory_ttl_reaper_runs_total: runtime.memory_ttl.runs,
            memory_ttl_reaper_candidates_total: runtime.memory_ttl.candidates,
            memory_ttl_reaper_reaped_total: runtime.memory_ttl.reaped,
            memory_ttl_reaper_failures_total: runtime.memory_ttl.failures,
            memory_ttl_reaper_last_cutoff: runtime.memory_ttl.last_cutoff,
            memory_ttl_reaper_last_commit_seq: runtime.memory_ttl.last_commit_seq,
        })
    }

    /// Publishes one authenticated, no-replace encrypted snapshot.
    /// Original owners are captured under Engine; authentication, copy and
    /// target verification run after releasing Engine and Source guards.
    pub fn backup(&self, output: &Path) -> Result<BackupManifest> {
        reject_nested_backup_output(&self.config.data_dir, output)?;
        let output_parent = output.parent().filter(|path| !path.as_os_str().is_empty());
        let output_parent = output_parent.unwrap_or_else(|| Path::new("."));
        let destination_io = self
            .device_runtime
            .acquire_existing_directory(output_parent, &self.config.resources.io)?;
        self.runtime.backup(
            &self.config,
            &self.resources.replay_resources(),
            output,
            destination_io,
        )
    }

    /// Publishes a policy through the authenticated encrypted transaction
    /// owner. Sequence, Audit, Outbox and durable bytes remain internal.
    pub fn publish_object_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        idempotency_key: &str,
        request: &ObjectPolicyPublishRequest,
    ) -> Result<ManagedWriteResponse> {
        let memory = self.resources.resource_governor.retained_memory();
        let prepared =
            object_policy::prepare_policy_publication(memory, principal, idempotency_key, request)?;
        self.runtime
            .publish_object_policy(principal, prepared, &self.instance, memory)
    }

    /// Returns a management-authorized lease bound to this encrypted owner.
    pub fn current_object_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        deadline_ms: u64,
    ) -> Result<EncryptedObjectPolicyLease> {
        let deadline = object_policy::deadline(deadline_ms)?;
        self.runtime.current_object_policy(
            principal,
            deadline,
            &self.instance,
            self.resources.resource_governor.retained_memory(),
        )
    }

    /// Publishes one signed Hook Rule after current policy management
    /// authorization. Signature authority is verified again before WAL.
    pub fn publish_hook_rule(
        &self,
        principal: &ObjectPolicyPrincipal,
        idempotency_key: &str,
        request: &HookRulePublishRequest,
    ) -> Result<ManagedWriteResponse> {
        let memory = self.resources.resource_governor.retained_memory();
        let prepared = object_policy::prepare_hook_rule_publication(
            memory,
            principal,
            idempotency_key,
            request,
        )?;
        self.runtime
            .publish_hook_rule(principal, prepared, &self.instance, memory)
    }

    /// Publishes or replays one signed Hook Rule and returns the exact durable
    /// Audit/Outbox/Rule stamp bound to that same authorized request.
    pub fn publish_hook_rule_with_receipt(
        &self,
        principal: &ObjectPolicyPrincipal,
        idempotency_key: &str,
        request: &HookRulePublishRequest,
    ) -> Result<EncryptedHookRuleCommitReceipt> {
        let memory = self.resources.resource_governor.retained_memory();
        let prepared = object_policy::prepare_hook_rule_publication(
            memory,
            principal,
            idempotency_key,
            request,
        )?;
        let response =
            self.runtime
                .publish_hook_rule(principal, prepared, &self.instance, memory)?;
        let receipt_request = object_policy::prepare_hook_rule_publication(
            memory,
            principal,
            idempotency_key,
            request,
        )?;
        self.runtime.hook_rule_commit_receipt(
            principal,
            receipt_request,
            response,
            &self.instance,
            memory,
        )
    }

    /// Binds a live, trusted identity to this encrypted database for one
    /// bounded Resource write interval.
    pub fn resource_write_capability(
        &self,
        principal: SecurityQueryPrincipal,
    ) -> Result<EncryptedResourceWriteCapability> {
        EncryptedResourceWriteCapability::new(
            principal,
            self.instance.clone(),
            self.resources.resource_governor.retained_memory(),
        )
    }

    /// The trusted host selects this control; request bodies cannot replace it.
    /// Each operation retains fresh original receipts without refreshing source I/O.
    pub fn resource_write_capability_with_control(
        &self,
        principal: SecurityQueryPrincipal,
        control: Arc<EncryptedObjectSecurityAnchorControl>,
    ) -> Result<EncryptedResourceWriteCapability> {
        let capability = self
            .resource_write_capability(principal)?
            .with_control(control);
        drop(capability.context(self)?);
        Ok(capability)
    }

    pub(in crate::engine) fn upsert_resource_authenticated(
        &self,
        capability: &EncryptedResourceWriteCapability,
        prepared: encrypted_resource_write::PreparedEncryptedResourceUpsert,
    ) -> Result<ManagedWriteResponse> {
        let source = capability.context(self)?;
        self.runtime.upsert_resource_authenticated(
            capability,
            prepared,
            &self.instance,
            self.resources.resource_governor.retained_memory(),
            &source,
        )
    }

    pub(in crate::engine) fn upsert_resource_authenticated_with_receipt(
        &self,
        capability: &EncryptedResourceWriteCapability,
        prepared: encrypted_resource_write::PreparedEncryptedResourceUpsert,
    ) -> Result<EncryptedResourceCommitReceipt> {
        let source = capability.context(self)?;
        let memory = self.resources.resource_governor.retained_memory();
        let binding = prepared.receipt_binding();
        let response = self.runtime.upsert_resource_authenticated(
            capability,
            prepared,
            &self.instance,
            memory,
            &source,
        )?;
        self.runtime.resource_commit_receipt(
            capability,
            binding,
            response,
            &self.instance,
            memory,
            &source,
        )
    }

    pub(in crate::engine) fn delete_resource_authenticated(
        &self,
        capability: &EncryptedResourceWriteCapability,
        prepared: encrypted_resource_write::PreparedEncryptedResourceDelete,
    ) -> Result<ManagedWriteResponse> {
        let source = capability.context(self)?;
        self.runtime.delete_resource_authenticated(
            capability,
            prepared,
            &self.instance,
            self.resources.resource_governor.retained_memory(),
            &source,
        )
    }

    pub(in crate::engine) fn verify_object_policy_lease(
        &self,
        lease: &ObjectPolicyLease,
    ) -> Result<()> {
        self.runtime.verify_object_policy_lease(
            lease,
            &self.instance,
            self.resources.resource_governor.retained_memory(),
        )
    }

    pub fn ingest(
        &self,
        tenant: &str,
        idempotency_key: &str,
        input: ObservationInput,
    ) -> Result<IngestResponse> {
        self.runtime.ingest(tenant, idempotency_key, input)
    }

    pub fn upsert_memory(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.runtime.upsert_memory(tenant, idempotency_key, request)
    }

    pub fn memories(&self, tenant: &str, agent_id: Option<&str>) -> Result<EncryptedMemoryList> {
        self.runtime
            .memories(tenant, agent_id, &self.resources.query_memory)
    }

    pub fn search_memories(
        &self,
        tenant: &str,
        request: &MemorySearchRequest,
    ) -> Result<EncryptedMemorySearchResponse> {
        self.runtime
            .search_memories(tenant, request, &self.resources.query_memory)
    }

    pub fn delete_memory(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.runtime
            .delete_memory(tenant, id, idempotency_key, request)
    }

    pub fn reap_expired_memories(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryTtlReapRequest,
    ) -> Result<MemoryTtlReapResponse> {
        self.runtime
            .reap_expired_memories(tenant, idempotency_key, request)
    }

    pub fn record_memory_feedback(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryFeedbackWriteRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        self.runtime
            .record_memory_feedback(tenant, idempotency_key, request, principal)
    }

    pub fn memory_feedback(&self, tenant: &str, id: &str) -> Result<EncryptedMemoryFeedbackRecord> {
        self.runtime
            .memory_feedback(tenant, id, &self.resources.query_memory)
    }

    pub fn search_memory_feedback(
        &self,
        tenant: &str,
        request: &MemoryFeedbackSearchRequest,
    ) -> Result<EncryptedMemoryFeedbackSearchResponse> {
        self.runtime
            .search_memory_feedback(tenant, request, &self.resources.query_memory)
    }

    pub fn adjudicate_memory_feedback(
        &self,
        tenant: &str,
        idempotency_key: &str,
        feedback_id: &str,
        request: &MemoryFeedbackAdjudicationRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        self.runtime.adjudicate_memory_feedback(
            tenant,
            idempotency_key,
            feedback_id,
            request,
            principal,
        )
    }

    pub fn memory_feedback_adjudication(
        &self,
        tenant: &str,
        feedback_id: &str,
    ) -> Result<EncryptedMemoryFeedbackAdjudicationState> {
        self.runtime
            .memory_feedback_adjudication(tenant, feedback_id, &self.resources.query_memory)
    }

    pub fn search_memory_feedback_adjudications(
        &self,
        tenant: &str,
        feedback_id: &str,
        request: &MemoryFeedbackAdjudicationSearchRequest,
    ) -> Result<EncryptedMemoryFeedbackAdjudicationSearchResponse> {
        self.runtime.search_memory_feedback_adjudications(
            tenant,
            feedback_id,
            request,
            &self.resources.query_memory,
        )
    }

    pub fn consolidate_memory(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryConsolidationRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        self.runtime
            .consolidate_memory(tenant, idempotency_key, request, principal)
    }

    pub fn memory_consolidation(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EncryptedMemoryConsolidationRecord> {
        self.runtime
            .memory_consolidation(tenant, id, &self.resources.query_memory)
    }

    pub fn register_provenance(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProvenanceWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.runtime
            .register_provenance(tenant, idempotency_key, request)
    }

    pub fn provenance_ref(&self, tenant: &str, id: &str) -> Result<EncryptedExternalProvenanceRef> {
        self.runtime
            .provenance_ref(tenant, id, &self.resources.query_memory)
    }

    pub fn record_execution(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ExecutionReceiptWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.runtime
            .record_execution(tenant, idempotency_key, request)
    }

    pub fn execution_receipt(&self, tenant: &str, id: &str) -> Result<EncryptedExecutionReceipt> {
        self.runtime
            .execution_receipt(tenant, id, &self.resources.query_memory)
    }

    /// Executes one tenant-scoped hybrid retrieval against an authenticated,
    /// fixed commit snapshot. The runtime mutex is released before Storage or
    /// index I/O begins.
    pub fn retrieve(&self, tenant: &str, request: &RetrievalRequest) -> Result<EvidenceBundle> {
        self.runtime.retrieve(
            tenant,
            request,
            &self.resources.query_memory,
            self.config.max_text_bytes,
            self.config.max_embedding_dimensions,
        )
    }

    /// Encodes one business response into an exactly sized, parent-governed
    /// buffer whose reservation remains attached to the returned bytes.
    pub(crate) fn encode_http_response<T: serde::Serialize>(&self, value: &T) -> Result<Bytes> {
        self.resources.query_wire_memory.encode(value)
    }

    /// Builds a ready encrypted external generation without retaining the
    /// database transaction mutex during provider or artifact I/O.
    pub fn build_index_generation(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &IndexBuildRequest,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let maximum_source_bytes = self.config.index_scrub_io_budget_bytes;
        let maximum_source_work = usize::try_from(maximum_source_bytes).unwrap_or(usize::MAX);
        self.runtime.build_index_generation_online(
            tenant,
            idempotency_key,
            request,
            &self.resources.index_source_memory,
            maximum_source_work,
            maximum_source_bytes,
            Deadline::after(std::time::Duration::from_millis(
                self.config.index_scrub_timeout_millis,
            )),
        )
    }

    pub fn activate_index_generation(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexActivationRequest,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        self.runtime
            .activate_index_generation(tenant, index_id, idempotency_key, request)
    }

    pub fn rollback_index_generation(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexRollbackRequest,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        self.runtime
            .rollback_index_generation(tenant, index_id, idempotency_key, request)
    }

    pub fn reclaim_index_generations(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexReclaimRequest,
    ) -> Result<IndexReclaimResponse> {
        self.runtime
            .reclaim_index_generations(tenant, index_id, idempotency_key, request)
    }

    /// Advance one bounded physical window over ciphertext that a prior
    /// durable index reclamation already moved into opaque quarantine, or
    /// over one authenticated historical-key Storage file.
    pub fn run_background_maintenance(&self) -> Result<Option<EncryptedMaintenanceProgress>> {
        if !self.config.artifact_purge.enabled
            && !self.config.storage_reencryption.enabled
            && !self.config.index_reencryption.enabled
        {
            return Ok(None);
        }
        Ok(self.runtime.run_background_maintenance()?.map(|progress| {
            let storage = progress.storage;
            let index = progress.index;
            let artifact = progress.artifact;
            EncryptedMaintenanceProgress {
                storage_generation: storage.map(|progress| progress.generation),
                storage_manifest_advanced: storage.map(|progress| progress.manifest_advanced),
                storage_file_reencrypted: storage.map(|progress| progress.file_reencrypted),
                storage_remaining_historical_files: storage
                    .map(|progress| progress.remaining_historical_files),
                storage_retirement_ready: storage.map(|progress| progress.retirement_ready),
                index_phase: index.map(|progress| progress.phase),
                index_scanned: index.is_some_and(|progress| progress.scanned),
                index_migrated: index.is_some_and(|progress| progress.migrated),
                index_source_historical_files: index
                    .map_or(0, |progress| progress.source_historical_files),
                index_replacement_files: index.map_or(0, |progress| progress.replacement_files),
                index_replacement_physical_bytes: index
                    .map_or(0, |progress| progress.replacement_physical_bytes),
                index_active_handle_replaced: index
                    .is_some_and(|progress| progress.active_handle_replaced),
                index_remaining_historical_generations: index
                    .and_then(|progress| progress.remaining_historical_generations),
                index_remaining_historical_files: index
                    .and_then(|progress| progress.remaining_historical_files),
                index_retirement_ready: index.map(|progress| progress.retirement_ready),
                index_cleanup_pending: index.is_some_and(|progress| progress.cleanup_pending),
                index_cleanup_quarantined: index
                    .is_some_and(|progress| progress.cleanup_quarantined),
                index_deferred_busy: index.map_or(0, |progress| progress.deferred_busy),
                index_deferred_stale: index.map_or(0, |progress| progress.deferred_stale),
                index_deferred_resource: index.map_or(0, |progress| progress.deferred_resource),
                scan_complete: artifact.is_some_and(|progress| progress.scan_complete),
                complete: artifact.is_some_and(|progress| progress.complete),
                deferred_busy: artifact.map_or(0, |progress| progress.deferred_busy),
                scanned: artifact.map_or(0, |progress| progress.report.scanned),
                purged: artifact.map_or(0, |progress| progress.report.purged),
                purged_bytes: artifact.map_or(0, |progress| progress.report.purged_bytes),
            }
        }))
    }

    /// Audits every locally selected encrypted persistence owner at one
    /// optimistic fixed snapshot. External backups remain a separate domain.
    pub fn key_dependency_snapshot(&self) -> Result<EncryptedKeyDependencySnapshot> {
        self.runtime.key_dependency_snapshot()
    }

    pub fn active_index_generation(
        &self,
        tenant: &str,
        index_id: &str,
    ) -> Result<Option<EncryptedIndexGenerationSnapshot>> {
        self.runtime
            .index_generation_snapshot(tenant, index_id, None)
    }

    pub fn index_generation(
        &self,
        tenant: &str,
        index_id: &str,
        generation: u64,
    ) -> Result<Option<EncryptedIndexGenerationSnapshot>> {
        self.runtime
            .index_generation_snapshot(tenant, index_id, Some(Generation(generation)))
    }

    pub fn promote(
        &self,
        tenant: &str,
        observation_id: &str,
        idempotency_key: &str,
        request: &PromotionRequest,
    ) -> Result<IngestResponse> {
        self.runtime
            .promote(tenant, observation_id, idempotency_key, request)
    }

    pub fn transition_claim(
        &self,
        tenant: &str,
        claim_id: &str,
        idempotency_key: &str,
        request: &ClaimTransitionRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .transition_claim(tenant, claim_id, idempotency_key, request)
    }

    pub fn transition_claims_batch(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ClaimBatchTransitionRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .transition_claims_batch(tenant, idempotency_key, request)
    }

    /// Returns the tenant-scoped minimal current Claim view used to construct
    /// compare-and-set governance requests. This is not a historical scan.
    pub fn claim_governance(
        &self,
        tenant: &str,
        claim_id: &str,
    ) -> Result<EncryptedClaimGovernanceSnapshot> {
        self.runtime.claim_governance(tenant, claim_id)
    }

    pub fn open_contradiction(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OpenContradictionRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .open_contradiction(tenant, idempotency_key, request)
    }

    pub fn resolve_contradiction(
        &self,
        tenant: &str,
        relation_id: &str,
        idempotency_key: &str,
        request: &ResolveContradictionRequest,
    ) -> Result<ManagementResponse> {
        self.runtime
            .resolve_contradiction(tenant, relation_id, idempotency_key, request)
    }

    pub fn contradiction_relation(
        &self,
        tenant: &str,
        relation_id: &str,
        snapshot: Option<u64>,
    ) -> Result<ContradictionRelation> {
        self.runtime
            .contradiction_relation(tenant, relation_id, snapshot)
    }

    pub fn contradictions_for_claim(
        &self,
        tenant: &str,
        request: &ContradictionPageRequest,
    ) -> Result<ContradictionPage> {
        self.runtime.contradictions_for_claim(tenant, request)
    }
}

const fn empty_checkpoint_retirement_report() -> EncryptedCheckpointRetirementReport {
    EncryptedCheckpointRetirementReport {
        state: EncryptedCheckpointRetirementState::Complete,
        deleted_objects: 0,
        deleted_bytes: 0,
        pending_objects: 0,
        directory_sync_pending: false,
        verified_active_key_only: false,
    }
}

fn checkpoint_retirement_report(
    report: initialization::EncryptedCheckpointRetirementReport,
) -> EncryptedCheckpointRetirementReport {
    EncryptedCheckpointRetirementReport {
        state: match report.state {
            initialization::EncryptedCheckpointRetirementState::Complete => {
                EncryptedCheckpointRetirementState::Complete
            }
            initialization::EncryptedCheckpointRetirementState::RetryablePending => {
                EncryptedCheckpointRetirementState::RetryablePending
            }
            initialization::EncryptedCheckpointRetirementState::OperatorRequired => {
                EncryptedCheckpointRetirementState::OperatorRequired
            }
            initialization::EncryptedCheckpointRetirementState::SkippedPending => {
                EncryptedCheckpointRetirementState::SkippedPending
            }
        },
        deleted_objects: report.deleted_files,
        deleted_bytes: report.deleted_bytes,
        pending_objects: report.pending_files,
        directory_sync_pending: report.directory_sync_pending,
        verified_active_key_only: report.verified_active_key_only,
    }
}

impl EncryptedOperationResources {
    fn new(
        config: &DatabaseConfig,
        admission: EncryptedAdmission,
        device_io: DeviceIoGovernor,
    ) -> Result<Self> {
        let resource_governor =
            ResourceGovernor::with_device_io(config.resources.clone(), device_io)
                .map_err(resource_error)?;
        Self::new_with_governor(config, admission, resource_governor)
    }

    fn new_with_governor(
        config: &DatabaseConfig,
        admission: EncryptedAdmission,
        resource_governor: ResourceGovernor,
    ) -> Result<Self> {
        let wal_memory = cognivium_wal::WalRecoveryMemory::from_budget(
            resource_governor
                .memory_pool(config.wal.recovery_memory_hard_bytes)
                .map_err(resource_error)?,
        );
        let proof_memory = recovery::RecoveryProofMemory::from_budget(
            resource_governor
                .memory_pool(admission.recovery_proof_memory_limit)
                .map_err(resource_error)?,
            &config.recovery,
        )?;
        let projection_memory = resource_governor
            .memory_pool(config.projection_migration.memory_hard_bytes)
            .map_err(resource_error)?;
        let recovery_pack_envelope_memory = resource_governor
            .memory_pool(
                cognivium_recovery_pack_local::ENCRYPTED_PACK_CHECKPOINT_ENVELOPE_MEMORY_HARD_BYTES,
            )
            .map_err(resource_error)?;
        let page_codec_memory = resource_governor
            .memory_pool(config.resources.page_codec_session_hard_bytes)
            .map_err(resource_error)?;
        let page_codecs =
            PageCodecRuntime::with_builtins(page_codec_memory).map_err(resource_error)?;
        let mut column_codecs =
            ColumnCodecRegistry::with_builtins_and_page_codecs(page_codecs.clone());
        authority::register_authority_typed_columns(&mut column_codecs).map_err(storage_error)?;
        let storage_retained_memory = resource_governor
            .memory_pool(config.storage.memtable_retained_hard_bytes)
            .map_err(resource_error)?;
        let storage_metadata_memory = resource_governor
            .memory_pool(config.storage.metadata_scan_memory_hard_bytes)
            .map_err(resource_error)?;
        let artifact_load_memory =
            index_resources::artifact_load_memory(&resource_governor, config)?;
        let artifact_encryption_memory = resource_governor
            .memory_pool(config.resources.index_artifact_load_hard_bytes)
            .map_err(resource_error)?;
        let encrypted_replication_control_memory = resource_governor
            .memory_pool(config.encrypted_replication.control_memory_hard_bytes)
            .map_err(resource_error)?;
        let encrypted_replication_export_memory = resource_governor
            .memory_pool(config.encrypted_replication.export_memory_hard_bytes)
            .map_err(resource_error)?;
        let encrypted_replication_backup_memory = resource_governor
            .memory_pool(config.encrypted_replication.backup_memory_hard_bytes)
            .map_err(resource_error)?;
        let query_memory = resource_governor
            .memory_pool(config.resources.query_result_memory_hard_bytes)
            .map_err(resource_error)?;
        let retention_control_memory = resource_governor
            .memory_pool(
                cognivium_retention_control_api::RETENTION_READ_MEMORY_HARD_BYTES
                    .min(config.resources.retained_memory_hard_bytes),
            )
            .map_err(resource_error)?;
        let query_wire_memory = query_wire::QueryWireMemory::new(
            resource_governor
                .memory_pool(config.resources.query_wire_memory_hard_bytes)
                .map_err(resource_error)?,
        );
        let index_source_memory = resource_governor
            .memory_pool(config.resources.retained_memory_hard_bytes)
            .map_err(resource_error)?;
        let replay_memory = memory_consolidation_memory::MemoryConsolidationMemory::new_replay(
            resource_governor.retained_memory().clone(),
        );
        Ok(Self {
            wal_memory,
            proof_memory,
            projection_memory,
            recovery_pack_envelope_memory,
            recovery_pack_capacity: RecoveryPackCapacityCounters::default(),
            recovery_pack_namespace: Arc::new(RecoveryPackNamespaceCounters::default()),
            #[cfg(feature = "fault-injection")]
            recovery_pack_reclaim_faults:
                cognivium_recovery_pack_local::ReclaimFaultController::default(),
            page_codecs,
            storage_retained_memory,
            storage_metadata_memory,
            column_codecs: Arc::new(column_codecs),
            artifact_load_memory,
            artifact_encryption_memory,
            encrypted_replication_control_memory,
            encrypted_replication_export_memory,
            encrypted_replication_backup_memory,
            query_memory,
            retention_control_memory,
            query_wire_memory,
            index_source_memory,
            replay_memory,
            provider: admission.provider,
            root: admission.root,
            resource_governor,
        })
    }

    fn bootstrap_resources(
        &self,
        config: &DatabaseConfig,
        device_io: DeviceIoGovernor,
    ) -> EncryptedBootstrapResources {
        EncryptedBootstrapResources {
            wal_config: config.wal.clone(),
            wal_memory: self.wal_memory.clone(),
            storage_config: config.storage.clone(),
            storage_resources: StorageResources::new_with_memory_domains(
                self.storage_retained_memory.clone(),
                self.resource_governor.retained_memory().clone(),
                self.storage_metadata_memory.clone(),
                self.column_codecs.clone(),
                device_io.clone(),
            ),
            governor: device_io,
            provider: self.provider.clone(),
            artifact_load_memory: self.artifact_load_memory.clone(),
            artifact_encryption_memory: self.artifact_encryption_memory.clone(),
            encrypted_replication_control_memory: self.encrypted_replication_control_memory.clone(),
            encrypted_replication_export_memory: self.encrypted_replication_export_memory.clone(),
            encrypted_replication_backup_memory: self.encrypted_replication_backup_memory.clone(),
            artifact_max_file_bytes: config.index_artifact_max_file_bytes,
            artifact_max_generation_bytes: config.index_artifact_max_generation_bytes,
            artifact_capacity_emergency_reserve_bytes: config
                .index_artifact_emergency_reserve_bytes,
            root: self.root.clone(),
        }
    }

    fn replay_resources(&self) -> EncryptedReplayResources<'_> {
        EncryptedReplayResources {
            page_codecs: self.page_codecs.clone(),
            proof_memory: self.proof_memory.clone(),
            catalog_memory: self.resource_governor.retained_memory(),
            replay_memory: &self.replay_memory,
            projection_memory: self.projection_memory.clone(),
        }
    }
}

fn validate_encrypted_admission(
    config: &DatabaseConfig,
    runtime: &DatabaseRuntime,
) -> Result<EncryptedAdmission> {
    verification::validate_config(config)?;
    let encryption = config.encryption.clone().ok_or_else(|| {
        Error::InvalidInput("encrypted database operation requires an encryption profile".into())
    })?;
    let provider = runtime.encryption_key_provider().ok_or_else(|| {
        Error::InvalidInput("encrypted database profile requires an external key provider".into())
    })?;
    if !config.access_mode.writable() {
        return Err(Error::RecoveryRequired {
            code: "ENCRYPTED_READ_ONLY_UNAVAILABLE".into(),
            message: "encrypted read-only replica ownership is not yet available".into(),
        });
    }
    if config.learned_sparse.is_some() || config.precomputed_sparse.is_some() {
        return Err(Error::RecoveryRequired {
            code: "ENCRYPTED_LEARNED_SPARSE_UNAVAILABLE".into(),
            message: "encrypted learned-sparse startup requires its retained model owner".into(),
        });
    }
    #[cfg(feature = "fault-injection")]
    if config.wal_faults.is_some() || config.recovery_pack_faults.is_some() {
        return Err(Error::InvalidInput(
            "encrypted public operations do not accept plaintext fault controllers".into(),
        ));
    }
    let validation = verification::validate_open_policies(config, runtime)?;
    drop(validation.ordered_identity_provider);
    Ok(EncryptedAdmission {
        provider,
        root: EncryptedBootstrapRoot {
            database_id: encryption.database_id(),
            security_domain: encryption.security_domain(),
            active_key_id: encryption.active_key_id().to_owned(),
            historical_key_ids: encryption.historical_key_ids().to_vec(),
        },
        recovery_proof_memory_limit: validation.recovery_proof_memory_limit,
    })
}

fn encrypted_device_io_metrics(
    snapshot: cognivium_resource_governor::DeviceIoSnapshot,
) -> EncryptedDeviceIoMetricsSnapshot {
    EncryptedDeviceIoMetricsSnapshot {
        fenced: snapshot.fenced,
        inflight_operations: snapshot.inflight_operations,
        inflight_bytes: snapshot.inflight_bytes,
        peak_inflight_operations: snapshot.peak_inflight_operations,
        peak_inflight_bytes: snapshot.peak_inflight_bytes,
        max_inflight_operations: snapshot.max_inflight_operations,
        max_inflight_bytes: snapshot.max_inflight_bytes,
        max_request_bytes: snapshot.max_request_bytes,
        max_queued_operations: snapshot.max_queued_operations,
        deadline_slack_millis: snapshot.deadline_slack_millis,
        capacity: snapshot.capacity,
        classes: snapshot.classes,
    }
}

fn encrypted_storage_metrics(
    snapshot: &cognivium_storage_local::EncryptedStorageOperationalSnapshot,
) -> EncryptedStorageMetricsSnapshot {
    EncryptedStorageMetricsSnapshot {
        base_watermark: snapshot.base_watermark.0,
        durable_delta_watermark: snapshot.durable_delta_watermark.0,
        range_watermark_bands: snapshot.range_watermark_bands,
        maximum_range_watermark: snapshot.maximum_range_watermark.0,
        memtable_rows: snapshot.memtable_rows,
        memtable_bytes: snapshot.memtable_bytes,
        memtable_retained_bytes: snapshot.memtable_retained_bytes,
        memtable_retained_peak_bytes: snapshot.memtable_retained_peak_bytes,
        memtable_retained_limit_bytes: snapshot.memtable_retained_limit_bytes,
        metadata_scan_memory: snapshot.metadata_scan_memory,
        metadata_scan_memory_rejections: snapshot.metadata_scan_memory_rejections,
        prepared_write_pending: snapshot.prepared_write_pending,
        base_segments: snapshot.base_segments,
        base_rows: snapshot.base_rows,
        base_bytes: snapshot.base_bytes,
        point_gets_total: snapshot.point_gets_total,
        point_batch_requests_total: snapshot.point_batch_requests_total,
        source_read_calls: snapshot.source_read_calls,
        source_read_bytes: snapshot.source_read_bytes,
        source_read_errors: snapshot.source_read_errors,
        freezes_total: snapshot.freezes_total,
        compactions_total: snapshot.compactions_total,
        retired_pending: snapshot.retired_pending,
        lease_skips_total: snapshot.lease_skips_total,
        quarantined_files_total: snapshot.quarantined_files_total,
        quarantined_bytes_total: snapshot.quarantined_bytes_total,
        purged_files_total: snapshot.purged_files_total,
        purged_bytes_total: snapshot.purged_bytes_total,
        active_bytes: snapshot.active_bytes,
        managed_bytes: snapshot.managed_bytes,
        physical_amplification_millis: snapshot.physical_amplification_millis,
    }
}

fn reject_nested_backup_output(database: &Path, output: &Path) -> Result<()> {
    let database = lexical_absolute(database)?;
    let output = lexical_absolute(output)?;
    if output.starts_with(&database) {
        return Err(Error::InvalidInput(
            "encrypted backup output must be outside the database root".into(),
        ));
    }
    Ok(())
}

fn reject_overlapping_restore_paths(backup: &Path, target: &Path) -> Result<()> {
    let backup = lexical_absolute(backup)?;
    let target = lexical_absolute(target)?;
    if backup.starts_with(&target) || target.starts_with(&backup) {
        return Err(Error::InvalidInput(
            "encrypted restore source and target roots must be disjoint".into(),
        ));
    }
    Ok(())
}

fn reject_overlapping_replication_seed_paths(database: &Path, backup: &Path) -> Result<()> {
    let database = lexical_absolute(database)?;
    let backup = lexical_absolute(backup)?;
    if database.starts_with(&backup) || backup.starts_with(&database) {
        return Err(Error::InvalidInput(
            "encrypted replication seed backup and database roots must be disjoint".into(),
        ));
    }
    Ok(())
}

pub(super) fn lexical_absolute(path: &Path) -> Result<PathBuf> {
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut normalized = PathBuf::new();
    for component in candidate.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    return Err(Error::InvalidInput(
                        "encrypted backup path escapes its filesystem root".into(),
                    ));
                }
            }
            Component::Normal(name) => normalized.push(name),
        }
    }
    Ok(normalized)
}

#[cfg(test)]
#[path = "encrypted_database/tests/business_rotation.rs"]
mod business_rotation_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/checkpoint.rs"]
mod checkpoint_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/claim_transition_hook.rs"]
mod claim_transition_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/context_registration_hook.rs"]
mod context_registration_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/evidence_state.rs"]
mod evidence_state_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/governance_rotation.rs"]
mod governance_rotation_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/hook_backup_convergence.rs"]
mod hook_backup_convergence_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/hook_trust_rotation.rs"]
mod hook_trust_rotation_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/knowledge_rotation.rs"]
mod knowledge_rotation_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/memory_consolidation_hook.rs"]
mod memory_consolidation_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/memory_event_hook.rs"]
mod memory_event_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/memory_feedback_adjudication_hook.rs"]
mod memory_feedback_adjudication_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/memory_feedback_hook.rs"]
mod memory_feedback_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/memory_ttl_hook.rs"]
mod memory_ttl_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/observation_state.rs"]
pub(in crate::engine) mod observation_state_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/ontology_lifecycle_hook.rs"]
mod ontology_lifecycle_hook_tests;
#[cfg(all(test, feature = "fault-injection"))]
#[path = "encrypted_database/tests/physical_wal_support.rs"]
mod physical_wal_test_support;
#[cfg(test)]
#[path = "encrypted_database/tests/policy_rule_api.rs"]
mod policy_rule_api_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/projection_set_lifecycle_hook.rs"]
mod projection_set_lifecycle_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/provenance_execution_hook.rs"]
mod provenance_execution_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/replication_export.rs"]
mod replication_export_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/replication_generation.rs"]
mod replication_generation_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/resource_write_api.rs"]
mod resource_write_api_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/rotation_provider.rs"]
mod rotation_test_support;
#[cfg(test)]
#[path = "encrypted_database/tests/security_admission.rs"]
mod security_admission_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/semantic_document_hook.rs"]
mod semantic_document_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/semantic_rotation.rs"]
mod semantic_rotation_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/semantic_shape_rdf.rs"]
mod semantic_shape_rdf_tests;

#[cfg(test)]
#[path = "encrypted_database/tests/semantic_shape_terms.rs"]
mod semantic_shape_terms_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/semantic_shape_values.rs"]
mod semantic_shape_values_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/shape_set_lifecycle_hook.rs"]
mod shape_set_lifecycle_hook_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/storage_compaction.rs"]
mod storage_compaction_tests;
#[cfg(test)]
#[path = "encrypted_database/tests/storage_freeze.rs"]
mod storage_freeze_tests;
