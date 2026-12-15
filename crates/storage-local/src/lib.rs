#![forbid(unsafe_code)]

mod checkpoint;
mod checkpoint_writer;
mod config;
mod encrypted_runtime;
mod encrypted_source;
mod historical_keys;
pub use encrypted_runtime::backup_snapshot::{
    AuthenticatedEncryptedStorageBackupSnapshot, EncryptedStorageBackupFile,
    EncryptedStorageBackupFiles, EncryptedStorageBackupName, EncryptedStorageBackupSnapshot,
};
// The v7 payload is staged until the authenticated Control publisher owns it.
#[allow(dead_code)]
mod encrypted_manifest;
pub use encrypted_manifest::root::TrustedEncryptedRoot as TrustedEncryptedStorageRoot;
pub use encrypted_source::{EncryptedSourceExpectation, EncryptedStorageByteSource};
mod file_source;
mod history;
mod lifecycle;
mod maintenance;
mod manifest;
mod metadata_io;
mod operational_metrics;
mod physical_metrics;
pub use operational_metrics::EncryptedStorageOperationalSnapshot;
mod output_capacity;
mod publication;
mod publication_faults;
mod publisher;
#[cfg(any(test, feature = "fault-injection"))]
pub use publication_faults::{FaultAction, FaultController, FaultPoint};
mod range_checkpoint;
mod read_view;
mod resources;
mod root_format;
mod run_writer;
mod snapshot;
mod source_policy;
pub use source_policy::RangeSourceMetrics;
mod transaction;
pub use transaction::{
    DetachedPreparedWrite, EncryptedPrepare, EncryptedPreparePressure, EncryptedPublishedCommit,
};
mod typed_scan;

#[cfg(test)]
mod deferred_open_bench;
#[cfg(test)]
mod point_batch_bench;
#[cfg(test)]
mod point_bench;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard};

use cognivium_common::{Deadline, ExclusiveGate, Result, SharedMemoryBudget, StableError};
use cognivium_storage_api::{
    Checkpoint, CheckpointRange, CommitReceipt, MutationBatch, MutationOperation, PreparedWrite,
    RangeCheckpoint, RangeCheckpointStats, SnapshotReader, StorageEngine,
};
use cognivium_storage_columnar::{PhysicalRow, RowGroupCachePool, RowOperation};
use cognivium_storage_delta::DeltaMemTable;

#[cfg(test)]
use cognivium_storage_columnar::SegmentReader;
use cognivium_types::CommitSeq;
use serde::Serialize;

pub use config::LocalStorageConfig;
use manifest::Manifest;
pub use output_capacity::{
    DEFAULT_STORAGE_CAPACITY_EMERGENCY_RESERVE_BYTES, StorageOutputCapacityPlan,
};
use read_view::{FileReadView, PointReadCounters};
pub use resources::StorageResources;
use snapshot::LocalSnapshot;
pub use typed_scan::{
    LocalTypedSnapshot, TypedScanContinuation, TypedSnapshotScanFailure,
    TypedSnapshotScanPageResult, TypedSnapshotScanPhase, TypedSnapshotScanReceipt,
    TypedSnapshotScanRequest, TypedSnapshotScanResult,
};

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RunLevelMetrics {
    pub level: u8,
    pub runs: usize,
    pub bytes: usize,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct StorageMaintenanceSnapshot {
    pub publication: cognivium_common::publication::RecoveryStatus,
    pub logical_head: CommitSeq,
    pub base_watermark: CommitSeq,
    pub durable_delta_watermark: CommitSeq,
    pub range_watermark_bands: usize,
    pub maximum_range_watermark: CommitSeq,
    pub range_checkpoints_total: u64,
    pub last_range_checkpoint: Option<RangeCheckpointStats>,
    pub memtable_rows: usize,
    pub memtable_bytes: usize,
    pub memtable_retained_bytes: usize,
    pub memtable_retained_peak_bytes: usize,
    pub memtable_retained_limit_bytes: usize,
    pub metadata_scan_memory: cognivium_common::MemoryUsage,
    pub metadata_scan_memory_rejections: u64,
    pub output_inventory_scans_total: u64,
    pub output_inventory_admissions_total: u64,
    pub output_inventory_reused_admissions_total: u64,
    pub output_capacity_manifest_admissions_total: u64,
    pub output_capacity_file_admissions_total: u64,
    pub output_capacity_rejections_total: u64,
    pub output_capacity_last_file_required_bytes: u64,
    pub output_capacity_max_file_required_bytes: u64,
    pub prepared_write_pending: bool,
    pub base_segments: usize,
    pub base_rows: u64,
    pub base_bytes: u64,
    pub base_min_segment_rows: u64,
    pub base_max_segment_rows: u64,
    pub base_average_segment_rows: u64,
    pub base_min_segment_bytes: u64,
    pub base_max_segment_bytes: u64,
    pub base_average_segment_bytes: u64,
    pub point_gets_total: u64,
    pub point_base_readers_touched_total: u64,
    pub point_run_readers_touched_total: u64,
    pub point_delta_hits_total: u64,
    pub point_future_runs_pruned_total: u64,
    pub point_range_runs_pruned_total: u64,
    pub point_checkpoint_runs_pruned_total: u64,
    pub point_batch_requests_total: u64,
    pub point_batch_input_ids_total: u64,
    pub point_batch_unique_ids_total: u64,
    pub point_batch_deduplicated_ids_total: u64,
    pub point_batch_rejections_total: u64,
    pub point_batch_result_materialized_bytes_total: u64,
    pub filter: cognivium_storage_columnar::PointFilterUsage,
    pub filter_cache: cognivium_common::cache::CacheUsage,
    pub range_sources: RangeSourceMetrics,
    pub last_checkpoint_input_rows: usize,
    pub last_checkpoint_output_segments: usize,
    pub last_checkpoint_max_buffered_rows: usize,
    pub last_checkpoint_max_buffered_bytes: usize,
    pub last_checkpoint_encoded_bytes: usize,
    pub last_checkpoint_elapsed_micros: u64,
    pub row_group_cache_registered_segments: usize,
    pub row_group_cache_registered_groups: usize,
    pub row_group_cache_registered_estimated_bytes: usize,
    pub row_group_cache_groups: usize,
    pub row_group_cache_estimated_bytes: usize,
    pub row_group_cache_pinned_groups: usize,
    pub row_group_cache_authority_metadata_entries: usize,
    pub row_group_cache_authority_metadata_bytes: usize,
    pub row_group_cache_authority_metadata_pinned_entries: usize,
    pub row_group_cache_authority_metadata_hits: u64,
    pub row_group_cache_authority_metadata_misses: u64,
    pub row_group_cache_authority_metadata_insertions: u64,
    pub row_group_cache_authority_metadata_evictions: u64,
    pub row_group_cache_authority_metadata_oversized_bypasses: u64,
    pub row_group_cache_authority_metadata_capacity_bypasses: u64,
    pub row_group_cache_authority_metadata_duplicate_loads: u64,
    pub row_group_cache_authority_metadata_pinned_eviction_skips: u64,
    pub row_group_cache_authority_metadata_resident_loads: u64,
    pub row_group_cache_authority_metadata_transient_loads: u64,
    pub row_group_cache_authority_metadata_loader_failures: u64,
    pub row_group_cache_authority_metadata_memory_rejections: u64,
    pub row_group_cache_hits: u64,
    pub row_group_cache_misses: u64,
    pub row_group_cache_insertions: u64,
    pub row_group_cache_evictions: u64,
    pub row_group_cache_oversized_bypasses: u64,
    pub row_group_cache_capacity_bypasses: u64,
    pub row_group_cache_duplicate_decodes: u64,
    pub row_group_cache_pinned_eviction_skips: u64,
    pub row_group_cache_resident_loads: u64,
    pub row_group_cache_transient_loads: u64,
    pub row_group_cache_loader_failures: u64,
    pub row_group_cache_memory_rejections: u64,
    pub row_group_cache_resident_memory_used_bytes: usize,
    pub row_group_cache_resident_memory_peak_bytes: usize,
    pub row_group_cache_resident_memory_limit_bytes: usize,
    pub row_group_cache_transient_memory_used_bytes: usize,
    pub row_group_cache_transient_memory_peak_bytes: usize,
    pub row_group_cache_transient_memory_limit_bytes: usize,
    pub source_buffer_memory: cognivium_common::MemoryUsage,
    pub source_buffer_memory_rejections: u64,
    pub lazy_extent_memory: cognivium_common::MemoryUsage,
    pub lazy_extent_memory_rejections: u64,
    pub lazy_decode_memory: cognivium_common::MemoryUsage,
    pub lazy_decode_memory_rejections: u64,
    pub encode_buffered_memory: cognivium_common::MemoryUsage,
    pub encode_buffered_memory_rejections: u64,
    pub encode_scratch_memory: cognivium_common::MemoryUsage,
    pub encode_scratch_memory_rejections: u64,
    pub source_file_readers: usize,
    pub source_memory_readers: usize,
    pub source_other_readers: usize,
    pub source_format_v2_readers: usize,
    pub source_format_v3_readers: usize,
    pub segment_full_opens: u64,
    pub segment_deferred_opens: u64,
    pub segment_full_verifications: u64,
    pub segment_full_verification_failures: u64,
    pub deferred_open_payload_pages: u64,
    pub deferred_open_payload_bytes: u64,
    pub deferred_open_coalesced_groups: u64,
    pub deferred_open_legacy_groups: u64,
    pub deferred_open_metadata_bytes: u64,
    pub source_schema_summary_available_groups: u64,
    pub source_schema_summary_unavailable_groups: u64,
    pub source_schema_summary_retained_bytes: u64,
    pub source_read_calls: u64,
    pub source_read_bytes: u64,
    pub source_read_errors: u64,
    pub source_backend_calls: u64,
    pub source_backend_interrupts: u64,
    pub source_backend_short_progress: u64,
    pub lazy_metadata_read_calls: u64,
    pub lazy_metadata_read_bytes: u64,
    pub lazy_point_batch_calls: u64,
    pub lazy_point_batch_ids: u64,
    pub lazy_point_batch_groups: u64,
    pub lazy_payload_materializations: u64,
    pub lazy_payload_read_pages: u64,
    pub lazy_payload_read_extents: u64,
    pub lazy_payload_extent_cache_hits: u64,
    pub lazy_payload_read_bytes: u64,
    pub lazy_payload_decoded_bytes: u64,
    pub lazy_payload_available_bytes: u64,
    pub lazy_payload_materialized_bytes: u64,
    pub lazy_payload_errors: u64,
    pub payload_codec: cognivium_storage_columnar::PayloadCodecUsage,
    pub levels: Vec<RunLevelMetrics>,
    pub freezes_total: u64,
    pub compactions_total: u64,
    pub last_compaction_input_rows: usize,
    pub last_compaction_input_bytes: usize,
    pub last_compaction_output_rows: usize,
    pub last_compaction_output_bytes: usize,
    pub last_compaction_max_buffered_rows: usize,
    pub last_compaction_max_buffered_bytes: usize,
    pub last_compaction_elapsed_micros: u64,
    pub compaction_max_input_rows: usize,
    pub compaction_max_input_bytes: usize,
    pub compaction_max_buffered_rows: usize,
    pub compaction_max_buffered_bytes: usize,
    pub last_error_code: Option<String>,
    pub retired_pending: usize,
    pub lease_skips_total: u64,
    pub quarantined_files_total: u64,
    pub quarantined_bytes_total: u64,
    pub purged_files_total: u64,
    pub purged_bytes_total: u64,
    pub orphan_reconciled_total: u64,
    pub active_bytes: u64,
    pub managed_bytes: u64,
    pub physical_amplification_millis: u64,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct StorageReclaimReport {
    pub retired_pending: usize,
    pub leased_skipped: usize,
    pub quarantined_files: usize,
    pub quarantined_bytes: u64,
    pub purged_files: usize,
    pub purged_bytes: u64,
    pub orphan_reconciled: usize,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct StorageReencryptionProgress {
    pub generation: u64,
    pub manifest_advanced: bool,
    pub file_reencrypted: bool,
    pub remaining_historical_files: usize,
    pub retirement_ready: bool,
}

/// Low-cardinality historical-key dependencies of the authenticated active
/// Storage view. Key identities and paths are intentionally omitted.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct StorageKeyDependencySnapshot {
    pub generation: u64,
    pub historical_files: usize,
    pub control_uses_historical_key: bool,
    /// Original physical sources/Control versions, including retained readers.
    pub historical_version_owners: usize,
    /// Detects acquire/drop ABA during a two-capture dependency audit.
    pub version_owner_epoch: u64,
}

impl StorageKeyDependencySnapshot {
    pub const fn retirement_ready(self) -> bool {
        self.historical_files == 0
            && !self.control_uses_historical_key
            && self.historical_version_owners == 0
    }
}

#[derive(Debug)]
pub struct StorageBackupLease<'a> {
    _maintenance: MutexGuard<'a, ()>,
    files: BackupFiles,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct BackupFiles {
    files: Vec<PathBuf>,
    integrity: std::collections::BTreeMap<PathBuf, cognivium_common::stream_io::FileIntegrity>,
    _encrypted_control: Option<Arc<encrypted_manifest::files::ResidentControlVersion>>,
}

impl StorageBackupLease<'_> {
    pub fn files(&self) -> &[PathBuf] {
        &self.files.files
    }
    pub fn integrity(&self, path: &Path) -> Option<&cognivium_common::stream_io::FileIntegrity> {
        self.files.integrity.get(path)
    }
}

#[derive(Debug)]
pub(crate) struct State {
    head: CommitSeq,
    file_view: Arc<FileReadView>,
    delta: DeltaMemTable,
    freezes_total: u64,
    compactions_total: u64,
    range_checkpoints_total: u64,
    last_range_checkpoint: Option<RangeCheckpointStats>,
    last_compaction_input_rows: usize,
    last_compaction_input_bytes: usize,
    last_compaction_output_rows: usize,
    last_compaction_output_bytes: usize,
    last_compaction_max_buffered_rows: usize,
    last_compaction_max_buffered_bytes: usize,
    last_compaction_elapsed_micros: u64,
    compaction_max_input_rows: usize,
    compaction_max_input_bytes: usize,
    compaction_max_buffered_rows: usize,
    compaction_max_buffered_bytes: usize,
    last_error_code: Option<String>,
    retired: Vec<lifecycle::RetiredFile>,
    lease_skips_total: u64,
    quarantined_files_total: u64,
    quarantined_bytes_total: u64,
    purged_files_total: u64,
    purged_bytes_total: u64,
    orphan_reconciled_total: u64,
    last_checkpoint_input_rows: usize,
    last_checkpoint_output_segments: usize,
    last_checkpoint_max_buffered_rows: usize,
    last_checkpoint_max_buffered_bytes: usize,
    last_checkpoint_encoded_bytes: usize,
    last_checkpoint_elapsed_micros: u64,
}

#[derive(Debug)]
pub struct LocalStorage {
    directory: PathBuf,
    config: LocalStorageConfig,
    read_only: bool,
    encrypted: bool,
    encrypted_backup: Option<BackupFiles>,
    encrypted_key_dependencies: Option<StorageKeyDependencySnapshot>,
    encrypted_runtime: Option<Mutex<encrypted_runtime::EncryptedRuntime>>,
    encrypted_physical: Option<Arc<physical_metrics::PhysicalMetrics>>,
    recovery_ready: AtomicBool,
    state: RwLock<State>,
    maintenance: Mutex<()>,
    prepared_gate: ExclusiveGate,
    row_group_cache: RowGroupCachePool,
    column_codecs: Arc<cognivium_storage_columnar::ColumnCodecRegistry>,
    delta_budget: SharedMemoryBudget,
    metadata_memory: metadata_io::MetadataMemoryPool,
    device_io: cognivium_resource_governor::DeviceIoGovernor,
    point: Arc<PointReadCounters>,
    source_policy: source_policy::SourcePolicyCounters,
    output_inventory_counters: Arc<lifecycle::OutputInventoryCounters>,
    output_capacity_counters: Arc<output_capacity::OutputCapacityCounters>,
    publication_fence: cognivium_common::publication::RecoveryFence,
    publication_hooks: publication_faults::PublicationHooks,
}

struct OpenedLocalStorage {
    directory: PathBuf,
    config: LocalStorageConfig,
    read_only: bool,
    encrypted: bool,
    encrypted_backup: Option<BackupFiles>,
    encrypted_key_dependencies: Option<StorageKeyDependencySnapshot>,
    encrypted_runtime: Option<encrypted_runtime::EncryptedRuntime>,
    encrypted_physical: Option<Arc<physical_metrics::PhysicalMetrics>>,
    resources: StorageResources,
    hooks: publication_faults::PublicationHooks,
    metadata_memory: metadata_io::MetadataMemoryPool,
    row_group_cache: RowGroupCachePool,
    column_codecs: Arc<cognivium_storage_columnar::ColumnCodecRegistry>,
    file_view: Arc<FileReadView>,
    startup: StorageReclaimReport,
}

impl LocalStorage {
    pub fn open(database_dir: &Path) -> Result<Self> {
        Self::open_with_config(database_dir, LocalStorageConfig::default())
    }

    pub fn open_with_config(database_dir: &Path, config: LocalStorageConfig) -> Result<Self> {
        let resources = StorageResources::isolated(&config)?;
        Self::open_with_resources(database_dir, config, resources)
    }

    pub fn open_with_resources(
        database_dir: &Path,
        config: LocalStorageConfig,
        resources: StorageResources,
    ) -> Result<Self> {
        Self::open_with_hooks(
            database_dir,
            config,
            resources,
            publication_faults::PublicationHooks::default(),
            false,
        )
    }

    pub fn open_existing_read_only_with_resources(
        database_dir: &Path,
        config: LocalStorageConfig,
        resources: StorageResources,
    ) -> Result<Self> {
        Self::open_with_hooks(
            database_dir,
            config,
            resources,
            publication_faults::PublicationHooks::default(),
            true,
        )
    }

    /// The caller holds the database root lock and supplies an independently
    /// trusted encryption identity. This read-only entry does not enable the
    /// Engine encryption profile or plaintext Storage maintenance paths.
    pub fn open_existing_encrypted_read_only_with_resources(
        database_dir: &Path,
        config: LocalStorageConfig,
        resources: StorageResources,
        provider: &dyn cognivium_envelope_crypto::KeyProvider,
        root: TrustedEncryptedStorageRoot<'_>,
    ) -> Result<Self> {
        config.validate()?;
        resources.validate(&config)?;
        let io_context = cognivium_resource_governor::IoContext::commit_recovery();
        let _io_context = io_context.enter()?;
        let row_group_cache = RowGroupCachePool::from_limits_with_memory(
            &config.columnar,
            resources.columnar_read_memory().clone(),
        )?;
        let column_codecs = resources.column_codecs().clone();
        let (owner, opened) = encrypted_manifest::files::EncryptedManifestFiles::reopen_with_view(
            database_dir,
            &config,
            encrypted_manifest::files::SemanticReaders {
                cache: &row_group_cache,
                codecs: &column_codecs,
            },
            resources.device_io(),
            resources.metadata_memory(),
            provider,
            root,
        )?;
        let encrypted_key_dependencies = owner.key_dependency_snapshot(&opened.manifest)?;
        let encrypted_backup =
            owner.backup_inventory_from_proof(&opened.manifest, opened.head_proof)?;
        let encrypted_physical = Some(owner.physical_metrics());
        drop(owner);
        let metadata_memory =
            metadata_io::MetadataMemoryPool::new(resources.metadata_memory().clone());
        Self::assemble(OpenedLocalStorage {
            directory: database_dir.join("base"),
            config,
            read_only: true,
            encrypted: true,
            encrypted_backup: Some(encrypted_backup),
            encrypted_key_dependencies: Some(encrypted_key_dependencies),
            encrypted_runtime: None,
            encrypted_physical,
            resources,
            hooks: publication_faults::PublicationHooks::default(),
            metadata_memory,
            row_group_cache,
            column_codecs,
            file_view: opened.file_view,
            startup: StorageReclaimReport::default(),
        })
    }

    /// The caller holds the database root lock for this instance's lifetime
    /// and replays WAL-proven commits before accepting new writes.
    pub fn initialize_empty_encrypted_writable_with_resources(
        database_dir: &Path,
        config: LocalStorageConfig,
        resources: StorageResources,
        provider: Arc<dyn cognivium_envelope_crypto::KeyProvider>,
        root: TrustedEncryptedStorageRoot<'_>,
    ) -> Result<Self> {
        config.validate()?;
        resources.validate(&config)?;
        {
            let io_context = cognivium_resource_governor::IoContext::commit_recovery();
            let _io_context = io_context.enter()?;
            let row_group_cache = RowGroupCachePool::from_limits_with_memory(
                &config.columnar,
                resources.columnar_read_memory().clone(),
            )?;
            let column_codecs = resources.column_codecs().clone();
            let (owner, _) = encrypted_manifest::files::EncryptedManifestFiles::initialize(
                database_dir,
                &config,
                encrypted_manifest::files::SemanticReaders {
                    cache: &row_group_cache,
                    codecs: &column_codecs,
                },
                resources.device_io(),
                resources.metadata_memory(),
                provider.as_ref(),
                root,
            )?;
            drop(owner);
        }
        Self::open_existing_encrypted_writable_with_resources(
            database_dir,
            config,
            resources,
            provider,
            root,
        )
    }

    /// The caller holds the database root lock for this instance's lifetime
    /// and replays WAL-proven commits before accepting new writes.
    pub fn open_existing_encrypted_writable_with_resources(
        database_dir: &Path,
        config: LocalStorageConfig,
        resources: StorageResources,
        provider: Arc<dyn cognivium_envelope_crypto::KeyProvider>,
        root: TrustedEncryptedStorageRoot<'_>,
    ) -> Result<Self> {
        config.validate()?;
        resources.validate(&config)?;
        let io_context = cognivium_resource_governor::IoContext::commit_recovery();
        let _io_context = io_context.enter()?;
        let row_group_cache = RowGroupCachePool::from_limits_with_memory(
            &config.columnar,
            resources.columnar_read_memory().clone(),
        )?;
        let column_codecs = resources.column_codecs().clone();
        let (mut owner, opened) =
            encrypted_manifest::files::EncryptedManifestFiles::reopen_with_view(
                database_dir,
                &config,
                encrypted_manifest::files::SemanticReaders {
                    cache: &row_group_cache,
                    codecs: &column_codecs,
                },
                resources.device_io(),
                resources.metadata_memory(),
                provider.as_ref(),
                root,
            )?;
        let reclaimed = owner.reclaim_orphans(&opened.manifest)?;
        let backup = owner.backup_inventory_from_proof(&opened.manifest, opened.head_proof)?;
        let encrypted_physical = Some(owner.physical_metrics());
        let detached = owner.detach()?;
        let runtime = encrypted_runtime::EncryptedRuntime::new(
            database_dir.to_owned(),
            root,
            provider,
            resources.metadata_memory().clone(),
            detached,
            opened.manifest,
            backup,
        )?;
        let metadata_memory =
            metadata_io::MetadataMemoryPool::new(resources.metadata_memory().clone());
        Self::assemble(OpenedLocalStorage {
            directory: database_dir.join("base"),
            config,
            read_only: false,
            encrypted: true,
            encrypted_backup: None,
            encrypted_key_dependencies: None,
            encrypted_runtime: Some(runtime),
            encrypted_physical,
            resources,
            hooks: publication_faults::PublicationHooks::default(),
            metadata_memory,
            row_group_cache,
            column_codecs,
            file_view: opened.file_view,
            startup: StorageReclaimReport {
                orphan_reconciled: reclaimed.removed_files,
                ..StorageReclaimReport::default()
            },
        })
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_faults(
        database_dir: &Path,
        config: LocalStorageConfig,
        controller: FaultController,
    ) -> Result<Self> {
        let resources = StorageResources::isolated(&config)?;
        Self::open_with_faults_and_resources(database_dir, config, resources, controller)
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_faults_and_resources(
        database_dir: &Path,
        config: LocalStorageConfig,
        resources: StorageResources,
        controller: FaultController,
    ) -> Result<Self> {
        Self::open_with_hooks(
            database_dir,
            config,
            resources,
            publication_faults::PublicationHooks { controller },
            false,
        )
    }

    fn open_with_hooks(
        database_dir: &Path,
        config: LocalStorageConfig,
        resources: StorageResources,
        hooks: publication_faults::PublicationHooks,
        read_only: bool,
    ) -> Result<Self> {
        config.validate()?;
        resources.validate(&config)?;
        let metadata_memory =
            metadata_io::MetadataMemoryPool::new(resources.metadata_memory().clone());
        let io_context = cognivium_resource_governor::IoContext::commit_recovery();
        let _io_context = io_context.enter()?;
        root_format::require_plaintext_root(database_dir, resources.device_io())?;
        let directory = database_dir.join("base");
        if !read_only {
            metadata_io::create_dir_all(&directory, resources.device_io(), io_context)?;
        }
        let directory_metadata =
            metadata_io::optional_symlink_metadata(&directory, resources.device_io(), io_context)?;
        if directory_metadata
            .as_ref()
            .is_some_and(|metadata| !metadata.file_type().is_dir())
        {
            return Err(corrupt("storage base path is not a directory"));
        }
        let row_group_cache = RowGroupCachePool::from_limits_with_memory(
            &config.columnar,
            resources.columnar_read_memory().clone(),
        )?;
        let column_codecs = resources.column_codecs().clone();
        let opened = manifest::open(
            &directory,
            &config,
            &row_group_cache,
            &column_codecs,
            resources.device_io(),
        )?;
        let has_manifest = opened.is_some();
        let (manifest, bases, runs) = opened.map_or_else(
            || (Manifest::empty(), Vec::new(), Vec::new()),
            |opened| {
                (
                    opened.manifest,
                    opened.bases.into_iter().map(Arc::new).collect(),
                    opened.runs.into_iter().map(Arc::new).collect(),
                )
            },
        );
        let file_view = FileReadView::new(manifest, bases, runs, &config)?;
        let startup = if read_only {
            lifecycle::validate_startup_read_only(
                &directory,
                &file_view.manifest,
                &config,
                resources.device_io(),
                &metadata_memory,
            )?;
            StorageReclaimReport::default()
        } else {
            publication::seal_recovery(&directory, has_manifest, &hooks, resources.device_io())?;
            lifecycle::reconcile_startup(
                &directory,
                &file_view.manifest,
                &config,
                resources.device_io(),
                &metadata_memory,
            )?
        };
        Self::assemble(OpenedLocalStorage {
            directory,
            config,
            read_only,
            encrypted: false,
            encrypted_backup: None,
            encrypted_key_dependencies: None,
            encrypted_runtime: None,
            encrypted_physical: None,
            resources,
            hooks,
            metadata_memory,
            row_group_cache,
            column_codecs,
            file_view,
            startup,
        })
    }

    fn assemble(opened: OpenedLocalStorage) -> Result<Self> {
        let OpenedLocalStorage {
            directory,
            config,
            read_only,
            encrypted,
            encrypted_backup,
            encrypted_key_dependencies,
            encrypted_runtime,
            encrypted_physical,
            resources,
            hooks,
            metadata_memory,
            row_group_cache,
            column_codecs,
            file_view,
            startup,
        } = opened;
        let head = file_view.manifest.durable_delta_watermark;
        let delta_budget = resources.retained_memory().clone();
        let delta = DeltaMemTable::with_budget(config.delta_limits(), delta_budget.clone())?;
        Ok(Self {
            directory,
            config,
            read_only,
            encrypted,
            encrypted_backup,
            encrypted_key_dependencies,
            encrypted_runtime: encrypted_runtime.map(Mutex::new),
            encrypted_physical,
            recovery_ready: AtomicBool::new(read_only || !encrypted),
            state: RwLock::new(State {
                head,
                file_view,
                delta,
                freezes_total: 0,
                compactions_total: 0,
                range_checkpoints_total: 0,
                last_range_checkpoint: None,
                last_compaction_input_rows: 0,
                last_compaction_input_bytes: 0,
                last_compaction_output_rows: 0,
                last_compaction_output_bytes: 0,
                last_compaction_max_buffered_rows: 0,
                last_compaction_max_buffered_bytes: 0,
                last_compaction_elapsed_micros: 0,
                compaction_max_input_rows: 0,
                compaction_max_input_bytes: 0,
                compaction_max_buffered_rows: 0,
                compaction_max_buffered_bytes: 0,
                last_error_code: None,
                retired: Vec::new(),
                lease_skips_total: 0,
                quarantined_files_total: usize_to_u64(startup.quarantined_files)?,
                quarantined_bytes_total: startup.quarantined_bytes,
                purged_files_total: usize_to_u64(startup.purged_files)?,
                purged_bytes_total: startup.purged_bytes,
                orphan_reconciled_total: usize_to_u64(startup.orphan_reconciled)?,
                last_checkpoint_input_rows: 0,
                last_checkpoint_output_segments: 0,
                last_checkpoint_max_buffered_rows: 0,
                last_checkpoint_max_buffered_bytes: 0,
                last_checkpoint_encoded_bytes: 0,
                last_checkpoint_elapsed_micros: 0,
            }),
            maintenance: Mutex::new(()),
            prepared_gate: ExclusiveGate::default(),
            row_group_cache,
            column_codecs,
            delta_budget,
            metadata_memory,
            device_io: resources.device_io().clone(),
            point: Arc::new(PointReadCounters::default()),
            source_policy: source_policy::SourcePolicyCounters::default(),
            output_inventory_counters: Arc::new(lifecycle::OutputInventoryCounters::default()),
            output_capacity_counters: Arc::new(output_capacity::OutputCapacityCounters::default()),
            publication_fence: cognivium_common::publication::RecoveryFence::default(),
            publication_hooks: hooks,
        })
    }

    pub fn head(&self) -> Result<CommitSeq> {
        Ok(self.read_state()?.head)
    }

    fn require_writable(&self) -> Result<()> {
        self.require_writable_mode()?;
        self.require_recovery_ready()
    }

    fn require_writable_mode(&self) -> Result<()> {
        if self.read_only {
            return Err(StableError::new(
                "STORAGE_READ_ONLY",
                "read-only storage cannot publish or maintain files",
            ));
        }
        Ok(())
    }

    fn require_recovery_ready(&self) -> Result<()> {
        if !self.recovery_ready.load(Ordering::Acquire) {
            return Err(StableError {
                code: "STORAGE_RECOVERY_PENDING".into(),
                message: "encrypted Storage awaits verified WAL replay".into(),
                retryable: true,
            });
        }
        Ok(())
    }

    fn require_plaintext_maintenance(&self) -> Result<()> {
        if self.encrypted {
            return Err(encrypted_runtime::incomplete());
        }
        Ok(())
    }

    /// Replays a WAL-proven record only into the bounded in-memory delta of
    /// an immutable storage view. The caller must first prove the WAL receipt.
    pub fn replay_read_only_verified(
        &self,
        batch: &MutationBatch,
        receipt: CommitReceipt,
    ) -> Result<()> {
        if !self.read_only {
            return Err(StableError::new(
                "STORAGE_REPLAY_MODE",
                "memory-only replay requires read-only storage",
            ));
        }
        if receipt.commit_seq.0 == 0 || receipt.durable_lsn != receipt.commit_seq.0 {
            return Err(corrupt("memory-only replay receipt is not exact"));
        }
        let prepared = self.prepare_replay_candidate(batch)?;
        self.publish_replay_candidate(prepared, receipt)
    }

    /// Backup verification may replay a WAL-proven suffix into this owner's
    /// in-memory Delta, but must never acquire an encrypted file publisher.
    pub fn require_encrypted_read_only_replay(&self) -> Result<()> {
        if !self.encrypted
            || !self.read_only
            || self.encrypted_runtime.is_some()
            || !self.recovery_ready.load(Ordering::Acquire)
        {
            return Err(StableError::new(
                "STORAGE_REPLAY_MODE",
                "encrypted read-only replay owner is unavailable",
            ));
        }
        self.ensure_write_healthy()
    }

    /// Fail closed unless this is a healthy encrypted writer awaiting verified
    /// WAL replay; merely having an encrypted file view is insufficient.
    pub fn require_encrypted_writable_replay_pending(&self) -> Result<()> {
        if !self.encrypted
            || self.read_only
            || self.encrypted_runtime.is_none()
            || self.recovery_ready.load(Ordering::Acquire)
        {
            return Err(StableError::new(
                "STORAGE_REPLAY_MODE",
                "encrypted writable replay is not pending",
            ));
        }
        self.ensure_write_healthy()
    }

    /// The caller has independently authenticated and resolved this WAL
    /// commit. Replay never freezes files and must finish before new writes.
    pub fn replay_encrypted_writable_verified(
        &self,
        batch: &MutationBatch,
        receipt: CommitReceipt,
    ) -> Result<()> {
        self.require_encrypted_writable_replay_pending()?;
        if receipt.commit_seq.0 == 0 || receipt.durable_lsn != receipt.commit_seq.0 {
            return Err(corrupt("encrypted writable replay receipt is not exact"));
        }
        let prepared = self.prepare_replay_candidate(batch)?;
        self.publish_replay_candidate(prepared, receipt)
    }

    /// `wal_head` comes from the independently verified WAL recovery owner.
    pub fn finish_encrypted_writable_replay_verified(&self, wal_head: CommitSeq) -> Result<()> {
        if !self.encrypted || self.read_only || self.encrypted_runtime.is_none() {
            return Err(StableError::new(
                "STORAGE_REPLAY_MODE",
                "encrypted writable replay is unavailable",
            ));
        }
        let _maintenance = self.lock_maintenance()?;
        if self.recovery_ready.load(Ordering::Acquire) {
            return Err(StableError::new(
                "STORAGE_REPLAY_MODE",
                "encrypted writable replay already completed",
            ));
        }
        if self.read_state()?.head != wal_head {
            return Err(StableError::new(
                "COMMIT_SEQUENCE_GAP",
                "replayed Storage head differs from verified WAL head",
            ));
        }
        self.recovery_ready.store(true, Ordering::Release);
        Ok(())
    }

    pub fn backup_files(&self) -> Result<Vec<PathBuf>> {
        Ok(self.backup_view()?.files.files)
    }

    pub fn backup_view(&self) -> Result<StorageBackupLease<'_>> {
        let maintenance = self.lock_maintenance()?;
        self.require_recovery_ready()?;
        if self.encrypted {
            return Ok(StorageBackupLease {
                _maintenance: maintenance,
                files: self.encrypted_backup_files()?,
            });
        }
        let _io_context = cognivium_resource_governor::IoContext::bulk().enter()?;
        let files = manifest::active_files(
            &self.directory,
            &self.config,
            &self.row_group_cache,
            &self.column_codecs,
            &self.device_io,
        )?;
        Ok(StorageBackupLease {
            _maintenance: maintenance,
            files,
        })
    }

    /// Fully verifies every immutable file in one pinned active generation.
    /// This read-only scrub never publishes, repairs or reclaims storage.
    pub fn verify_active_files(&self) -> Result<()> {
        self.verify_active_files_inner(None)
    }

    /// Shares the caller's absolute deadline across the immutable file scan.
    /// Each underlying governed read is separately fenced by its operation.
    pub fn verify_active_files_with_deadline(&self, deadline: Deadline) -> Result<()> {
        self.verify_active_files_inner(Some(deadline))
    }

    fn verify_active_files_inner(&self, deadline: Option<Deadline>) -> Result<()> {
        deadline.map(Deadline::check).transpose()?;
        let _maintenance = self.lock_maintenance_raw()?;
        deadline.map(Deadline::check).transpose()?;
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let view = self.read_state()?.file_view.clone();
        for base in &view.bases {
            deadline.map(Deadline::check).transpose()?;
            base.verify()?;
            deadline.map(Deadline::check).transpose()?;
        }
        for run in &view.runs {
            deadline.map(Deadline::check).transpose()?;
            run.verify()?;
            deadline.map(Deadline::check).transpose()?;
        }
        deadline.map(Deadline::check).transpose()?;
        Ok(())
    }

    pub fn maintenance_snapshot(&self) -> Result<StorageMaintenanceSnapshot> {
        let _maintenance = self.lock_maintenance_raw()?;
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let (managed_bytes, encrypted_active_bytes) = if self.encrypted {
            let inventory = self.encrypted_backup_files()?;
            let usage = encrypted_manifest::files::usage::directory_usage(
                &self.directory,
                &self.config,
                &self.device_io,
                &self.metadata_memory,
                &inventory,
            )?;
            (usage.managed_bytes, Some(usage.active_bytes))
        } else if self.read_only
            && metadata_io::optional_symlink_metadata(
                &self.directory,
                &self.device_io,
                cognivium_resource_governor::IoContext::maintenance(),
            )?
            .is_none()
        {
            (0, None)
        } else {
            (
                lifecycle::managed_directory_bytes(
                    &self.directory,
                    &self.config,
                    &self.device_io,
                    &self.metadata_memory,
                )?,
                None,
            )
        };
        let state = self.read_state()?;
        let observed = self
            .encrypted_physical
            .as_ref()
            .map(|metrics| metrics.observed())
            .transpose()?;
        let mut levels = BTreeMap::<u8, (usize, usize)>::new();
        for (binding, run) in state
            .file_view
            .manifest
            .runs
            .iter()
            .zip(&state.file_view.runs)
        {
            let entry = levels.entry(binding.level).or_default();
            entry.0 = entry
                .0
                .checked_add(1)
                .ok_or_else(|| limit("run metric count overflow"))?;
            entry.1 = entry
                .1
                .checked_add(run.encoded_len())
                .ok_or_else(|| limit("run metric byte count overflow"))?;
        }
        let active_bytes = if let Some(bytes) = encrypted_active_bytes {
            bytes
        } else {
            lifecycle::active_bytes(&self.directory, &state.file_view.manifest, &self.device_io)?
        };
        let base_segments = state.file_view.manifest.bases.len();
        let base_rows = state
            .file_view
            .manifest
            .bases
            .iter()
            .try_fold(0u64, |total, base| {
                total
                    .checked_add(base.file.row_count)
                    .ok_or_else(|| limit("base metric row count overflow"))
            })?;
        let base_bytes = state
            .file_view
            .manifest
            .bases
            .iter()
            .try_fold(0u64, |total, base| {
                total
                    .checked_add(base.file.bytes)
                    .ok_or_else(|| limit("base metric byte count overflow"))
            })?;
        let base_min_segment_rows = state
            .file_view
            .manifest
            .bases
            .iter()
            .map(|base| base.file.row_count)
            .min()
            .unwrap_or(0);
        let base_max_segment_rows = state
            .file_view
            .manifest
            .bases
            .iter()
            .map(|base| base.file.row_count)
            .max()
            .unwrap_or(0);
        let base_min_segment_bytes = state
            .file_view
            .manifest
            .bases
            .iter()
            .map(|base| base.file.bytes)
            .min()
            .unwrap_or(0);
        let base_max_segment_bytes = state
            .file_view
            .manifest
            .bases
            .iter()
            .map(|base| base.file.bytes)
            .max()
            .unwrap_or(0);
        let row_group_cache = self.row_group_cache.usage()?;
        let filter_cache = self.row_group_cache.filter_usage()?;
        let mut filter = cognivium_storage_columnar::PointFilterUsage::default();
        let mut source_file_readers = 0usize;
        let mut source_memory_readers = 0usize;
        let mut source_other_readers = 0usize;
        let mut source_format_v2_readers = 0usize;
        let mut source_format_v3_readers = 0usize;
        let mut segment_full_opens = 0u64;
        let mut segment_deferred_opens = 0u64;
        let mut segment_full_verifications = 0u64;
        let mut segment_full_verification_failures = 0u64;
        let mut deferred_open_payload_pages = 0u64;
        let mut deferred_open_payload_bytes = 0u64;
        let mut deferred_open_coalesced_groups = 0u64;
        let mut deferred_open_legacy_groups = 0u64;
        let mut deferred_open_metadata_bytes = 0u64;
        let mut source_schema_summary_available_groups = 0u64;
        let mut source_schema_summary_unavailable_groups = 0u64;
        let mut source_schema_summary_retained_bytes = 0u64;
        let mut source_read_calls = 0u64;
        let mut source_read_bytes = 0u64;
        let mut source_read_errors = 0u64;
        let mut source_backend_calls = 0u64;
        let mut source_backend_interrupts = 0u64;
        let mut source_backend_short_progress = 0u64;
        let mut lazy_metadata_read_calls = 0u64;
        let mut lazy_metadata_read_bytes = 0u64;
        let mut lazy_point_batch_calls = 0u64;
        let mut lazy_point_batch_ids = 0u64;
        let mut lazy_point_batch_groups = 0u64;
        let mut lazy_payload_materializations = 0u64;
        let mut lazy_payload_read_pages = 0u64;
        let mut lazy_payload_read_extents = 0u64;
        let mut lazy_payload_extent_cache_hits = 0u64;
        let mut lazy_payload_read_bytes = 0u64;
        let mut lazy_payload_decoded_bytes = 0u64;
        let mut lazy_payload_available_bytes = 0u64;
        let mut lazy_payload_materialized_bytes = 0u64;
        let mut lazy_payload_errors = 0u64;
        let mut payload_codec = cognivium_storage_columnar::PayloadCodecUsage::default();
        for reader in state
            .file_view
            .bases
            .iter()
            .map(|reader| reader.as_ref())
            .chain(state.file_view.runs.iter().map(|run| run.reader()))
        {
            match reader.source_backend() {
                "file-positioned" => source_file_readers += 1,
                "memory" => source_memory_readers += 1,
                _ => source_other_readers += 1,
            }
            match reader.format_major() {
                2 => source_format_v2_readers += 1,
                3 => source_format_v3_readers += 1,
                _ => {}
            }
            let integrity = reader.integrity_usage();
            segment_full_opens = segment_full_opens.saturating_add(integrity.full_opens);
            segment_deferred_opens =
                segment_deferred_opens.saturating_add(integrity.deferred_opens);
            segment_full_verifications =
                segment_full_verifications.saturating_add(integrity.full_verifications);
            segment_full_verification_failures = segment_full_verification_failures
                .saturating_add(integrity.full_verification_failures);
            deferred_open_payload_pages =
                deferred_open_payload_pages.saturating_add(integrity.deferred_open_payload_pages);
            deferred_open_payload_bytes =
                deferred_open_payload_bytes.saturating_add(integrity.deferred_open_payload_bytes);
            deferred_open_coalesced_groups = deferred_open_coalesced_groups
                .saturating_add(integrity.deferred_open_coalesced_groups);
            deferred_open_legacy_groups =
                deferred_open_legacy_groups.saturating_add(integrity.deferred_open_legacy_groups);
            deferred_open_metadata_bytes =
                deferred_open_metadata_bytes.saturating_add(integrity.deferred_open_metadata_bytes);
            source_schema_summary_available_groups = source_schema_summary_available_groups
                .saturating_add(integrity.source_schema_summary_available_groups);
            source_schema_summary_unavailable_groups = source_schema_summary_unavailable_groups
                .saturating_add(integrity.source_schema_summary_unavailable_groups);
            source_schema_summary_retained_bytes = source_schema_summary_retained_bytes
                .saturating_add(integrity.source_schema_summary_retained_bytes);
            let usage = reader.source_usage();
            filter.accumulate(reader.point_filter_usage());
            source_read_calls = source_read_calls.saturating_add(usage.read_calls);
            source_read_bytes = source_read_bytes.saturating_add(usage.read_bytes);
            source_read_errors = source_read_errors.saturating_add(usage.read_errors);
            source_backend_calls = source_backend_calls.saturating_add(usage.backend_calls);
            source_backend_interrupts =
                source_backend_interrupts.saturating_add(usage.backend_interrupts);
            source_backend_short_progress =
                source_backend_short_progress.saturating_add(usage.backend_short_progress);
            let lazy = reader.lazy_usage();
            lazy_metadata_read_calls =
                lazy_metadata_read_calls.saturating_add(lazy.metadata_read_calls);
            lazy_metadata_read_bytes =
                lazy_metadata_read_bytes.saturating_add(lazy.metadata_read_bytes);
            lazy_point_batch_calls = lazy_point_batch_calls.saturating_add(lazy.point_batch_calls);
            lazy_point_batch_ids = lazy_point_batch_ids.saturating_add(lazy.point_batch_ids);
            lazy_point_batch_groups =
                lazy_point_batch_groups.saturating_add(lazy.point_batch_groups);
            lazy_payload_materializations =
                lazy_payload_materializations.saturating_add(lazy.payload_materializations);
            lazy_payload_read_pages =
                lazy_payload_read_pages.saturating_add(lazy.payload_read_pages);
            lazy_payload_read_extents =
                lazy_payload_read_extents.saturating_add(lazy.payload_read_extents);
            lazy_payload_extent_cache_hits =
                lazy_payload_extent_cache_hits.saturating_add(lazy.payload_extent_cache_hits);
            lazy_payload_read_bytes =
                lazy_payload_read_bytes.saturating_add(lazy.payload_read_bytes);
            lazy_payload_decoded_bytes =
                lazy_payload_decoded_bytes.saturating_add(lazy.payload_decoded_bytes);
            lazy_payload_available_bytes =
                lazy_payload_available_bytes.saturating_add(lazy.payload_available_bytes);
            lazy_payload_materialized_bytes =
                lazy_payload_materialized_bytes.saturating_add(lazy.payload_materialized_bytes);
            lazy_payload_errors = lazy_payload_errors.saturating_add(lazy.payload_errors);
            payload_codec.saturating_merge(reader.payload_codec_usage());
        }
        let physical_amplification_millis = if active_bytes == 0 {
            0
        } else {
            managed_bytes
                .checked_mul(1_000)
                .and_then(|bytes| bytes.checked_div(active_bytes))
                .unwrap_or(u64::MAX)
        };
        let retained = self.delta_budget.usage();
        let output_inventory = self.output_inventory_counters.snapshot();
        let output_capacity = self.output_capacity_counters.snapshot();
        Ok(StorageMaintenanceSnapshot {
            publication: self.publication_status(),
            filter,
            filter_cache,
            range_sources: self
                .source_policy
                .snapshot(state.file_view.range_sources, &self.config),
            logical_head: state.head,
            base_watermark: state.file_view.manifest.base_watermark,
            durable_delta_watermark: state.file_view.manifest.durable_delta_watermark,
            range_watermark_bands: state.file_view.coverage.bands().len(),
            maximum_range_watermark: state.file_view.coverage.maximum(),
            range_checkpoints_total: state.range_checkpoints_total,
            last_range_checkpoint: state.last_range_checkpoint.clone(),
            memtable_rows: state.delta.len(),
            memtable_bytes: state.delta.logical_bytes(),
            memtable_retained_bytes: retained.used,
            memtable_retained_peak_bytes: retained.peak,
            memtable_retained_limit_bytes: retained.limit,
            metadata_scan_memory: self.metadata_memory.usage(),
            metadata_scan_memory_rejections: self.metadata_memory.rejections(),
            output_inventory_scans_total: output_inventory.scans,
            output_inventory_admissions_total: output_inventory.admissions,
            output_inventory_reused_admissions_total: output_inventory.reused_admissions,
            output_capacity_manifest_admissions_total: output_capacity.manifest_admissions,
            output_capacity_file_admissions_total: output_capacity.file_admissions,
            output_capacity_rejections_total: output_capacity.rejections,
            output_capacity_last_file_required_bytes: output_capacity.last_file_required_bytes,
            output_capacity_max_file_required_bytes: output_capacity.max_file_required_bytes,
            prepared_write_pending: self.prepared_gate.is_held(),
            base_segments,
            base_rows,
            base_bytes,
            base_min_segment_rows,
            base_max_segment_rows,
            base_average_segment_rows: base_rows
                .checked_div(usize_to_u64(base_segments)?)
                .unwrap_or(0),
            base_min_segment_bytes,
            base_max_segment_bytes,
            base_average_segment_bytes: base_bytes
                .checked_div(usize_to_u64(base_segments)?)
                .unwrap_or(0),
            point_gets_total: self.point.gets.load(Ordering::Relaxed),
            point_base_readers_touched_total: self.point.bases.load(Ordering::Relaxed),
            point_run_readers_touched_total: self.point.runs.load(Ordering::Relaxed),
            point_delta_hits_total: self.point.delta_hits.load(Ordering::Relaxed),
            point_future_runs_pruned_total: self.point.future_runs_pruned.load(Ordering::Relaxed),
            point_range_runs_pruned_total: self.point.range_runs_pruned.load(Ordering::Relaxed),
            point_checkpoint_runs_pruned_total: self
                .point
                .checkpoint_runs_pruned
                .load(Ordering::Relaxed),
            point_batch_requests_total: self.point.batch_requests.load(Ordering::Relaxed),
            point_batch_input_ids_total: self.point.batch_input_ids.load(Ordering::Relaxed),
            point_batch_unique_ids_total: self.point.batch_unique_ids.load(Ordering::Relaxed),
            point_batch_deduplicated_ids_total: self
                .point
                .batch_deduplicated_ids
                .load(Ordering::Relaxed),
            point_batch_rejections_total: self.point.batch_rejections.load(Ordering::Relaxed),
            point_batch_result_materialized_bytes_total: self
                .point
                .batch_result_materialized_bytes
                .load(Ordering::Relaxed),
            last_checkpoint_input_rows: state.last_checkpoint_input_rows,
            last_checkpoint_output_segments: state.last_checkpoint_output_segments,
            last_checkpoint_max_buffered_rows: state.last_checkpoint_max_buffered_rows,
            last_checkpoint_max_buffered_bytes: state.last_checkpoint_max_buffered_bytes,
            last_checkpoint_encoded_bytes: state.last_checkpoint_encoded_bytes,
            last_checkpoint_elapsed_micros: state.last_checkpoint_elapsed_micros,
            row_group_cache_registered_segments: row_group_cache.registered_segments,
            row_group_cache_registered_groups: row_group_cache.registered_groups,
            row_group_cache_registered_estimated_bytes: row_group_cache.registered_estimated_bytes,
            row_group_cache_groups: row_group_cache.groups,
            row_group_cache_estimated_bytes: row_group_cache.estimated_bytes,
            row_group_cache_pinned_groups: row_group_cache.pinned_groups,
            row_group_cache_authority_metadata_entries: row_group_cache.authority_metadata_entries,
            row_group_cache_authority_metadata_bytes: row_group_cache.authority_metadata_bytes,
            row_group_cache_authority_metadata_pinned_entries: row_group_cache
                .authority_metadata_pinned_entries,
            row_group_cache_authority_metadata_hits: row_group_cache.authority_metadata_hits,
            row_group_cache_authority_metadata_misses: row_group_cache.authority_metadata_misses,
            row_group_cache_authority_metadata_insertions: row_group_cache
                .authority_metadata_insertions,
            row_group_cache_authority_metadata_evictions: row_group_cache
                .authority_metadata_evictions,
            row_group_cache_authority_metadata_oversized_bypasses: row_group_cache
                .authority_metadata_oversized_bypasses,
            row_group_cache_authority_metadata_capacity_bypasses: row_group_cache
                .authority_metadata_capacity_bypasses,
            row_group_cache_authority_metadata_duplicate_loads: row_group_cache
                .authority_metadata_duplicate_loads,
            row_group_cache_authority_metadata_pinned_eviction_skips: row_group_cache
                .authority_metadata_pinned_eviction_skips,
            row_group_cache_authority_metadata_resident_loads: row_group_cache
                .authority_metadata_resident_loads,
            row_group_cache_authority_metadata_transient_loads: row_group_cache
                .authority_metadata_transient_loads,
            row_group_cache_authority_metadata_loader_failures: row_group_cache
                .authority_metadata_loader_failures,
            row_group_cache_authority_metadata_memory_rejections: row_group_cache
                .authority_metadata_memory_rejections,
            row_group_cache_hits: row_group_cache.hits,
            row_group_cache_misses: row_group_cache.misses,
            row_group_cache_insertions: row_group_cache.insertions,
            row_group_cache_evictions: row_group_cache.evictions,
            row_group_cache_oversized_bypasses: row_group_cache.oversized_bypasses,
            row_group_cache_capacity_bypasses: row_group_cache.capacity_bypasses,
            row_group_cache_duplicate_decodes: row_group_cache.duplicate_decodes,
            row_group_cache_pinned_eviction_skips: row_group_cache.pinned_eviction_skips,
            row_group_cache_resident_loads: row_group_cache.resident_loads,
            row_group_cache_transient_loads: row_group_cache.transient_loads,
            row_group_cache_loader_failures: row_group_cache.loader_failures,
            row_group_cache_memory_rejections: row_group_cache.memory_rejections,
            row_group_cache_resident_memory_used_bytes: row_group_cache.resident_memory_used_bytes,
            row_group_cache_resident_memory_peak_bytes: row_group_cache.resident_memory_peak_bytes,
            row_group_cache_resident_memory_limit_bytes: row_group_cache
                .resident_memory_limit_bytes,
            row_group_cache_transient_memory_used_bytes: row_group_cache
                .transient_memory_used_bytes,
            row_group_cache_transient_memory_peak_bytes: row_group_cache
                .transient_memory_peak_bytes,
            row_group_cache_transient_memory_limit_bytes: row_group_cache
                .transient_memory_limit_bytes,
            source_buffer_memory: row_group_cache.source_buffer_memory,
            source_buffer_memory_rejections: row_group_cache.source_buffer_memory_rejections,
            lazy_extent_memory: row_group_cache.lazy_extent_memory,
            lazy_extent_memory_rejections: row_group_cache.lazy_extent_memory_rejections,
            lazy_decode_memory: row_group_cache.lazy_decode_memory,
            lazy_decode_memory_rejections: row_group_cache.lazy_decode_memory_rejections,
            encode_buffered_memory: row_group_cache.encode_buffered_memory,
            encode_buffered_memory_rejections: row_group_cache.encode_buffered_memory_rejections,
            encode_scratch_memory: row_group_cache.encode_scratch_memory,
            encode_scratch_memory_rejections: row_group_cache.encode_scratch_memory_rejections,
            source_file_readers,
            source_memory_readers,
            source_other_readers,
            source_format_v2_readers,
            source_format_v3_readers,
            segment_full_opens,
            segment_deferred_opens,
            segment_full_verifications,
            segment_full_verification_failures,
            deferred_open_payload_pages,
            deferred_open_payload_bytes,
            deferred_open_coalesced_groups,
            deferred_open_legacy_groups,
            deferred_open_metadata_bytes,
            source_schema_summary_available_groups,
            source_schema_summary_unavailable_groups,
            source_schema_summary_retained_bytes,
            source_read_calls,
            source_read_bytes,
            source_read_errors,
            source_backend_calls,
            source_backend_interrupts,
            source_backend_short_progress,
            lazy_metadata_read_calls,
            lazy_metadata_read_bytes,
            lazy_point_batch_calls,
            lazy_point_batch_ids,
            lazy_point_batch_groups,
            lazy_payload_materializations,
            lazy_payload_read_pages,
            lazy_payload_read_extents,
            lazy_payload_extent_cache_hits,
            lazy_payload_read_bytes,
            lazy_payload_decoded_bytes,
            lazy_payload_available_bytes,
            lazy_payload_materialized_bytes,
            lazy_payload_errors,
            payload_codec,
            levels: levels
                .into_iter()
                .map(|(level, (runs, bytes))| RunLevelMetrics { level, runs, bytes })
                .collect(),
            freezes_total: state.freezes_total,
            compactions_total: state.compactions_total,
            last_compaction_input_rows: state.last_compaction_input_rows,
            last_compaction_input_bytes: state.last_compaction_input_bytes,
            last_compaction_output_rows: state.last_compaction_output_rows,
            last_compaction_output_bytes: state.last_compaction_output_bytes,
            last_compaction_max_buffered_rows: state.last_compaction_max_buffered_rows,
            last_compaction_max_buffered_bytes: state.last_compaction_max_buffered_bytes,
            last_compaction_elapsed_micros: state.last_compaction_elapsed_micros,
            compaction_max_input_rows: state.compaction_max_input_rows,
            compaction_max_input_bytes: state.compaction_max_input_bytes,
            compaction_max_buffered_rows: state.compaction_max_buffered_rows,
            compaction_max_buffered_bytes: state.compaction_max_buffered_bytes,
            last_error_code: state.last_error_code.clone(),
            retired_pending: observed
                .map_or_else(|| state.retired.len(), |facts| facts.retired_pending),
            lease_skips_total: observed
                .map_or(state.lease_skips_total, |facts| facts.lease_skips_total),
            quarantined_files_total: observed.map_or(state.quarantined_files_total, |facts| {
                facts.quarantined_files_total
            }),
            quarantined_bytes_total: observed.map_or(state.quarantined_bytes_total, |facts| {
                facts.quarantined_bytes_total
            }),
            purged_files_total: observed
                .map_or(state.purged_files_total, |facts| facts.purged_files_total),
            purged_bytes_total: observed
                .map_or(state.purged_bytes_total, |facts| facts.purged_bytes_total),
            orphan_reconciled_total: state.orphan_reconciled_total,
            active_bytes,
            managed_bytes,
            physical_amplification_millis,
        })
    }

    pub fn flush_delta(&self) -> Result<bool> {
        self.require_writable()?;
        let _maintenance = self.lock_maintenance()?;
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let flushed = self.freeze_locked()?;
        if !self.encrypted {
            self.compact_until_stable_locked()?;
        }
        Ok(flushed)
    }

    pub fn compact_delta(&self) -> Result<usize> {
        self.require_writable()?;
        if !self.encrypted {
            self.require_plaintext_maintenance()?;
        }
        let _maintenance = self.lock_maintenance()?;
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        if self.encrypted {
            self.compact_encrypted_locked()
        } else {
            self.compact_until_stable_locked()
        }
    }

    pub fn reclaim_storage(&self) -> Result<StorageReclaimReport> {
        self.require_writable()?;
        if !self.encrypted {
            self.require_plaintext_maintenance()?;
        }
        let _maintenance = self.lock_maintenance()?;
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        if self.encrypted {
            self.reclaim_encrypted_locked()
        } else {
            self.reclaim_locked()
        }
    }

    pub(crate) fn read_state(&self) -> Result<RwLockReadGuard<'_, State>> {
        self.state
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage read lock poisoned"))
    }

    pub(crate) fn lock_maintenance(&self) -> Result<MutexGuard<'_, ()>> {
        self.ensure_write_healthy()?;
        let guard = self.lock_maintenance_raw()?;
        self.ensure_write_healthy()?;
        if self.prepared_gate.is_held() {
            return Err(transaction::pending());
        }
        Ok(guard)
    }

    fn lock_maintenance_raw(&self) -> Result<MutexGuard<'_, ()>> {
        if self.encrypted {
            return self
                .maintenance
                .try_lock()
                .map_err(transaction::maintenance_lock_error);
        }
        self.maintenance
            .lock()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage maintenance lock poisoned"))
    }

    fn validate_batch(&self, batch: &MutationBatch) -> Result<()> {
        if batch.mutations.len() > self.config.max_batch_rows {
            return Err(limit("mutation batch exceeds row limit"));
        }
        let mut ids = BTreeSet::new();
        let mut bytes = 0usize;
        for mutation in &batch.mutations {
            bytes = bytes
                .checked_add(mutation.resource_id.as_str().len())
                .and_then(|value| value.checked_add(mutation.type_url.len()))
                .and_then(|value| value.checked_add(mutation.payload.len()))
                .and_then(|value| value.checked_add(32))
                .ok_or_else(|| limit("mutation batch byte count overflow"))?;
            self.config.columnar.validate_row(&PhysicalRow {
                resource_id: mutation.resource_id.clone(),
                commit_seq: CommitSeq(0),
                type_url: mutation.type_url.clone(),
                schema_version: mutation.schema_version,
                operation: to_row_operation(mutation.operation),
                payload: mutation.payload.clone(),
            })?;
            if !ids.insert(mutation.resource_id.clone()) {
                return Err(StableError::new(
                    "INVALID_MUTATION",
                    "mutation batch contains duplicate resource IDs",
                ));
            }
        }
        if bytes > self.config.max_batch_bytes {
            return Err(limit("mutation batch exceeds byte limit"));
        }
        Ok(())
    }
}

impl StorageEngine for LocalStorage {
    fn snapshot(&self, seq: CommitSeq) -> Result<Box<dyn SnapshotReader>> {
        let state = self.read_state()?;
        if seq > state.head {
            return Err(StableError::new(
                "SNAPSHOT_TOO_NEW",
                "snapshot is newer than storage head",
            ));
        }
        Ok(Box::new(LocalSnapshot {
            seq,
            files: state.file_view.clone(),
            delta: state.delta.snapshot(),
            point: self.point.clone(),
            max_point_batch_rows: self.config.max_point_batch_rows,
            max_point_batch_materialized_bytes: self.config.max_point_batch_materialized_bytes,
            max_range_page_rows: self.config.max_range_page_rows,
            max_range_page_materialized_bytes: self.config.max_range_page_materialized_bytes,
        }))
    }

    fn prepare(&self, batch: &MutationBatch) -> Result<Box<dyn PreparedWrite>> {
        self.require_writable()?;
        self.prepare_candidate(batch)
    }

    fn publish(&self, write: Box<dyn PreparedWrite>, receipt: CommitReceipt) -> Result<()> {
        self.require_writable()?;
        self.publish_candidate(write, receipt)
    }

    fn checkpoint(&self, target: CommitSeq) -> Result<Checkpoint> {
        self.require_writable()?;
        self.require_plaintext_maintenance()?;
        let _maintenance = self.lock_maintenance()?;
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let checkpoint = self.checkpoint_locked(target)?;
        self.best_effort_reclaim_locked();
        Ok(checkpoint)
    }

    fn checkpoint_range(
        &self,
        range: &CheckpointRange,
        target: CommitSeq,
    ) -> Result<RangeCheckpoint> {
        self.require_writable()?;
        self.require_plaintext_maintenance()?;
        self.checkpoint_range_impl(range, target)
    }
}

pub(crate) fn to_row_operation(operation: MutationOperation) -> RowOperation {
    match operation {
        MutationOperation::Put => RowOperation::Put,
        MutationOperation::Delete => RowOperation::Delete,
    }
}

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_CORRUPT", message)
}

pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_LIMIT", message)
}

pub(crate) fn usize_to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("storage count exceeds u64"))
}

#[cfg(test)]
mod read_only_tests;
#[cfg(test)]
mod test_load_admission;
#[cfg(test)]
mod tests;
