#![forbid(unsafe_code)]

mod checkpoint;
mod checkpoint_writer;
mod config;
mod file_source;
mod history;
mod lifecycle;
mod maintenance;
mod manifest;
mod publisher;
mod run_writer;
mod snapshot;

#[cfg(test)]
mod point_bench;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard};

use cognivium_common::{Result, SharedMemoryBudget, StableError};
use cognivium_storage_api::{
    Checkpoint, CommitReceipt, MutationBatch, MutationOperation, PreparedWrite, SnapshotReader,
    StorageEngine,
};
use cognivium_storage_columnar::{PhysicalRow, RowGroupCachePool, RowOperation, SegmentReader};
use cognivium_storage_delta::{DeltaMemTable, ImmutableRun};
use cognivium_types::CommitSeq;
use serde::Serialize;

pub use config::LocalStorageConfig;
use manifest::Manifest;
use snapshot::LocalSnapshot;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RunLevelMetrics {
    pub level: u8,
    pub runs: usize,
    pub bytes: usize,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct StorageMaintenanceSnapshot {
    pub logical_head: CommitSeq,
    pub base_watermark: CommitSeq,
    pub durable_delta_watermark: CommitSeq,
    pub memtable_rows: usize,
    pub memtable_bytes: usize,
    pub memtable_retained_bytes: usize,
    pub memtable_retained_peak_bytes: usize,
    pub memtable_retained_limit_bytes: usize,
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
    pub row_group_cache_hits: u64,
    pub row_group_cache_misses: u64,
    pub row_group_cache_insertions: u64,
    pub row_group_cache_evictions: u64,
    pub row_group_cache_oversized_bypasses: u64,
    pub row_group_cache_capacity_bypasses: u64,
    pub row_group_cache_duplicate_decodes: u64,
    pub row_group_cache_pinned_eviction_skips: u64,
    pub source_file_readers: usize,
    pub source_memory_readers: usize,
    pub source_other_readers: usize,
    pub source_format_v2_readers: usize,
    pub source_format_v3_readers: usize,
    pub source_read_calls: u64,
    pub source_read_bytes: u64,
    pub source_read_errors: u64,
    pub lazy_metadata_read_calls: u64,
    pub lazy_metadata_read_bytes: u64,
    pub lazy_payload_materializations: u64,
    pub lazy_payload_read_pages: u64,
    pub lazy_payload_read_extents: u64,
    pub lazy_payload_extent_cache_hits: u64,
    pub lazy_payload_read_bytes: u64,
    pub lazy_payload_decoded_bytes: u64,
    pub lazy_payload_available_bytes: u64,
    pub lazy_payload_materialized_bytes: u64,
    pub lazy_payload_errors: u64,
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

#[derive(Debug)]
pub struct StorageBackupLease<'a> {
    _maintenance: MutexGuard<'a, ()>,
    files: Vec<PathBuf>,
}

impl StorageBackupLease<'_> {
    pub fn files(&self) -> &[PathBuf] {
        &self.files
    }
}

#[derive(Debug)]
pub(crate) struct State {
    head: CommitSeq,
    manifest: Manifest,
    bases: Vec<Arc<SegmentReader>>,
    runs: Vec<Arc<ImmutableRun>>,
    delta: DeltaMemTable,
    freezes_total: u64,
    compactions_total: u64,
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
    state: RwLock<State>,
    maintenance: Mutex<()>,
    row_group_cache: RowGroupCachePool,
    delta_budget: SharedMemoryBudget,
    point_gets_total: Arc<AtomicU64>,
    point_base_readers_touched_total: Arc<AtomicU64>,
}

impl LocalStorage {
    pub fn open(database_dir: &Path) -> Result<Self> {
        Self::open_with_config(database_dir, LocalStorageConfig::default())
    }

    pub fn open_with_config(database_dir: &Path, config: LocalStorageConfig) -> Result<Self> {
        config.validate()?;
        let directory = database_dir.join("base");
        fs::create_dir_all(&directory).map_err(manifest::io_error)?;
        let directory_metadata = fs::symlink_metadata(&directory).map_err(manifest::io_error)?;
        if !directory_metadata.file_type().is_dir() {
            return Err(corrupt("storage base path is not a directory"));
        }
        let row_group_cache = RowGroupCachePool::from_limits(&config.columnar)?;
        let opened = manifest::open(&directory, &config, &row_group_cache)?;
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
        let startup = lifecycle::reconcile_startup(&directory, &manifest, &config)?;
        let head = manifest.durable_delta_watermark;
        let delta_budget = SharedMemoryBudget::new(config.memtable_retained_hard_bytes);
        let delta = DeltaMemTable::with_budget(config.delta_limits(), delta_budget.clone())?;
        Ok(Self {
            directory,
            config,
            state: RwLock::new(State {
                head,
                manifest,
                bases,
                runs,
                delta,
                freezes_total: 0,
                compactions_total: 0,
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
            row_group_cache,
            delta_budget,
            point_gets_total: Arc::new(AtomicU64::new(0)),
            point_base_readers_touched_total: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn head(&self) -> Result<CommitSeq> {
        Ok(self.read_state()?.head)
    }

    pub fn backup_files(&self) -> Result<Vec<PathBuf>> {
        Ok(self.backup_view()?.files)
    }

    pub fn backup_view(&self) -> Result<StorageBackupLease<'_>> {
        let maintenance = self.lock_maintenance()?;
        let files = manifest::active_files(&self.directory, &self.config, &self.row_group_cache)?;
        Ok(StorageBackupLease {
            _maintenance: maintenance,
            files,
        })
    }

    pub fn maintenance_snapshot(&self) -> Result<StorageMaintenanceSnapshot> {
        let _maintenance = self.lock_maintenance()?;
        let managed_bytes = lifecycle::managed_directory_bytes(&self.directory, &self.config)?;
        let state = self.read_state()?;
        let mut levels = BTreeMap::<u8, (usize, usize)>::new();
        for (binding, run) in state.manifest.runs.iter().zip(&state.runs) {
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
        let active_bytes = lifecycle::active_bytes(&self.directory, &state.manifest)?;
        let base_segments = state.manifest.bases.len();
        let base_rows = state.manifest.bases.iter().try_fold(0u64, |total, base| {
            total
                .checked_add(base.file.row_count)
                .ok_or_else(|| limit("base metric row count overflow"))
        })?;
        let base_bytes = state.manifest.bases.iter().try_fold(0u64, |total, base| {
            total
                .checked_add(base.file.bytes)
                .ok_or_else(|| limit("base metric byte count overflow"))
        })?;
        let base_min_segment_rows = state
            .manifest
            .bases
            .iter()
            .map(|base| base.file.row_count)
            .min()
            .unwrap_or(0);
        let base_max_segment_rows = state
            .manifest
            .bases
            .iter()
            .map(|base| base.file.row_count)
            .max()
            .unwrap_or(0);
        let base_min_segment_bytes = state
            .manifest
            .bases
            .iter()
            .map(|base| base.file.bytes)
            .min()
            .unwrap_or(0);
        let base_max_segment_bytes = state
            .manifest
            .bases
            .iter()
            .map(|base| base.file.bytes)
            .max()
            .unwrap_or(0);
        let row_group_cache = self.row_group_cache.usage()?;
        let mut source_file_readers = 0usize;
        let mut source_memory_readers = 0usize;
        let mut source_other_readers = 0usize;
        let mut source_format_v2_readers = 0usize;
        let mut source_format_v3_readers = 0usize;
        let mut source_read_calls = 0u64;
        let mut source_read_bytes = 0u64;
        let mut source_read_errors = 0u64;
        let mut lazy_metadata_read_calls = 0u64;
        let mut lazy_metadata_read_bytes = 0u64;
        let mut lazy_payload_materializations = 0u64;
        let mut lazy_payload_read_pages = 0u64;
        let mut lazy_payload_read_extents = 0u64;
        let mut lazy_payload_extent_cache_hits = 0u64;
        let mut lazy_payload_read_bytes = 0u64;
        let mut lazy_payload_decoded_bytes = 0u64;
        let mut lazy_payload_available_bytes = 0u64;
        let mut lazy_payload_materialized_bytes = 0u64;
        let mut lazy_payload_errors = 0u64;
        for reader in state
            .bases
            .iter()
            .map(|reader| reader.as_ref())
            .chain(state.runs.iter().map(|run| run.reader()))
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
            let usage = reader.source_usage();
            source_read_calls = source_read_calls.saturating_add(usage.read_calls);
            source_read_bytes = source_read_bytes.saturating_add(usage.read_bytes);
            source_read_errors = source_read_errors.saturating_add(usage.read_errors);
            let lazy = reader.lazy_usage();
            lazy_metadata_read_calls =
                lazy_metadata_read_calls.saturating_add(lazy.metadata_read_calls);
            lazy_metadata_read_bytes =
                lazy_metadata_read_bytes.saturating_add(lazy.metadata_read_bytes);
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
        Ok(StorageMaintenanceSnapshot {
            logical_head: state.head,
            base_watermark: state.manifest.base_watermark,
            durable_delta_watermark: state.manifest.durable_delta_watermark,
            memtable_rows: state.delta.len(),
            memtable_bytes: state.delta.logical_bytes(),
            memtable_retained_bytes: retained.used,
            memtable_retained_peak_bytes: retained.peak,
            memtable_retained_limit_bytes: retained.limit,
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
            point_gets_total: self.point_gets_total.load(Ordering::Relaxed),
            point_base_readers_touched_total: self
                .point_base_readers_touched_total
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
            row_group_cache_hits: row_group_cache.hits,
            row_group_cache_misses: row_group_cache.misses,
            row_group_cache_insertions: row_group_cache.insertions,
            row_group_cache_evictions: row_group_cache.evictions,
            row_group_cache_oversized_bypasses: row_group_cache.oversized_bypasses,
            row_group_cache_capacity_bypasses: row_group_cache.capacity_bypasses,
            row_group_cache_duplicate_decodes: row_group_cache.duplicate_decodes,
            row_group_cache_pinned_eviction_skips: row_group_cache.pinned_eviction_skips,
            source_file_readers,
            source_memory_readers,
            source_other_readers,
            source_format_v2_readers,
            source_format_v3_readers,
            source_read_calls,
            source_read_bytes,
            source_read_errors,
            lazy_metadata_read_calls,
            lazy_metadata_read_bytes,
            lazy_payload_materializations,
            lazy_payload_read_pages,
            lazy_payload_read_extents,
            lazy_payload_extent_cache_hits,
            lazy_payload_read_bytes,
            lazy_payload_decoded_bytes,
            lazy_payload_available_bytes,
            lazy_payload_materialized_bytes,
            lazy_payload_errors,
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
            retired_pending: state.retired.len(),
            lease_skips_total: state.lease_skips_total,
            quarantined_files_total: state.quarantined_files_total,
            quarantined_bytes_total: state.quarantined_bytes_total,
            purged_files_total: state.purged_files_total,
            purged_bytes_total: state.purged_bytes_total,
            orphan_reconciled_total: state.orphan_reconciled_total,
            active_bytes,
            managed_bytes,
            physical_amplification_millis,
        })
    }

    pub fn flush_delta(&self) -> Result<bool> {
        let _maintenance = self.lock_maintenance()?;
        let flushed = self.freeze_locked()?;
        self.compact_until_stable_locked()?;
        Ok(flushed)
    }

    pub fn compact_delta(&self) -> Result<usize> {
        let _maintenance = self.lock_maintenance()?;
        self.compact_until_stable_locked()
    }

    pub fn reclaim_storage(&self) -> Result<StorageReclaimReport> {
        let _maintenance = self.lock_maintenance()?;
        self.reclaim_locked()
    }

    pub(crate) fn read_state(&self) -> Result<RwLockReadGuard<'_, State>> {
        self.state
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage read lock poisoned"))
    }

    pub(crate) fn lock_maintenance(&self) -> Result<MutexGuard<'_, ()>> {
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

#[derive(Debug, Clone)]
struct Prepared {
    batch: MutationBatch,
}

impl PreparedWrite for Prepared {
    fn mutation_count(&self) -> usize {
        self.batch.mutations.len()
    }

    fn mutations(&self) -> &MutationBatch {
        &self.batch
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
            bases: state.bases.clone(),
            runs: state.runs.clone(),
            delta: state.delta.snapshot(),
            point_gets_total: self.point_gets_total.clone(),
            point_base_readers_touched_total: self.point_base_readers_touched_total.clone(),
        }))
    }

    fn prepare(&self, batch: &MutationBatch) -> Result<Box<dyn PreparedWrite>> {
        self.validate_batch(batch)?;
        Ok(Box::new(Prepared {
            batch: batch.clone(),
        }))
    }

    fn publish(&self, write: Box<dyn PreparedWrite>, receipt: CommitReceipt) -> Result<()> {
        self.validate_batch(write.mutations())?;
        if write.mutation_count() != write.mutations().mutations.len() {
            return Err(StableError::new(
                "INVALID_PREPARED_WRITE",
                "prepared write or durable receipt is inconsistent",
            ));
        }
        let rows = write
            .mutations()
            .mutations
            .iter()
            .map(|mutation| PhysicalRow {
                resource_id: mutation.resource_id.clone(),
                commit_seq: receipt.commit_seq,
                type_url: mutation.type_url.clone(),
                schema_version: mutation.schema_version,
                operation: to_row_operation(mutation.operation),
                payload: mutation.payload.clone(),
            })
            .collect::<Vec<_>>();
        let _maintenance = self.lock_maintenance()?;
        let mut attempted_recovery = false;
        loop {
            let mut state = self
                .state
                .write()
                .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
            let expected = state
                .head
                .0
                .checked_add(1)
                .ok_or_else(|| limit("storage commit sequence exhausted"))?;
            if receipt.commit_seq != CommitSeq(expected) {
                return Err(StableError::new(
                    "COMMIT_SEQUENCE_GAP",
                    "storage publish sequence is not contiguous",
                ));
            }
            match state.delta.apply(&rows) {
                Ok(()) => {
                    state.head = receipt.commit_seq;
                    let should_freeze = state.delta.len() >= self.config.freeze_rows
                        || state.delta.logical_bytes() >= self.config.freeze_bytes;
                    drop(state);
                    if should_freeze
                        && let Err(error) = self
                            .freeze_locked()
                            .and_then(|_| self.compact_until_stable_locked().map(|_| ()))
                    {
                        self.record_maintenance_error(&error)?;
                    }
                    return Ok(());
                }
                Err(error) if error.code == "STORAGE_BACKPRESSURE" && !attempted_recovery => {
                    drop(state);
                    attempted_recovery = true;
                    self.compact_until_stable_locked()?;
                    if !self.freeze_locked()? {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn checkpoint(&self, target: CommitSeq) -> Result<Checkpoint> {
        let _maintenance = self.lock_maintenance()?;
        let checkpoint = self.checkpoint_locked(target)?;
        self.best_effort_reclaim_locked();
        Ok(checkpoint)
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
mod tests;
