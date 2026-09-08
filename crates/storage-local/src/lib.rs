#![forbid(unsafe_code)]

mod checkpoint;
mod config;
mod maintenance;
mod manifest;
mod publisher;
mod snapshot;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard};

use cognivium_common::{Result, StableError};
use cognivium_storage_api::{
    Checkpoint, CommitReceipt, MutationBatch, MutationOperation, PreparedWrite, SnapshotReader,
    StorageEngine,
};
use cognivium_storage_columnar::{PhysicalRow, RowOperation, SegmentReader};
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
    pub levels: Vec<RunLevelMetrics>,
    pub freezes_total: u64,
    pub compactions_total: u64,
    pub last_error_code: Option<String>,
}

#[derive(Debug)]
pub(crate) struct State {
    head: CommitSeq,
    manifest: Manifest,
    base: Option<Arc<SegmentReader>>,
    runs: Vec<Arc<ImmutableRun>>,
    delta: DeltaMemTable,
    freezes_total: u64,
    compactions_total: u64,
    last_error_code: Option<String>,
}

#[derive(Debug)]
pub struct LocalStorage {
    directory: PathBuf,
    config: LocalStorageConfig,
    state: RwLock<State>,
    maintenance: Mutex<()>,
}

impl LocalStorage {
    pub fn open(database_dir: &Path) -> Result<Self> {
        Self::open_with_config(database_dir, LocalStorageConfig::default())
    }

    pub fn open_with_config(database_dir: &Path, config: LocalStorageConfig) -> Result<Self> {
        config.validate()?;
        let directory = database_dir.join("base");
        fs::create_dir_all(&directory).map_err(manifest::io_error)?;
        let opened = manifest::open(&directory, &config)?;
        let (manifest, base, runs) = opened.map_or_else(
            || (Manifest::empty(), None, Vec::new()),
            |opened| {
                (
                    opened.manifest,
                    opened.base.map(Arc::new),
                    opened.runs.into_iter().map(Arc::new).collect(),
                )
            },
        );
        let head = manifest.durable_delta_watermark;
        let delta = DeltaMemTable::new(config.delta_limits())?;
        Ok(Self {
            directory,
            config,
            state: RwLock::new(State {
                head,
                manifest,
                base,
                runs,
                delta,
                freezes_total: 0,
                compactions_total: 0,
                last_error_code: None,
            }),
            maintenance: Mutex::new(()),
        })
    }

    pub fn head(&self) -> Result<CommitSeq> {
        Ok(self.read_state()?.head)
    }

    pub fn backup_files(&self) -> Result<Vec<PathBuf>> {
        let _maintenance = self.lock_maintenance()?;
        manifest::active_files(&self.directory, &self.config)
    }

    pub fn maintenance_snapshot(&self) -> Result<StorageMaintenanceSnapshot> {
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
                .checked_add(run.encoded_bytes().len())
                .ok_or_else(|| limit("run metric byte count overflow"))?;
        }
        Ok(StorageMaintenanceSnapshot {
            logical_head: state.head,
            base_watermark: state.manifest.base_watermark,
            durable_delta_watermark: state.manifest.durable_delta_watermark,
            memtable_rows: state.delta.len(),
            memtable_bytes: state.delta.logical_bytes(),
            levels: levels
                .into_iter()
                .map(|(level, (runs, bytes))| RunLevelMetrics { level, runs, bytes })
                .collect(),
            freezes_total: state.freezes_total,
            compactions_total: state.compactions_total,
            last_error_code: state.last_error_code.clone(),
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
            base: state.base.clone(),
            runs: state.runs.clone(),
            delta: state.delta.snapshot(),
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
        self.checkpoint_locked(target)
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

#[cfg(test)]
mod tests;
