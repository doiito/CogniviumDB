#![forbid(unsafe_code)]

mod manifest;
mod publisher;
mod snapshot;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard};

use cognivium_common::{Digest, Result, StableError};
use cognivium_storage_api::{
    Checkpoint, CommitReceipt, MutationBatch, MutationOperation, PreparedWrite, SnapshotReader,
    StorageEngine,
};
use cognivium_storage_columnar::{ColumnarLimits, PhysicalRow, RowOperation, SegmentReader};
use cognivium_storage_delta::{DeltaLimits, DeltaMemTable};
use cognivium_types::CommitSeq;

use crate::manifest::Manifest;
use crate::snapshot::LocalSnapshot;

const MAX_BATCH_MUTATIONS: usize = 100_000;
const MAX_BATCH_BYTES: usize = 512 * 1024 * 1024;

#[derive(Debug)]
struct State {
    head: CommitSeq,
    base_watermark: CommitSeq,
    base: Option<Arc<SegmentReader>>,
    delta: DeltaMemTable,
    generation: u64,
}

#[derive(Debug)]
pub struct LocalStorage {
    directory: PathBuf,
    limits: ColumnarLimits,
    state: RwLock<State>,
}

impl LocalStorage {
    pub fn open(database_dir: &Path) -> Result<Self> {
        let directory = database_dir.join("base");
        fs::create_dir_all(&directory).map_err(manifest::io_error)?;
        let limits = ColumnarLimits::default();
        let opened = manifest::open(&directory, &limits)?;
        let (head, base, generation) = opened.map_or((CommitSeq(0), None, 0), |opened| {
            (
                opened.manifest.commit_seq,
                Some(Arc::new(opened.reader)),
                opened.manifest.generation,
            )
        });
        let delta = DeltaMemTable::new(DeltaLimits {
            max_rows: limits.max_rows,
            max_bytes: limits.max_total_payload_bytes,
            columnar: limits.clone(),
        })?;
        Ok(Self {
            directory,
            limits,
            state: RwLock::new(State {
                head,
                base_watermark: head,
                base,
                delta,
                generation,
            }),
        })
    }

    pub fn head(&self) -> Result<CommitSeq> {
        Ok(self.read_state()?.head)
    }

    pub fn backup_files(&self) -> Result<Vec<PathBuf>> {
        manifest::open(&self.directory, &self.limits)?;
        manifest::active_files(&self.directory)
    }

    fn read_state(&self) -> Result<RwLockReadGuard<'_, State>> {
        self.state
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage read lock poisoned"))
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
            delta: state.delta.snapshot(),
        }))
    }

    fn prepare(&self, batch: &MutationBatch) -> Result<Box<dyn PreparedWrite>> {
        if batch.mutations.len() > MAX_BATCH_MUTATIONS {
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
            let row = PhysicalRow {
                resource_id: mutation.resource_id.clone(),
                commit_seq: CommitSeq(0),
                type_url: mutation.type_url.clone(),
                schema_version: mutation.schema_version,
                operation: to_row_operation(mutation.operation),
                payload: mutation.payload.clone(),
            };
            self.limits.validate_row(&row)?;
            if !ids.insert(mutation.resource_id.clone()) {
                return Err(StableError::new(
                    "INVALID_MUTATION",
                    "mutation batch contains duplicate resource IDs",
                ));
            }
        }
        if bytes > MAX_BATCH_BYTES {
            return Err(limit("mutation batch exceeds byte limit"));
        }
        Ok(Box::new(Prepared {
            batch: batch.clone(),
        }))
    }

    fn publish(&self, write: Box<dyn PreparedWrite>, receipt: CommitReceipt) -> Result<()> {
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
        state.delta.apply(&rows)?;
        state.head = receipt.commit_seq;
        Ok(())
    }

    fn checkpoint(&self, target: CommitSeq) -> Result<Checkpoint> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if target > state.head {
            return Err(StableError::new(
                "SNAPSHOT_TOO_NEW",
                "checkpoint target is newer than storage head",
            ));
        }
        if target < state.base_watermark {
            return Err(StableError::new(
                "CHECKPOINT_REGRESSION",
                "checkpoint target is older than the active base",
            ));
        }
        let mut rows = state
            .base
            .as_deref()
            .map(SegmentReader::all_rows)
            .transpose()?
            .unwrap_or_default();
        rows.extend(state.delta.snapshot().rows_through(target));
        let (bytes, reader) = SegmentReader::build(rows, self.limits.clone())?;
        let (generation, name) = publisher::next_segment_name(&self.directory, state.generation)?;
        let published = publisher::publish_immutable(&self.directory, &name, &bytes)?;
        let reopened_bytes = fs::read(&published).map_err(manifest::io_error)?;
        let reopened = SegmentReader::open(reopened_bytes, self.limits.clone())?;
        if reopened.all_rows()? != reader.all_rows()? {
            return Err(corrupt(
                "published checkpoint differs from constructed segment",
            ));
        }
        let digest = Digest::blake3(&bytes);
        let manifest = Manifest {
            format_version: 2,
            generation,
            commit_seq: target,
            segment: name,
            bytes: u64::try_from(bytes.len())
                .map_err(|_| limit("checkpoint byte count overflow"))?,
            digest: digest.clone(),
            crc32: crc32fast::hash(&bytes),
            row_count: u64::try_from(reopened.row_count())
                .map_err(|_| limit("checkpoint row count overflow"))?,
        };
        publisher::publish_manifest(&self.directory, &manifest::encode(&manifest)?)?;
        state.delta.remove_through(target)?;
        state.base = Some(Arc::new(reopened));
        state.base_watermark = target;
        state.generation = generation;
        Ok(Checkpoint {
            commit_seq: target,
            manifest_digest: digest,
        })
    }
}

fn to_row_operation(operation: MutationOperation) -> RowOperation {
    match operation {
        MutationOperation::Put => RowOperation::Put,
        MutationOperation::Delete => RowOperation::Delete,
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_LIMIT", message)
}

#[cfg(test)]
mod tests;
