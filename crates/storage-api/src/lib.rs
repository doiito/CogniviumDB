#![forbid(unsafe_code)]

use cognivium_common::Result;
use cognivium_types::{CommitSeq, ResourceId};
use serde::{Deserialize, Serialize};
mod checkpoint;
pub use checkpoint::{CheckpointRange, RangeCheckpoint, RangeCheckpointStats};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Mutation {
    pub resource_id: ResourceId,
    pub type_url: String,
    pub schema_version: u32,
    pub operation: MutationOperation,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MutationOperation {
    Put,
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MutationBatch {
    pub mutations: Vec<Mutation>,
}

/// A historical mutation for a caller-validated, atomic projection migration.
/// This does not create a new logical transaction or a new durable receipt.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryMutation {
    pub commit_seq: CommitSeq,
    pub mutation: Mutation,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct CommitReceipt {
    pub commit_seq: CommitSeq,
    pub durable_lsn: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    pub commit_seq: CommitSeq,
    pub manifest_digest: cognivium_common::Digest,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRow {
    pub resource_id: ResourceId,
    pub commit_seq: CommitSeq,
    pub type_url: String,
    pub schema_version: u32,
    pub payload: Vec<u8>,
}

pub type SnapshotBatchVisitor<'a> = dyn FnMut(&[SnapshotRow]) -> Result<bool> + 'a;

pub trait SnapshotReader: Send + Sync {
    fn get_row(&self, id: &ResourceId) -> Result<Option<SnapshotRow>>;
    fn get(&self, id: &ResourceId) -> Result<Option<Vec<u8>>> {
        Ok(self.get_row(id)?.map(|row| row.payload))
    }
    fn scan_type_batches(
        &self,
        type_url: &str,
        batch_rows: usize,
        visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> Result<()>;

    fn scan_type(&self, type_url: &str) -> Result<Vec<(ResourceId, Vec<u8>)>> {
        let mut rows = Vec::new();
        self.scan_type_batches(type_url, 1_024, &mut |batch| {
            rows.extend(
                batch
                    .iter()
                    .map(|row| (row.resource_id.clone(), row.payload.clone())),
            );
            Ok(true)
        })?;
        Ok(rows)
    }
}

/// An owned, provider-bound capability. Drop cancels an uncommitted candidate.
/// A provider must reserve its publication allocations before returning it.
pub trait PreparedWrite: Send + std::fmt::Debug {
    fn mutation_count(&self) -> usize;
    fn commit_seq(&self) -> CommitSeq;
    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any + Send>;
}

pub trait StorageEngine: Send + Sync {
    fn snapshot(&self, seq: CommitSeq) -> Result<Box<dyn SnapshotReader>>;
    /// Prepare the next contiguous commit before the caller makes its WAL durable.
    /// Pending preparations may reject competing mutation/maintenance admission.
    fn prepare(&self, batch: &MutationBatch) -> Result<Box<dyn PreparedWrite>>;
    /// Consume the same capability; no re-admission of its reserved allocations.
    fn publish(&self, write: Box<dyn PreparedWrite>, receipt: CommitReceipt) -> Result<()>;
    fn checkpoint(&self, target: CommitSeq) -> Result<Checkpoint>;
    fn checkpoint_range(
        &self,
        _range: &CheckpointRange,
        _target: CommitSeq,
    ) -> Result<RangeCheckpoint> {
        Err(cognivium_common::StableError::new(
            "UNSUPPORTED_STORAGE_OPERATION",
            "provider does not implement range-local checkpoints",
        ))
    }
}
