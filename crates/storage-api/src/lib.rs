#![forbid(unsafe_code)]

use cognivium_common::{Deadline, Result, StableError};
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

#[derive(Debug, Clone, Copy, Default)]
pub struct PointBatchOptions {
    pub deadline: Option<Deadline>,
}

#[derive(Debug, Clone)]
pub struct IdRangePageRequest {
    pub lower_inclusive: ResourceId,
    pub upper_exclusive: ResourceId,
    pub after: Option<ResourceId>,
    pub max_rows: usize,
    pub max_materialized_bytes: usize,
    pub deadline: Option<Deadline>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdRangePage {
    pub rows: Vec<SnapshotRow>,
    /// Present when the page is full. Passing it as the next request's
    /// exclusive `after` cursor never repeats a logical resource winner.
    pub next_after: Option<ResourceId>,
}

pub trait SnapshotReader: Send + Sync {
    fn get_row(&self, id: &ResourceId) -> Result<Option<SnapshotRow>>;
    fn get(&self, id: &ResourceId) -> Result<Option<Vec<u8>>> {
        Ok(self.get_row(id)?.map(|row| row.payload))
    }
    fn get_rows(&self, ids: &[ResourceId]) -> Result<Vec<Option<SnapshotRow>>> {
        self.get_rows_with_options(ids, PointBatchOptions::default())
    }
    fn get_rows_with_options(
        &self,
        ids: &[ResourceId],
        options: PointBatchOptions,
    ) -> Result<Vec<Option<SnapshotRow>>> {
        let mut rows = Vec::new();
        rows.try_reserve_exact(ids.len()).map_err(|_| {
            StableError::new("STORAGE_LIMIT", "point batch result exceeds address space")
        })?;
        for id in ids {
            if let Some(deadline) = options.deadline {
                deadline.check()?;
            }
            rows.push(self.get_row(id)?);
        }
        Ok(rows)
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

    fn scan_id_range_page(&self, _request: &IdRangePageRequest) -> Result<IdRangePage> {
        Err(StableError::new(
            "UNSUPPORTED_STORAGE_OPERATION",
            "provider does not implement bounded ID range pages",
        ))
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    #[derive(Default)]
    struct FallbackReader {
        calls: AtomicUsize,
    }

    impl SnapshotReader for FallbackReader {
        fn get_row(&self, id: &ResourceId) -> Result<Option<SnapshotRow>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(Some(SnapshotRow {
                resource_id: id.clone(),
                commit_seq: CommitSeq(1),
                type_url: "fallback".into(),
                schema_version: 1,
                payload: id.as_str().as_bytes().to_vec(),
            }))
        }

        fn scan_type_batches(
            &self,
            _type_url: &str,
            _batch_rows: usize,
            _visitor: &mut SnapshotBatchVisitor<'_>,
        ) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn point_batch_default_preserves_provider_compatibility_order_and_deadline() {
        let reader = FallbackReader::default();
        let ids = ["b", "a", "b"].map(|id| ResourceId::parse(id).unwrap());
        let rows = reader.get_rows(&ids).unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| row.as_ref().unwrap().resource_id.as_str())
                .collect::<Vec<_>>(),
            vec!["b", "a", "b"]
        );
        assert_eq!(reader.calls.load(Ordering::Relaxed), 3);
        assert_eq!(
            reader
                .get_rows_with_options(
                    &ids,
                    PointBatchOptions {
                        deadline: Some(Deadline::after(Duration::ZERO)),
                    },
                )
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
        assert_eq!(reader.calls.load(Ordering::Relaxed), 3);
        let error = reader
            .scan_id_range_page(&IdRangePageRequest {
                lower_inclusive: ResourceId::parse("a").unwrap(),
                upper_exclusive: ResourceId::parse("z").unwrap(),
                after: None,
                max_rows: 1,
                max_materialized_bytes: 1_024,
                deadline: None,
            })
            .unwrap_err();
        assert_eq!(error.code, "UNSUPPORTED_STORAGE_OPERATION");
    }
}
