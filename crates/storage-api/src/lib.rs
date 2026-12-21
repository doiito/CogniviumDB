#![forbid(unsafe_code)]

use cognivium_common::read_observer::{ReadOperationObserver, ReadOperationReceipt};
use cognivium_common::{Deadline, Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};
use serde::{Deserialize, Serialize};
mod checkpoint;
pub use checkpoint::{CheckpointRange, RangeCheckpoint, RangeCheckpointStats};
mod type_scan;
pub use type_scan::TypeScanOptions;
mod governed_range;
mod point_budget;
pub use governed_range::{
    GovernedIdRangeCursor, GovernedIdRangePage, GovernedIdRangePageBuilder, GovernedIdRangeRequest,
};
pub use point_budget::{
    read_point_with_budget, read_point_with_budget_at, read_point_with_budget_options,
};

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

#[derive(Debug, Clone, Default)]
pub struct PointBatchOptions {
    pub deadline: Option<Deadline>,
    pub observer: Option<ReadOperationObserver>,
}

#[derive(Debug, Clone)]
pub struct IdRangePageRequest {
    pub lower_inclusive: ResourceId,
    pub upper_exclusive: ResourceId,
    pub after: Option<ResourceId>,
    pub max_rows: usize,
    pub max_materialized_bytes: usize,
    pub deadline: Option<Deadline>,
    pub observer: Option<ReadOperationObserver>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct StorageCodecReadWork {
    pub encoded_crc_calls: u64,
    pub encoded_crc_bytes: u64,
    pub decoded_crc_calls: u64,
    pub decoded_crc_bytes: u64,
    pub decode_calls: u64,
    pub decode_input_bytes: u64,
    pub decode_output_bytes: u64,
    pub decode_failures: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct StorageReadWork {
    pub point_batch_calls: u64,
    pub point_batch_ids: u64,
    pub point_batch_groups: u64,
    pub metadata_read_calls: u64,
    pub metadata_read_bytes: u64,
    pub payload_materializations: u64,
    pub payload_read_pages: u64,
    pub payload_read_extents: u64,
    pub payload_extent_cache_hits: u64,
    pub payload_read_bytes: u64,
    pub payload_decoded_bytes: u64,
    pub payload_available_bytes: u64,
    pub payload_materialized_bytes: u64,
    pub payload_errors: u64,
    pub codec: StorageCodecReadWork,
}

impl StorageReadWork {
    pub fn saturating_merge(&mut self, other: Self) {
        macro_rules! add {
            ($($field:ident),+ $(,)?) => {$(
                self.$field = self.$field.saturating_add(other.$field);
            )+};
        }
        add!(
            point_batch_calls,
            point_batch_ids,
            point_batch_groups,
            metadata_read_calls,
            metadata_read_bytes,
            payload_materializations,
            payload_read_pages,
            payload_read_extents,
            payload_extent_cache_hits,
            payload_read_bytes,
            payload_decoded_bytes,
            payload_available_bytes,
            payload_materialized_bytes,
            payload_errors,
        );
        macro_rules! add_codec {
            ($($field:ident),+ $(,)?) => {$(
                self.codec.$field = self.codec.$field.saturating_add(other.codec.$field);
            )+};
        }
        add_codec!(
            encoded_crc_calls,
            encoded_crc_bytes,
            decoded_crc_calls,
            decoded_crc_bytes,
            decode_calls,
            decode_input_bytes,
            decode_output_bytes,
            decode_failures,
        );
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct StorageReadReceipt {
    pub operation: ReadOperationReceipt,
    pub work: StorageReadWork,
}

impl StorageReadReceipt {
    pub fn saturating_merge(&mut self, other: Self) {
        self.operation.saturating_merge(other.operation);
        self.work.saturating_merge(other.work);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdRangePage {
    pub rows: Vec<SnapshotRow>,
    /// Present when the page is full. Passing it as the next request's
    /// exclusive `after` cursor never repeats a logical resource winner.
    pub next_after: Option<ResourceId>,
    pub read: StorageReadReceipt,
}

pub trait SnapshotReader: Send + Sync {
    /// Constant-time negative proof over *all* physical sources of this
    /// immutable snapshot. False means unknown. Never infer presence from it.
    fn definitely_excludes_type(&self, _type_url: &str) -> bool {
        false
    }

    fn get_row(&self, id: &ResourceId) -> Result<Option<SnapshotRow>>;
    /// Enforce the caller's winning-row payload limit before owned payload
    /// materialization/copy. Older providers cannot emulate this via get_row.
    fn get_row_with_payload_limit(
        &self,
        _id: &ResourceId,
        _maximum_payload_bytes: usize,
        _options: PointBatchOptions,
    ) -> Result<Option<SnapshotRow>> {
        Err(StableError::new(
            "UNSUPPORTED_STORAGE_OPERATION",
            "provider does not implement payload-bounded points",
        ))
    }
    /// Enforces both a per-winning-row payload limit and a cumulative
    /// materialization peak before any owned payload is produced. Providers
    /// that cannot make this guarantee must remain unsupported rather than
    /// looping ordinary point reads.
    fn get_rows_with_payload_limits(
        &self,
        _ids: &[ResourceId],
        _maximum_payload_bytes: usize,
        _maximum_materialized_bytes: usize,
        _options: PointBatchOptions,
    ) -> Result<Vec<Option<SnapshotRow>>> {
        Err(StableError::new(
            "UNSUPPORTED_STORAGE_OPERATION",
            "provider does not implement payload-bounded point batches",
        ))
    }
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
            let row = self.get_row(id);
            if let Some(observer) = &options.observer {
                observer.record_source(0, 0, row.is_err(), None);
            }
            rows.push(row?);
        }
        Ok(rows)
    }
    fn scan_type_batches(
        &self,
        type_url: &str,
        batch_rows: usize,
        visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> Result<()>;

    /// Must enforce cumulative physical-source admission, not count only
    /// emitted rows. An older provider cannot silently emulate this contract.
    fn scan_type_batches_with_options(
        &self,
        _type_url: &str,
        _batch_rows: usize,
        _options: &TypeScanOptions,
        _visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> Result<()> {
        Err(StableError::new(
            "UNSUPPORTED_STORAGE_OPERATION",
            "provider does not implement governed type scans",
        ))
    }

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

    /// Captures this snapshot and the original cumulative account once. Older
    /// providers cannot emulate source admission with materializing scan/get.
    fn open_governed_id_range(
        &self,
        _request: &GovernedIdRangeRequest,
    ) -> Result<Box<dyn GovernedIdRangeCursor>> {
        Err(StableError::new(
            "UNSUPPORTED_STORAGE_OPERATION",
            "provider does not implement owned governed ID range cursors",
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
    fn governed_type_scan_default_refuses_instead_of_falling_back() {
        let reader = FallbackReader::default();
        assert!(!reader.definitely_excludes_type("other"));
        let memory = cognivium_common::SharedMemoryBudget::new(4096);
        let deadline = Deadline::unbounded();
        let options = TypeScanOptions {
            deadline,
            work: cognivium_common::SharedResourceBudget::new(
                cognivium_common::ResourceBudget::new(10, 0, deadline),
                &memory,
            )
            .unwrap(),
        };
        assert_eq!(
            reader
                .scan_type_batches_with_options("test", 1, &options, &mut |_| panic!("no fallback"))
                .unwrap_err()
                .code,
            "UNSUPPORTED_STORAGE_OPERATION"
        );
        assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 10);
        assert_eq!(reader.calls.load(Ordering::Relaxed), 0);
        drop(options);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn bounded_point_default_refuses_without_materializing_an_ordinary_point() {
        let reader = FallbackReader::default();
        let id = ResourceId::parse("bounded").unwrap();
        assert_eq!(
            reader
                .get_row_with_payload_limit(&id, 1024, PointBatchOptions::default())
                .unwrap_err()
                .code,
            "UNSUPPORTED_STORAGE_OPERATION"
        );
        assert_eq!(reader.calls.load(Ordering::Relaxed), 0);
        assert_eq!(
            reader
                .get_rows_with_payload_limits(
                    std::slice::from_ref(&id),
                    1024,
                    4096,
                    PointBatchOptions::default(),
                )
                .unwrap_err()
                .code,
            "UNSUPPORTED_STORAGE_OPERATION"
        );
        assert_eq!(reader.calls.load(Ordering::Relaxed), 0);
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
                        observer: None,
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
                observer: None,
            })
            .unwrap_err();
        assert_eq!(error.code, "UNSUPPORTED_STORAGE_OPERATION");
    }

    #[test]
    fn storage_read_receipt_merge_includes_codec_work() {
        let mut total = StorageReadReceipt {
            work: StorageReadWork {
                point_batch_calls: u64::MAX,
                codec: StorageCodecReadWork {
                    decode_calls: 2,
                    decode_output_bytes: 7,
                    ..StorageCodecReadWork::default()
                },
                ..StorageReadWork::default()
            },
            ..StorageReadReceipt::default()
        };
        total.saturating_merge(StorageReadReceipt {
            work: StorageReadWork {
                point_batch_calls: 1,
                codec: StorageCodecReadWork {
                    decode_calls: 3,
                    decode_output_bytes: 11,
                    ..StorageCodecReadWork::default()
                },
                ..StorageReadWork::default()
            },
            ..StorageReadReceipt::default()
        });
        assert_eq!(total.work.point_batch_calls, u64::MAX);
        assert_eq!(total.work.codec.decode_calls, 5);
        assert_eq!(total.work.codec.decode_output_bytes, 18);
    }
}
