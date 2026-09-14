mod candidates;
mod contract;
mod resolve;

use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::ColumnCodecRegistry;
use cognivium_storage_delta::DeltaSnapshot;
use cognivium_types::CommitSeq;

use crate::LocalStorage;
use crate::metadata_io::MetadataMemoryPool;
use crate::read_view::{FileReadView, PointReadCounters};

pub use contract::{TypedSnapshotScanReceipt, TypedSnapshotScanRequest, TypedSnapshotScanResult};

#[derive(Debug)]
pub struct LocalTypedSnapshot {
    seq: CommitSeq,
    files: Arc<FileReadView>,
    delta: DeltaSnapshot,
    point: Arc<PointReadCounters>,
    codecs: Arc<ColumnCodecRegistry>,
    memory: MetadataMemoryPool,
    max_point_batch_rows: usize,
    max_point_batch_materialized_bytes: usize,
}

impl LocalTypedSnapshot {
    pub const fn sequence(&self) -> CommitSeq {
        self.seq
    }

    pub fn scan(&self, request: &TypedSnapshotScanRequest) -> Result<TypedSnapshotScanResult> {
        request.validate(
            self.max_point_batch_rows,
            self.max_point_batch_materialized_bytes,
        )?;
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        let schema = self
            .codecs
            .typed_projections()
            .schema(
                request.selection.schema_id,
                request.selection.schema_version,
            )
            .filter(|schema| {
                schema.generation == request.selection.generation
                    && schema.digest() == request.selection.schema_digest
                    && schema.fields.iter().any(|field| {
                        field.field_id == request.selection.field_id
                            && field.kind == request.selection.kind
                    })
            })
            .ok_or_else(|| {
                StableError::new(
                    "INVALID_TYPED_SCAN",
                    "typed scan selection is not registered by this snapshot",
                )
            })?;
        if !schema.fields.iter().any(|field| {
            field.field_id == request.selection.field_id && field.kind == request.predicate.kind()
        }) {
            return Err(StableError::new(
                "INVALID_TYPED_SCAN",
                "typed scan predicate does not match the selected field",
            ));
        }
        self.codecs
            .typed_predicates()
            .validate(&request.predicate)?;
        let mut receipt = TypedSnapshotScanReceipt::default();
        let candidates = candidates::collect(
            &self.files,
            &self.delta,
            self.seq,
            request,
            &self.memory,
            &mut receipt,
        )?;
        let (rows, result_memory) = resolve::resolve(
            resolve::ResolveContext {
                files: &self.files,
                delta: &self.delta,
                snapshot: self.seq,
                point: &self.point,
                codecs: &self.codecs,
                request,
                memory: &self.memory,
            },
            &candidates,
            &mut receipt,
        )?;
        Ok(TypedSnapshotScanResult {
            rows,
            receipt,
            _result_memory: result_memory,
        })
    }
}

impl LocalStorage {
    pub fn typed_snapshot(&self, seq: CommitSeq) -> Result<LocalTypedSnapshot> {
        let state = self.read_state()?;
        if seq > state.head {
            return Err(StableError::new(
                "SNAPSHOT_TOO_NEW",
                "snapshot is newer than storage head",
            ));
        }
        Ok(LocalTypedSnapshot {
            seq,
            files: state.file_view.clone(),
            delta: state.delta.snapshot(),
            point: self.point.clone(),
            codecs: self.column_codecs.clone(),
            memory: self.metadata_memory.clone(),
            max_point_batch_rows: self.config.max_point_batch_rows,
            max_point_batch_materialized_bytes: self.config.max_point_batch_materialized_bytes,
        })
    }
}

#[cfg(test)]
mod tests;
