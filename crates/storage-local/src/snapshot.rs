use std::sync::Arc;

use crate::read_view::{FileReadView, PointReadCounters};
use cognivium_common::{Result, StableError};
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotReader, SnapshotRow};
use cognivium_storage_columnar::RowOperation;
use cognivium_storage_delta::{DeltaSnapshot, visit_visible_puts_of_type_readers};
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug)]
pub(crate) struct LocalSnapshot {
    pub seq: CommitSeq,
    pub files: Arc<FileReadView>,
    pub delta: DeltaSnapshot,
    pub point: Arc<PointReadCounters>,
}

impl SnapshotReader for LocalSnapshot {
    fn get_row(&self, id: &ResourceId) -> Result<Option<SnapshotRow>> {
        Ok(self
            .files
            .visible(&self.delta, id, self.seq, &self.point)?
            .and_then(|row| {
                (row.operation == RowOperation::Put).then_some(SnapshotRow {
                    resource_id: row.resource_id,
                    commit_seq: row.commit_seq,
                    type_url: row.type_url,
                    schema_version: row.schema_version,
                    payload: row.payload,
                })
            }))
    }

    fn scan_type_batches(
        &self,
        type_url: &str,
        batch_rows: usize,
        visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> Result<()> {
        if type_url.trim().is_empty() || batch_rows == 0 || batch_rows > 65_536 {
            return Err(StableError::new(
                "INVALID_SCAN_BATCH",
                "type URL is required and scan batch rows must be between 1 and 65536",
            ));
        }
        let readers = self
            .files
            .bases
            .iter()
            .map(Arc::as_ref)
            .chain(self.files.runs.iter().map(|run| run.reader()))
            .collect::<Vec<_>>();
        visit_visible_puts_of_type_readers(
            &readers,
            &self.delta,
            type_url,
            self.seq,
            batch_rows,
            &mut |batch| {
                let projected = batch
                    .iter()
                    .map(|row| SnapshotRow {
                        resource_id: row.resource_id.clone(),
                        commit_seq: row.commit_seq,
                        type_url: row.type_url.clone(),
                        schema_version: row.schema_version,
                        payload: row.payload.clone(),
                    })
                    .collect::<Vec<_>>();
                visitor(&projected)
            },
        )
    }
}
