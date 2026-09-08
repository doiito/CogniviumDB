use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotReader, SnapshotRow};
use cognivium_storage_columnar::{RowOperation, SegmentReader};
use cognivium_storage_delta::{DeltaSnapshot, visible_puts_of_type, visible_row};
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug)]
pub(crate) struct LocalSnapshot {
    pub seq: CommitSeq,
    pub base: Option<Arc<SegmentReader>>,
    pub delta: DeltaSnapshot,
}

impl SnapshotReader for LocalSnapshot {
    fn get(&self, id: &ResourceId) -> Result<Option<Vec<u8>>> {
        Ok(
            visible_row(self.base.as_deref(), &self.delta, id, self.seq)?
                .and_then(|row| (row.operation == RowOperation::Put).then_some(row.payload)),
        )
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
        let rows = visible_puts_of_type(self.base.as_deref(), &self.delta, type_url, self.seq)?;
        for batch in rows.chunks(batch_rows) {
            let projected = batch
                .iter()
                .map(|row| SnapshotRow {
                    resource_id: row.resource_id.clone(),
                    payload: row.payload.clone(),
                })
                .collect::<Vec<_>>();
            if !visitor(&projected)? {
                break;
            }
        }
        Ok(())
    }
}
