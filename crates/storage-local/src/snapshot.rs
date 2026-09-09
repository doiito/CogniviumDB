use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Result, StableError};
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotReader, SnapshotRow};
use cognivium_storage_columnar::{RowOperation, SegmentReader};
use cognivium_storage_delta::{
    DeltaSnapshot, ImmutableRun, visible_row_sources, visit_visible_puts_of_type_readers,
};
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug)]
pub(crate) struct LocalSnapshot {
    pub seq: CommitSeq,
    pub bases: Vec<Arc<SegmentReader>>,
    pub runs: Vec<Arc<ImmutableRun>>,
    pub delta: DeltaSnapshot,
    pub point_gets_total: Arc<AtomicU64>,
    pub point_base_readers_touched_total: Arc<AtomicU64>,
}

impl SnapshotReader for LocalSnapshot {
    fn get_row(&self, id: &ResourceId) -> Result<Option<SnapshotRow>> {
        self.point_gets_total.fetch_add(1, Ordering::Relaxed);
        let index = self.bases.partition_point(|base| {
            base.resource_range()
                .is_some_and(|(_, maximum)| maximum < id.as_str())
        });
        let base = self.bases.get(index).filter(|base| {
            base.resource_range()
                .is_some_and(|(minimum, maximum)| minimum <= id.as_str() && id.as_str() <= maximum)
        });
        if base.is_some() {
            self.point_base_readers_touched_total
                .fetch_add(1, Ordering::Relaxed);
        }
        let runs = self.runs.iter().map(|run| run.reader()).collect::<Vec<_>>();
        Ok(
            visible_row_sources(base.map(Arc::as_ref), &runs, &self.delta, id, self.seq)?.and_then(
                |row| {
                    (row.operation == RowOperation::Put).then_some(SnapshotRow {
                        resource_id: row.resource_id,
                        commit_seq: row.commit_seq,
                        type_url: row.type_url,
                        schema_version: row.schema_version,
                        payload: row.payload,
                    })
                },
            ),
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
        let readers = self
            .bases
            .iter()
            .map(Arc::as_ref)
            .chain(self.runs.iter().map(|run| run.reader()))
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
