use std::sync::Arc;

use crate::read_view::{FileReadView, PointReadCounters};
use cognivium_common::{Result, StableError};
use cognivium_storage_api::{PointBatchOptions, SnapshotBatchVisitor, SnapshotReader, SnapshotRow};
use cognivium_storage_columnar::{LazyPhysicalRow, RowOperation};
use cognivium_storage_delta::{DeltaSnapshot, visit_visible_puts_of_type_readers};
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug)]
pub(crate) struct LocalSnapshot {
    pub seq: CommitSeq,
    pub files: Arc<FileReadView>,
    pub delta: DeltaSnapshot,
    pub point: Arc<PointReadCounters>,
    pub max_point_batch_rows: usize,
    pub max_point_batch_materialized_bytes: usize,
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

    fn get_rows_with_options(
        &self,
        ids: &[ResourceId],
        options: PointBatchOptions,
    ) -> Result<Vec<Option<SnapshotRow>>> {
        self.point.record_batch_start(ids.len());
        let result = (|| {
            if ids.len() > self.max_point_batch_rows {
                return Err(StableError::new(
                    "STORAGE_LIMIT",
                    "point batch exceeds configured row limit",
                ));
            }
            if let Some(deadline) = options.deadline {
                deadline.check()?;
            }
            let mut ordinals = Vec::new();
            ordinals
                .try_reserve_exact(ids.len())
                .map_err(|_| point_limit("point batch ordinal allocation failed"))?;
            ordinals.extend(0..ids.len());
            ordinals.sort_unstable_by(|left, right| {
                ids[*left].cmp(&ids[*right]).then_with(|| left.cmp(right))
            });
            let mut unique_ids = Vec::new();
            let mut input_to_unique = Vec::new();
            unique_ids
                .try_reserve_exact(ids.len())
                .map_err(|_| point_limit("point batch unique allocation failed"))?;
            input_to_unique
                .try_reserve_exact(ids.len())
                .map_err(|_| point_limit("point batch mapping allocation failed"))?;
            input_to_unique.resize(ids.len(), 0);
            for input in ordinals {
                if unique_ids
                    .last()
                    .is_none_or(|previous: &&ResourceId| **previous != ids[input])
                {
                    unique_ids.push(&ids[input]);
                }
                input_to_unique[input] = unique_ids.len() - 1;
            }
            self.point.record_batch_unique(ids.len(), unique_ids.len());
            let lazy = self.files.visible_lazy_batch(
                &self.delta,
                &unique_ids,
                self.seq,
                &self.point,
                options.deadline,
            )?;
            let unique_bytes = lazy.iter().try_fold(0usize, |bytes, row| {
                let row_bytes = row
                    .as_ref()
                    .map(LazyPhysicalRow::estimated_materialized_bytes)
                    .transpose()?
                    .unwrap_or(0);
                checked_add(bytes, row_bytes)
            })?;
            let final_bytes = input_to_unique.iter().try_fold(0usize, |bytes, unique| {
                let row_bytes = lazy[*unique]
                    .as_ref()
                    .filter(|row| row.header().operation == RowOperation::Put)
                    .map(LazyPhysicalRow::estimated_materialized_bytes)
                    .transpose()?
                    .unwrap_or(0);
                checked_add(bytes, row_bytes)
            })?;
            let slots = ids
                .len()
                .checked_mul(std::mem::size_of::<Option<SnapshotRow>>())
                .and_then(|bytes| {
                    unique_ids
                        .len()
                        .checked_mul(std::mem::size_of::<
                            Option<cognivium_storage_columnar::PhysicalRow>,
                        >())
                        .and_then(|unique| bytes.checked_add(unique))
                })
                .ok_or_else(|| point_limit("point batch slot size overflow"))?;
            let peak = checked_add(checked_add(unique_bytes, final_bytes)?, slots)?;
            if peak > self.max_point_batch_materialized_bytes {
                return Err(point_limit(
                    "point batch exceeds configured materialized byte limit",
                ));
            }
            let physical =
                LazyPhysicalRow::materialize_optional_batch(lazy, unique_bytes, options.deadline)?;
            let unique = physical
                .into_iter()
                .map(|row| {
                    row.and_then(|row| {
                        (row.operation == RowOperation::Put).then_some(SnapshotRow {
                            resource_id: row.resource_id,
                            commit_seq: row.commit_seq,
                            type_url: row.type_url,
                            schema_version: row.schema_version,
                            payload: row.payload,
                        })
                    })
                })
                .collect::<Vec<_>>();
            let mut output = Vec::new();
            output
                .try_reserve_exact(ids.len())
                .map_err(|_| point_limit("point batch result allocation failed"))?;
            for unique_index in input_to_unique {
                if let Some(deadline) = options.deadline {
                    deadline.check()?;
                }
                output.push(unique[unique_index].clone());
            }
            self.point.record_batch_result_bytes(final_bytes);
            Ok(output)
        })();
        if result.is_err() {
            self.point.record_batch_rejection();
        }
        result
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

fn checked_add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| point_limit("point batch materialized size overflow"))
}

fn point_limit(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_LIMIT", message)
}
