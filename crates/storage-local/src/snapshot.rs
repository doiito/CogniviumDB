use std::sync::Arc;

use crate::read_view::{FileReadView, PointReadCounters};
use cognivium_common::{Result, StableError};
use cognivium_storage_api::{
    IdRangePage, IdRangePageRequest, PointBatchOptions, SnapshotBatchVisitor, SnapshotReader,
    SnapshotRow, StorageCodecReadWork, StorageReadReceipt, StorageReadWork, TypeScanOptions,
};
use cognivium_storage_columnar::{
    LazyPhysicalRow, LazyReadOperationObserver, LazyReadOperationReceipt, PhysicalRow, RowOperation,
};
use cognivium_storage_delta::{
    DeltaSnapshot, RangeScanOptions, TypeScanBudget,
    drain_visible_puts_of_type_readers_with_budget, visit_visible_puts_in_range_readers,
};
use cognivium_types::{CommitSeq, ResourceId};
mod governed_range;

#[derive(Debug)]
pub(crate) struct LocalSnapshot {
    pub seq: CommitSeq,
    pub files: Arc<FileReadView>,
    pub delta: DeltaSnapshot,
    pub point: Arc<PointReadCounters>,
    pub max_point_batch_rows: usize,
    pub max_point_batch_materialized_bytes: usize,
    pub max_range_page_rows: usize,
    pub max_range_page_materialized_bytes: usize,
}

impl SnapshotReader for LocalSnapshot {
    fn definitely_excludes_type(&self, type_url: &str) -> bool {
        let mut types = self.files.types;
        types.union(self.delta.type_presence());
        types.excludes(type_url)
    }

    fn open_governed_id_range(
        &self,
        request: &cognivium_storage_api::GovernedIdRangeRequest,
    ) -> Result<Box<dyn cognivium_storage_api::GovernedIdRangeCursor>> {
        governed_range::open(self, request)
    }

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
        self.get_rows_with_payload_boundary(ids, options, None, None)
    }

    fn get_row_with_payload_limit(
        &self,
        id: &ResourceId,
        maximum_payload_bytes: usize,
        options: PointBatchOptions,
    ) -> Result<Option<SnapshotRow>> {
        if maximum_payload_bytes == 0 {
            return Err(point_limit("winning row payload limit must be positive"));
        }
        Ok(self
            .get_rows_with_payload_boundary(
                std::slice::from_ref(id),
                options,
                Some(maximum_payload_bytes),
                None,
            )?
            .pop()
            .flatten())
    }

    fn get_rows_with_payload_limits(
        &self,
        ids: &[ResourceId],
        maximum_payload_bytes: usize,
        maximum_materialized_bytes: usize,
        options: PointBatchOptions,
    ) -> Result<Vec<Option<SnapshotRow>>> {
        if maximum_payload_bytes == 0 || maximum_materialized_bytes == 0 {
            return Err(point_limit(
                "point batch payload and materialized byte limits must be positive",
            ));
        }
        self.get_rows_with_payload_boundary(
            ids,
            options,
            Some(maximum_payload_bytes),
            Some(maximum_materialized_bytes),
        )
    }

    fn scan_type(&self, type_url: &str) -> Result<Vec<(ResourceId, Vec<u8>)>> {
        let mut rows = Vec::new();
        // Keep the SnapshotReader default batch size and its admission behavior.
        self.drain_type_batches(type_url, 1_024, None, &mut |batch| {
            rows.extend(batch.map(|row| (row.resource_id, row.payload)));
            Ok(true)
        })?;
        Ok(rows)
    }

    fn scan_type_batches(
        &self,
        type_url: &str,
        batch_rows: usize,
        visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> Result<()> {
        self.scan_type_batches_impl(type_url, batch_rows, None, visitor)
    }

    fn scan_type_batches_with_options(
        &self,
        type_url: &str,
        batch_rows: usize,
        options: &TypeScanOptions,
        visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> Result<()> {
        self.scan_type_batches_impl(type_url, batch_rows, Some(options), visitor)
    }

    fn scan_id_range_page(&self, request: &IdRangePageRequest) -> Result<IdRangePage> {
        if request.lower_inclusive >= request.upper_exclusive
            || request.max_rows == 0
            || request.max_rows > self.max_range_page_rows
            || request.max_materialized_bytes == 0
            || request.max_materialized_bytes > self.max_range_page_materialized_bytes
            || request.after.as_ref().is_some_and(|after| {
                after < &request.lower_inclusive || after >= &request.upper_exclusive
            })
        {
            return Err(StableError::new(
                "INVALID_RANGE_PAGE",
                "range bounds, cursor, row limit, or byte limit are invalid",
            ));
        }
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        let readers = self
            .files
            .bases
            .iter()
            .map(Arc::as_ref)
            .chain(self.files.runs.iter().map(|run| run.reader()))
            .collect::<Vec<_>>();
        let source_observer = request.observer.clone().unwrap_or_default();
        let operation = LazyReadOperationObserver::with_source(source_observer);
        let mut rows = Vec::new();
        visit_visible_puts_in_range_readers(
            &readers,
            &self.delta,
            RangeScanOptions {
                lower: &request.lower_inclusive,
                upper: &request.upper_exclusive,
                after: request.after.as_ref(),
                snapshot: self.seq,
                max_rows: request.max_rows,
                max_materialized_bytes: request.max_materialized_bytes,
                deadline: request.deadline,
                observer: Some(&operation),
            },
            &mut |batch| {
                rows = batch
                    .into_iter()
                    .map(|row| SnapshotRow {
                        resource_id: row.resource_id,
                        commit_seq: row.commit_seq,
                        type_url: row.type_url,
                        schema_version: row.schema_version,
                        payload: row.payload,
                    })
                    .collect();
                Ok(false)
            },
        )?;
        let next_after =
            (rows.len() == request.max_rows).then(|| rows.last().unwrap().resource_id.clone());
        Ok(IdRangePage {
            rows,
            next_after,
            read: storage_read_receipt(operation.receipt()),
        })
    }
}

pub(crate) fn storage_read_receipt(receipt: LazyReadOperationReceipt) -> StorageReadReceipt {
    let lazy = receipt.lazy;
    let codec = lazy.payload_codec;
    StorageReadReceipt {
        operation: receipt.source,
        work: StorageReadWork {
            point_batch_calls: lazy.point_batch_calls,
            point_batch_ids: lazy.point_batch_ids,
            point_batch_groups: lazy.point_batch_groups,
            metadata_read_calls: lazy.metadata_read_calls,
            metadata_read_bytes: lazy.metadata_read_bytes,
            payload_materializations: lazy.payload_materializations,
            payload_read_pages: lazy.payload_read_pages,
            payload_read_extents: lazy.payload_read_extents,
            payload_extent_cache_hits: lazy.payload_extent_cache_hits,
            payload_read_bytes: lazy.payload_read_bytes,
            payload_decoded_bytes: lazy.payload_decoded_bytes,
            payload_available_bytes: lazy.payload_available_bytes,
            payload_materialized_bytes: lazy.payload_materialized_bytes,
            payload_errors: lazy.payload_errors,
            codec: StorageCodecReadWork {
                encoded_crc_calls: codec.encoded_crc_calls,
                encoded_crc_bytes: codec.encoded_crc_bytes,
                decoded_crc_calls: codec.decoded_crc_calls,
                decoded_crc_bytes: codec.decoded_crc_bytes,
                decode_calls: codec.codec_decode.calls,
                decode_input_bytes: codec.codec_decode.input_bytes,
                decode_output_bytes: codec.codec_decode.output_bytes,
                decode_failures: codec.codec_decode.failures,
            },
        },
    }
}

impl LocalSnapshot {
    fn get_rows_with_payload_boundary(
        &self,
        ids: &[ResourceId],
        options: PointBatchOptions,
        maximum_payload_bytes: Option<usize>,
        maximum_materialized_bytes: Option<usize>,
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
            let mut unique_ids: Vec<&ResourceId> = Vec::new();
            let mut input_to_unique = Vec::new();
            unique_ids
                .try_reserve_exact(ids.len())
                .map_err(|_| point_limit("point batch unique allocation failed"))?;
            input_to_unique
                .try_reserve_exact(ids.len())
                .map_err(|_| point_limit("point batch mapping allocation failed"))?;
            input_to_unique.resize(ids.len(), 0);
            for input in ordinals {
                // Equal keys are sorted by ascending input position. Keep the
                // last occurrence as the representative that can take the row.
                let id = &ids[input];
                match unique_ids.last_mut() {
                    Some(previous) if *previous == id => *previous = id,
                    _ => unique_ids.push(id),
                }
                input_to_unique[input] = unique_ids.len() - 1;
            }
            self.point.record_batch_unique(ids.len(), unique_ids.len());
            let operation = options
                .observer
                .clone()
                .map(LazyReadOperationObserver::with_source);
            let lazy = self.files.visible_lazy_batch(
                &self.delta,
                &unique_ids,
                self.seq,
                &self.point,
                options.deadline,
                operation.as_ref(),
            )?;
            if maximum_payload_bytes
                .is_some_and(|maximum| lazy.iter().flatten().any(|row| row.payload_len() > maximum))
            {
                return Err(point_limit("winning row exceeds caller payload byte limit"));
            }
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
            if peak > self.max_point_batch_materialized_bytes
                || maximum_materialized_bytes.is_some_and(|maximum| peak > maximum)
            {
                return Err(point_limit(
                    "point batch exceeds configured materialized byte limit",
                ));
            }
            let physical =
                LazyPhysicalRow::materialize_optional_batch(lazy, unique_bytes, options.deadline)?;
            let mut unique = physical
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
            for (id, unique_index) in ids.iter().zip(input_to_unique) {
                if let Some(deadline) = options.deadline {
                    deadline.check()?;
                }
                // Compare positions in the same immutable slice. Equal keys
                // at earlier positions still need independent owned copies.
                let row = &mut unique[unique_index];
                output.push(if std::ptr::eq(id, unique_ids[unique_index]) {
                    row.take()
                } else {
                    row.clone()
                });
            }
            self.point.record_batch_result_bytes(final_bytes);
            Ok(output)
        })();
        if result.is_err() {
            self.point.record_batch_rejection();
        }
        result
    }

    fn scan_type_batches_impl(
        &self,
        type_url: &str,
        batch_rows: usize,
        options: Option<&TypeScanOptions>,
        visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> Result<()> {
        let mut projected = Vec::new();
        self.drain_type_batches(type_url, batch_rows, options, &mut |batch| {
            projected.reserve_exact(batch.len());
            projected.extend(batch.map(|row| SnapshotRow {
                resource_id: row.resource_id,
                commit_seq: row.commit_seq,
                type_url: row.type_url,
                schema_version: row.schema_version,
                payload: row.payload,
            }));
            let continuing = visitor(&projected)?;
            // Only keep the slots between batches. Release all row data now.
            projected.clear();
            Ok(continuing)
        })
    }

    fn drain_type_batches(
        &self,
        type_url: &str,
        batch_rows: usize,
        options: Option<&TypeScanOptions>,
        visitor: &mut dyn FnMut(std::vec::Drain<'_, PhysicalRow>) -> Result<bool>,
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
        drain_visible_puts_of_type_readers_with_budget(
            &readers,
            &self.delta,
            type_url,
            self.seq,
            batch_rows,
            options.map(|options| TypeScanBudget {
                deadline: options.deadline,
                work: &options.work,
            }),
            visitor,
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
