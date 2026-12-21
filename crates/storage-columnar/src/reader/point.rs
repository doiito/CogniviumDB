use cognivium_common::{Deadline, Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

use std::sync::Arc;

use super::SegmentReader;
use crate::PointLookup;
use crate::codec::{
    decode_authority_visible_header, decode_authority_visible_headers_batch, decode_visible,
};
use crate::lazy::{LazyPhysicalRow, LazyReadOperationObserver, LazyReadScope, PayloadPageReader};
use crate::model::{GroupMetadata, GroupStorage, PhysicalRow, V3GroupLayout};

// The filtered group can be sparse even for a large multi-group request.
// Use page count only as a cost estimate. A selected row may span pages.
fn sparse_point_group(layout: &V3GroupLayout, batch: usize, candidates: usize) -> bool {
    let pages = layout.payload_pages.len();
    candidates <= 8
        && pages >= 8
        && layout.payload_logical_bytes >= 256 * 1024
        && (batch <= 8 || candidates <= pages / 4)
}

impl SegmentReader {
    #[inline]
    pub fn visible(&self, id: &ResourceId, snapshot: CommitSeq) -> Result<Option<PhysicalRow>> {
        if self.row_count == 0 {
            return Ok(None);
        }
        self.visible_nonempty(&PointLookup::new(id), snapshot)
    }

    #[inline]
    pub fn visible_with_lookup(
        &self,
        lookup: &PointLookup<'_>,
        snapshot: CommitSeq,
    ) -> Result<Option<PhysicalRow>> {
        if self.row_count == 0 {
            return Ok(None);
        }
        self.visible_nonempty(lookup, snapshot)
    }

    fn visible_nonempty(
        &self,
        lookup: &PointLookup<'_>,
        snapshot: CommitSeq,
    ) -> Result<Option<PhysicalRow>> {
        let id = lookup.id();
        let mut groups = self
            .candidate_groups(id)
            .iter()
            .rev()
            .filter(|group| group.min_commit <= snapshot)
            .peekable();
        if groups.peek().is_none() {
            return Ok(None);
        }
        if !self.cache_can_hold_all() {
            return self.visible_uncached(lookup, snapshot, groups);
        }
        for group in groups {
            let rows = if let Some(rows) = self.decoded_groups.get(&self.cache_key(group))? {
                rows
            } else {
                if !self.filter_may_contain(group, lookup)? {
                    continue;
                }
                self.decode_after_cache_miss(group)?
            };
            // Groups are strictly ordered by (ID, commit). A newer group
            // may still have no version of this ID at the requested snapshot.
            if let Some(index) = visible_index_in_rows(&rows, id, snapshot) {
                return Ok(Some(rows[index].clone()));
            }
        }
        Ok(None)
    }

    // Keep block reads and lazy materialization out of the cache-hit frame.
    #[inline(never)]
    fn visible_uncached<'a>(
        &self,
        lookup: &PointLookup<'_>,
        snapshot: CommitSeq,
        groups: impl Iterator<Item = &'a GroupMetadata>,
    ) -> Result<Option<PhysicalRow>> {
        let id = lookup.id();
        for group in groups {
            if !self.filter_may_contain(group, lookup)? {
                continue;
            }
            let candidate = match &group.storage {
                GroupStorage::V2 => {
                    let block = self.block(group)?;
                    decode_visible(&block, &self.limits, id, snapshot)?
                }
                GroupStorage::V3(layout) => self
                    .lazy_visible(group, layout, id, snapshot)?
                    .map(|row| row.materialize())
                    .transpose()?,
            };
            if candidate.is_some() {
                return Ok(candidate);
            }
        }
        Ok(None)
    }

    /// Selects a strictly ordered, unique batch without materializing v3 payloads.
    pub fn visible_lazy_batch(
        &self,
        ids: &[&ResourceId],
        snapshot: CommitSeq,
        deadline: Option<Deadline>,
    ) -> Result<Vec<Option<LazyPhysicalRow>>> {
        self.visible_lazy_batch_inner::<true>(ids, snapshot, deadline, None)
    }

    pub fn visible_lazy_batch_observed(
        &self,
        ids: &[&ResourceId],
        snapshot: CommitSeq,
        deadline: Option<Deadline>,
        operation: LazyReadOperationObserver,
    ) -> Result<Vec<Option<LazyPhysicalRow>>> {
        self.visible_lazy_batch_inner::<true>(ids, snapshot, deadline, Some(operation))
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn point_batch_before_group_density(
        &self,
        ids: &[&ResourceId],
        snapshot: CommitSeq,
    ) -> Result<Vec<Option<LazyPhysicalRow>>> {
        self.visible_lazy_batch_inner::<false>(ids, snapshot, None, None)
    }

    fn visible_lazy_batch_inner<const BY_GROUP: bool>(
        &self,
        ids: &[&ResourceId],
        snapshot: CommitSeq,
        deadline: Option<Deadline>,
        operation: Option<LazyReadOperationObserver>,
    ) -> Result<Vec<Option<LazyPhysicalRow>>> {
        if ids.len() > self.limits.max_lazy_materializations_per_batch
            || ids.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(StableError::new(
                "COLUMNAR_LIMIT",
                "point batch must be strictly ordered, unique and within the row limit",
            ));
        }
        let mut touched_groups = 0usize;
        let result = (|| {
            let mut output = Vec::new();
            output
                .try_reserve_exact(ids.len())
                .map_err(|_| StableError::new("COLUMNAR_LIMIT", "point batch allocation failed"))?;
            output.resize_with(ids.len(), || None);
            for group in self
                .groups
                .iter()
                .rev()
                .filter(|group| group.min_commit <= snapshot)
            {
                if let Some(deadline) = deadline {
                    deadline.check()?;
                }
                let start = ids.partition_point(|id| group.min_id().cmp_str(id.as_str()).is_gt());
                let end = ids.partition_point(|id| !group.max_id().cmp_str(id.as_str()).is_lt());
                if start == end || output[start..end].iter().all(Option::is_some) {
                    continue;
                }
                if let Some(rows) = self.decoded_groups.get(&self.cache_key(group))? {
                    touched_groups += 1;
                    let candidates = (start..end).map(|index| (index, ids[index]));
                    fill_candidates_from_decoded(candidates, snapshot, rows, &mut output);
                    continue;
                }
                let mut candidates = Vec::new();
                candidates.try_reserve_exact(end - start).map_err(|_| {
                    StableError::new("COLUMNAR_LIMIT", "point batch allocation failed")
                })?;
                for index in start..end {
                    if output[index].is_some() {
                        continue;
                    }
                    let lookup = PointLookup::new(ids[index]);
                    let may_contain = match operation.as_ref() {
                        Some(operation) => {
                            self.filter_may_contain_observed(group, &lookup, operation.source())?
                        }
                        None => self.filter_may_contain(group, &lookup)?,
                    };
                    if may_contain {
                        candidates.push((index, ids[index]));
                    }
                }
                if candidates.is_empty() {
                    continue;
                }
                touched_groups += 1;
                let fits = self.cache_can_hold_all();
                if let GroupStorage::V3(layout) = &group.storage {
                    let sparse = if BY_GROUP {
                        sparse_point_group(layout, ids.len(), candidates.len())
                    } else {
                        // Pre-1086 control, instantiated only by the paired file benchmark.
                        fits && ids.len() <= 8
                            && layout.payload_pages.len() >= 8
                            && layout.payload_logical_bytes >= 256 * 1024
                    };
                    if !fits || sparse {
                        let metadata =
                            self.load_metadata(group, layout, operation.as_ref(), sparse)?;
                        if !fits || metadata.sparse.as_ref().is_some_and(|cache| !cache.full()) {
                            self.lazy_visible_batch_group::<BY_GROUP>(
                                (group, layout),
                                &metadata,
                                &candidates,
                                snapshot,
                                &mut output,
                                operation.as_ref(),
                            )?;
                            continue;
                        }
                    }
                }
                let rows = match (fits, operation.as_ref()) {
                    (true, Some(op)) => {
                        self.decode_after_cache_miss_observed(group, op.source())?
                    }
                    (true, None) => self.decode_after_cache_miss(group)?,
                    (false, Some(op)) => self.decode_uncached_rows_observed(group, op.source())?,
                    (false, None) => self.decode_uncached_rows(group)?,
                };
                fill_candidates_from_decoded(candidates, snapshot, rows, &mut output);
            }
            Ok(output)
        })();
        self.lazy_counters
            .record_point_batch(ids.len(), touched_groups);
        if let Some(operation) = &operation {
            operation
                .counters()
                .record_point_batch(ids.len(), touched_groups);
        }
        result
    }

    fn lazy_visible_batch_group<const BY_GROUP: bool>(
        &self,
        (group, layout): (&GroupMetadata, &crate::model::V3GroupLayout),
        metadata: &crate::cache::SharedAuthorityMetadata,
        candidates: &[(usize, &ResourceId)],
        snapshot: CommitSeq,
        output: &mut [Option<LazyPhysicalRow>],
        operation: Option<&LazyReadOperationObserver>,
    ) -> Result<()> {
        self.lazy_counters
            .record_payload_available(layout.payload_logical_bytes);
        if let Some(operation) = operation {
            operation
                .counters()
                .record_payload_available(layout.payload_logical_bytes);
        }
        let decode = || {
            decode_authority_visible_headers_batch(
                metadata.columns().each_ref().map(Box::as_ref),
                layout.payload_logical_bytes,
                group.row_count,
                &self.limits,
                candidates,
                snapshot,
            )
        };
        let selected = match &metadata.sparse {
            Some(cache) if BY_GROUP => cache.select(candidates, snapshot, &self.limits, decode),
            _ => decode(),
        }?;
        if selected.is_empty() {
            return Ok(());
        }
        let mut page_reader = PayloadPageReader::new(
            Arc::clone(&self.source),
            self.region_start,
            Arc::clone(&layout.payload_pages),
            &self.limits,
            LazyReadScope::new(Arc::clone(&self.lazy_counters), operation.cloned()),
            self.codec_registry.page_codec_runtime().clone(),
            self.decoded_groups.read_memory().clone(),
        );
        if metadata.sparse.is_some() {
            PayloadPageReader::reuse_sparse_payloads(&mut page_reader, metadata);
        }
        for row in selected {
            output[row.output_index] = Some(LazyPhysicalRow::paged(
                row.header,
                Arc::clone(&page_reader),
                row.payload_range,
            ));
        }
        Ok(())
    }
    fn lazy_visible(
        &self,
        group: &GroupMetadata,
        layout: &crate::model::V3GroupLayout,
        id: &ResourceId,
        snapshot: CommitSeq,
    ) -> Result<Option<LazyPhysicalRow>> {
        let metadata = self.load_authority_metadata(group, layout, None)?;
        self.lazy_counters
            .record_payload_available(layout.payload_logical_bytes);
        let refs = metadata.columns().each_ref().map(Box::as_ref);
        let Some((header, range)) = decode_authority_visible_header(
            refs,
            layout.payload_logical_bytes,
            group.row_count,
            &self.limits,
            id,
            snapshot,
        )?
        else {
            return Ok(None);
        };
        let page_reader = PayloadPageReader::new(
            Arc::clone(&self.source),
            self.region_start,
            Arc::clone(&layout.payload_pages),
            &self.limits,
            LazyReadScope::new(Arc::clone(&self.lazy_counters), None),
            self.codec_registry.page_codec_runtime().clone(),
            self.decoded_groups.read_memory().clone(),
        );
        Ok(Some(LazyPhysicalRow::paged(header, page_reader, range)))
    }
    /// Whether this reader's entire registered working set fits its shared pool.
    /// This does not allocate or enlarge the cache budget.
    pub fn point_working_set_fits_cache(&self) -> bool {
        self.cache_can_hold_all()
    }

    pub fn point_candidate_group_count(&self, id: &ResourceId, snapshot: CommitSeq) -> usize {
        self.candidate_groups(id)
            .iter()
            .filter(|group| group.min_commit <= snapshot)
            .count()
    }

    /// Selects a point's visible version without reading v3 payload pages.
    ///
    /// A validated, already-decoded cache entry may be pinned; a miss never
    /// populates the full-row cache. Legacy v2 blocks require full verification.
    pub fn visible_lazy(
        &self,
        id: &ResourceId,
        snapshot: CommitSeq,
    ) -> Result<Option<LazyPhysicalRow>> {
        self.visible_lazy_with_lookup(&PointLookup::new(id), snapshot)
    }

    pub fn visible_lazy_with_lookup(
        &self,
        lookup: &PointLookup<'_>,
        snapshot: CommitSeq,
    ) -> Result<Option<LazyPhysicalRow>> {
        let id = lookup.id();
        for group in self
            .candidate_groups(id)
            .iter()
            .rev()
            .filter(|group| group.min_commit <= snapshot)
        {
            let candidate = if let Some(rows) = self.decoded_groups.get(&self.cache_key(group))? {
                visible_index_in_rows(&rows, id, snapshot)
                    .map(|index| LazyPhysicalRow::shared(rows, index))
            } else {
                if !self.filter_may_contain(group, lookup)? {
                    continue;
                }
                match &group.storage {
                    GroupStorage::V2 => {
                        let block = self.block(group)?;
                        decode_visible(&block, &self.limits, id, snapshot)?
                            .map(LazyPhysicalRow::inline)
                    }
                    GroupStorage::V3(layout) => self.lazy_visible(group, layout, id, snapshot)?,
                }
            };
            if candidate.is_some() {
                return Ok(candidate);
            }
        }
        Ok(None)
    }
}

fn visible_index_in_rows(
    rows: &[PhysicalRow],
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Option<usize> {
    if let [row] = rows {
        return (row.commit_seq <= snapshot && &row.resource_id == id).then_some(0);
    }
    // Decoded rows are strictly ordered by (ID, commit). The predecessor
    // may be absent or belong to the previous ID on an old snapshot.
    let end = rows.partition_point(|row| (&row.resource_id, row.commit_seq) <= (id, snapshot));
    let index = end.checked_sub(1)?;
    (&rows[index].resource_id == id).then_some(index)
}

fn fill_candidates_from_decoded<'a>(
    candidates: impl IntoIterator<Item = (usize, &'a ResourceId)>,
    snapshot: CommitSeq,
    rows: crate::cache::SharedDecodedRows,
    output: &mut [Option<LazyPhysicalRow>],
) {
    for (output_index, id) in candidates {
        // A newer group may already have supplied a row, including a tombstone.
        let slot = &mut output[output_index];
        if slot.is_none()
            && let Some(row_index) = visible_index_in_rows(&rows, id, snapshot)
        {
            *slot = Some(LazyPhysicalRow::shared(rows.clone(), row_index));
        }
    }
}

#[cfg(test)]
mod batch_tests;

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::{ColumnarLimits, PointFilterPolicy, RowGroupCachePool, RowOperation};

    fn row(seq: u64) -> crate::PhysicalRow {
        crate::PhysicalRow {
            resource_id: ResourceId::parse("history").unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: format!("type-{}", seq % 2),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![seq as u8; 8_193],
        }
    }

    fn id_row(id: &str, seq: u64, bytes: usize) -> crate::PhysicalRow {
        crate::PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: "batch".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![id.as_bytes()[0]; bytes],
        }
    }

    #[test]
    fn empty_point_entries_skip_source_and_shared_cache() {
        let limits = ColumnarLimits::default();
        let legacy = crate::codec::encode_v2_fixture(Vec::new(), &limits).unwrap();
        let (current, _) = SegmentReader::build(Vec::new(), limits.clone()).unwrap();
        let id = ResourceId::parse("知识/".repeat(128)).unwrap();
        let lookup = PointLookup::new(&id);
        for bytes in [legacy, current] {
            let reader = SegmentReader::open(bytes, limits.clone()).unwrap();
            let cache = reader.cache_usage().unwrap();
            let source = reader.source_usage();
            for snapshot in [CommitSeq(0), CommitSeq(u64::MAX)] {
                assert_eq!(reader.visible(&id, snapshot).unwrap(), None);
                assert_eq!(reader.visible_with_lookup(&lookup, snapshot).unwrap(), None);
            }
            assert_eq!(reader.cache_usage().unwrap(), cache);
            assert_eq!(reader.source_usage(), source);
        }
    }

    #[test]
    fn reused_lookup_returns_owned_history_without_pinning_or_skipping_a_group() {
        let old = id_row("key", 2, 8_193);
        let mut deleted = id_row("key", 4, 0);
        deleted.operation = RowOperation::Delete;
        let rows = vec![
            id_row("a", 1, 1),
            old.clone(),
            deleted.clone(),
            id_row("z", 1, 1),
        ];
        let lookup = PointLookup::new(&old.resource_id);
        for cached in [false, true] {
            let limits = ColumnarLimits {
                row_group_rows: 2,
                max_cached_row_groups: if cached { 2 } else { 1 },
                ..Default::default()
            };
            let legacy = crate::codec::encode_v2_fixture(rows.clone(), &limits).unwrap();
            let (current, _) = SegmentReader::build(rows.clone(), limits.clone()).unwrap();
            for bytes in [legacy, current] {
                let reader = SegmentReader::open(bytes, limits.clone()).unwrap();
                assert_eq!(reader.point_working_set_fits_cache(), cached);
                let read = |seq| reader.visible_with_lookup(&lookup, CommitSeq(seq)).unwrap();
                // The right group is admitted by z, but its version of key is too new.
                assert_eq!(
                    reader.point_candidate_group_count(lookup.id(), CommitSeq(2)),
                    2
                );
                let mut first = read(2).unwrap();
                assert_eq!(first, old);
                first.payload.fill(0);
                first.type_url.clear();
                let before = reader.cache_usage().unwrap();
                let source = reader.source_usage();
                assert_eq!(read(1), None);
                assert_eq!(read(3).as_ref(), Some(&old));
                assert_eq!(read(4).as_ref(), Some(&deleted));
                let retained = read(2).unwrap();
                let after = reader.cache_usage().unwrap();
                assert_eq!(after.pinned_groups, 0);
                if cached {
                    assert_eq!(after.hits - before.hits, 7);
                    assert_eq!(after.misses, before.misses);
                    assert_eq!(reader.source_usage(), source);
                } else {
                    // V3 may retain authority metadata in the same pool.
                    assert_eq!(after.groups, after.authority_metadata_entries);
                    assert_eq!(after.groups, usize::from(reader.format_major == 3));
                    assert_eq!(after.insertions, 0);
                    assert_eq!(after.hits, 0);
                }
                drop(reader);
                assert_eq!(retained, old);
            }
        }
    }

    #[test]
    fn single_group_point_bounds_preserve_snapshots_and_warm_cache_hits() {
        let prefix = "长前缀/".repeat(64);
        let (left, right) = (format!("{prefix}甲"), format!("{prefix}界"));
        assert!(left < right);
        let only = id_row(&left, 2, 3);
        let mut deleted = id_row(&left, 4, 0);
        deleted.operation = RowOperation::Delete;
        let keys = [
            prefix.clone(),
            format!("{prefix}乙"),
            left.clone(),
            format!("{left}~"),
            right.clone(),
            format!("{right}后"),
        ]
        .map(|key| ResourceId::parse(key).unwrap());
        let limits = ColumnarLimits::default();
        let mut checked = 0;
        let mut candidates = 0;
        for rows in [
            vec![only.clone()],
            vec![only.clone(), deleted],
            vec![only, id_row(&right, 3, 1)],
        ] {
            let legacy = SegmentReader::open(
                crate::codec::encode_v2_fixture(rows.clone(), &limits).unwrap(),
                limits.clone(),
            )
            .unwrap();
            let (_, current) = SegmentReader::build(rows.clone(), limits.clone()).unwrap();
            for reader in [legacy, current] {
                assert_eq!(reader.all_rows().unwrap(), rows);
                let before = reader.cache_usage().unwrap();
                let mut hits = 0;
                for seq in [0, 1, 2, 3, 4, u64::MAX] {
                    let snapshot = CommitSeq(seq);
                    for id in &keys {
                        let inside = rows[0].commit_seq <= snapshot
                            && rows[0].resource_id <= *id
                            && *id <= rows.last().unwrap().resource_id;
                        assert_eq!(
                            reader.point_candidate_group_count(id, snapshot),
                            usize::from(inside)
                        );
                        let expected = rows
                            .iter()
                            .rfind(|row| &row.resource_id == id && row.commit_seq <= snapshot)
                            .cloned();
                        assert_eq!(reader.visible(id, snapshot).unwrap(), expected);
                        let lazy = reader.visible_lazy(id, snapshot).unwrap();
                        assert_eq!(lazy.map(|row| row.materialize().unwrap()), expected);
                        checked += 1;
                        candidates += usize::from(inside);
                        hits += 2 * u64::from(inside);
                    }
                }
                let after = reader.cache_usage().unwrap();
                assert_eq!(after.hits - before.hits, hits);
                assert_eq!(after.misses, before.misses);
                assert_eq!(after.pinned_groups, 0);
            }
        }
        println!(
            "checked={checked} candidates={candidates} cache_hits={}",
            2 * candidates
        );
    }

    #[test]
    fn warm_batch_keeps_newer_winners_across_wide_gaps() {
        let ids: Vec<_> = (0..4096)
            .map(|i| ResourceId::parse(format!("中文-{i:04}")).unwrap())
            .collect();
        let refs: Vec<_> = ids.iter().collect();
        let mut rows = vec![
            id_row(ids[0].as_str(), 1, 8),
            id_row(ids[2048].as_str(), 1, 8),
            id_row(ids[2048].as_str(), 3, 0),
            id_row(ids[4095].as_str(), 1, 8),
        ];
        rows[2].operation = RowOperation::Delete;
        let limits = ColumnarLimits {
            row_group_rows: 2,
            ..Default::default()
        };
        let legacy = crate::codec::encode_v2_fixture(rows.clone(), &limits).unwrap();
        let (current, _) = SegmentReader::build(rows.clone(), limits.clone()).unwrap();
        for bytes in [legacy, current] {
            let cache = RowGroupCachePool::from_limits(&limits).unwrap();
            let reader =
                SegmentReader::open_with_cache(bytes, limits.clone(), cache.clone()).unwrap();
            assert_eq!(reader.all_rows().unwrap(), rows);
            let mut batches = Vec::new();
            for seq in [2, 3] {
                let before = cache.usage().unwrap();
                let observer = LazyReadOperationObserver::new();
                let batch = reader
                    .visible_lazy_batch_observed(&refs, CommitSeq(seq), None, observer.clone())
                    .unwrap();
                let receipt = observer.receipt();
                assert_eq!(receipt.source, Default::default());
                assert_eq!(receipt.lazy.point_batch_calls, 1);
                assert_eq!(receipt.lazy.point_batch_ids, 4096);
                assert_eq!(receipt.lazy.point_batch_groups, 2);
                assert_eq!(receipt.lazy.metadata_read_calls, 0);
                assert_eq!(receipt.lazy.payload_read_pages, 0);
                assert_eq!(cache.usage().unwrap().hits, before.hits + 2);
                assert_eq!(cache.usage().unwrap().pinned_groups, 2);
                batches.push(batch);
            }
            drop(reader);
            for (batch, middle) in batches.into_iter().zip([1, 2]) {
                assert_eq!(batch.len(), ids.len());
                for (index, selected) in batch.into_iter().enumerate() {
                    let expected = match index {
                        0 => Some(&rows[0]),
                        2048 => Some(&rows[middle]),
                        4095 => Some(&rows[3]),
                        _ => None,
                    };
                    assert_eq!(
                        selected.map(|r| r.materialize().unwrap()).as_ref(),
                        expected
                    );
                }
            }
            assert_eq!(cache.usage().unwrap().pinned_groups, 0);
        }
    }

    #[test]
    fn decoded_batch_skips_first_key_newer_than_snapshot() {
        let rows = vec![id_row("a", 3, 8), id_row("b", 1, 8)];
        let (_, reader) = SegmentReader::build(rows.clone(), ColumnarLimits::default()).unwrap();
        reader.all_rows().unwrap();
        let before = reader.cache_usage().unwrap();
        let ids = [&rows[0].resource_id, &rows[1].resource_id];
        let selected = reader.visible_lazy_batch(&ids, CommitSeq(2), None).unwrap();
        assert_eq!(reader.cache_usage().unwrap().hits, before.hits + 1);
        assert!(selected[0].is_none());
        assert_eq!(
            selected[1].as_ref().unwrap().materialize().unwrap(),
            rows[1]
        );
    }

    #[test]
    fn decoded_index_matches_reverse_scan_for_all_small_histories() {
        let prefix = "历史版本".repeat(32);
        let ids = ["a", "b", "c", "d", "e", "f", "g"]
            .map(|suffix| ResourceId::parse(format!("{prefix}{suffix}")).unwrap());
        let mut versions = Vec::new();
        for id in [&ids[1], &ids[3], &ids[5]] {
            for seq in [1, 3, u64::MAX] {
                let mut row = id_row(id.as_str(), seq, 1);
                if seq == 3 {
                    row.operation = RowOperation::Delete;
                    row.payload.clear();
                }
                versions.push(row);
            }
        }
        for mask in 0..1usize << versions.len() {
            let rows: Vec<_> = versions
                .iter()
                .enumerate()
                .filter(|(index, _)| mask & (1 << index) != 0)
                .map(|(_, row)| row.clone())
                .collect();
            for id in &ids {
                for seq in [0, 1, 2, 3, u64::MAX - 1, u64::MAX] {
                    let expected = rows
                        .iter()
                        .rposition(|row| &row.resource_id == id && row.commit_seq.0 <= seq);
                    assert_eq!(
                        visible_index_in_rows(&rows, id, CommitSeq(seq)),
                        expected,
                        "mask {mask}, id {id:?}, snapshot {seq}"
                    );
                }
            }
        }
    }

    #[test]
    fn decoded_first_key_miss_and_neighbor_tombstone_agree_across_readers() {
        let mut rows = vec![
            id_row("a", 5, 8),
            id_row("b", 1, 8),
            id_row("b", 3, 0),
            id_row("d", 2, 8),
        ];
        rows[2].operation = RowOperation::Delete;
        let ids = ["a", "b", "c", "d"].map(|id| ResourceId::parse(id).unwrap());
        let refs = ids.each_ref();
        for cached in [false, true] {
            let limits = ColumnarLimits {
                row_group_rows: 4,
                max_cached_row_group_bytes: if cached { 1024 * 1024 } else { 1 },
                ..Default::default()
            };
            let legacy = SegmentReader::open(
                crate::codec::encode_v2_fixture(rows.clone(), &limits).unwrap(),
                limits.clone(),
            )
            .unwrap();
            let (_, current) = SegmentReader::build(rows.clone(), limits).unwrap();
            for reader in [&legacy, &current] {
                if cached {
                    reader.all_rows().unwrap();
                }
                for seq in [0, 1, 2, 3, 4, 5, u64::MAX] {
                    let snapshot = CommitSeq(seq);
                    let batch = reader.visible_lazy_batch(&refs, snapshot, None).unwrap();
                    for (id, selected) in ids.iter().zip(batch) {
                        let expected = rows
                            .iter()
                            .rfind(|row| &row.resource_id == id && row.commit_seq <= snapshot)
                            .cloned();
                        assert_eq!(reader.visible(id, snapshot).unwrap(), expected);
                        let lazy = reader.visible_lazy(id, snapshot).unwrap();
                        assert_eq!(lazy.map(|r| r.materialize().unwrap()), expected);
                        assert_eq!(selected.map(|r| r.materialize().unwrap()), expected);
                    }
                }
            }
        }
    }

    #[test]
    fn lazy_batch_reads_group_metadata_and_shared_payload_extent_once() {
        let config = ColumnarLimits {
            row_group_rows: 16,
            max_cached_row_group_bytes: 1,
            payload_page_bytes: 32 * 1024,
            point_filter: PointFilterPolicy::blocked_bloom12(),
            ..Default::default()
        };
        let rows = ["a", "b", "c", "d"]
            .into_iter()
            .map(|id| id_row(id, 1, 4_096))
            .collect::<Vec<_>>();
        let (_, reader) = SegmentReader::build(rows.clone(), config).unwrap();
        let ids = ["a", "b", "c", "missing"].map(|id| ResourceId::parse(id).unwrap());
        let selected = reader
            .visible_lazy_batch(&ids.iter().collect::<Vec<_>>(), CommitSeq(1), None)
            .unwrap();
        assert_eq!(reader.lazy_usage().metadata_read_calls, 1);
        assert_eq!(reader.lazy_usage().payload_read_pages, 0);
        let actual =
            LazyPhysicalRow::materialize_optional_batch(selected, 1_000_000, None).unwrap();
        assert_eq!(actual[0], Some(rows[0].clone()));
        assert_eq!(actual[1], Some(rows[1].clone()));
        assert_eq!(actual[2], Some(rows[2].clone()));
        assert_eq!(actual[3], None);
        let usage = reader.lazy_usage();
        assert_eq!(usage.point_batch_calls, 1);
        assert_eq!(usage.point_batch_ids, 4);
        assert_eq!(usage.point_batch_groups, 1);
        assert_eq!(usage.metadata_read_calls, 1);
        assert_eq!(usage.payload_read_extents, 1);
        assert_eq!(usage.payload_read_pages, 1);
        assert!(usage.payload_extent_cache_hits >= 2);
        assert_eq!(reader.point_filter_usage().probes, 3);

        let selected = reader
            .visible_lazy_batch(&ids.iter().collect::<Vec<_>>(), CommitSeq(1), None)
            .unwrap();
        let before = reader.lazy_usage();
        assert_eq!(
            LazyPhysicalRow::materialize_optional_batch(selected, 1, None)
                .unwrap_err()
                .code,
            "COLUMNAR_LIMIT"
        );
        assert_eq!(
            reader.lazy_usage().payload_read_pages,
            before.payload_read_pages
        );
    }

    #[test]
    fn lazy_batches_reuse_bounded_authority_metadata_without_source_reads() {
        let config = ColumnarLimits {
            row_group_rows: 16,
            max_cached_row_group_bytes: 4 * 1024,
            payload_page_bytes: 32 * 1024,
            point_filter: PointFilterPolicy::Off,
            ..Default::default()
        };
        let rows = ["a", "b", "c", "d"]
            .into_iter()
            .map(|id| id_row(id, 1, 4_096))
            .collect::<Vec<_>>();
        let (_, reader) = SegmentReader::build(rows, config).unwrap();
        assert!(!reader.point_working_set_fits_cache());
        let ids = ["a", "b", "c"].map(|id| ResourceId::parse(id).unwrap());
        let references = ids.iter().collect::<Vec<_>>();
        let first_operation = LazyReadOperationObserver::new();
        drop(
            reader
                .visible_lazy_batch_observed(
                    &references,
                    CommitSeq(1),
                    None,
                    first_operation.clone(),
                )
                .unwrap(),
        );
        let first = first_operation.receipt();
        assert_eq!(first.lazy.metadata_read_calls, 1);
        assert_eq!(first.source.resident_calls, 1);
        let second_operation = LazyReadOperationObserver::new();
        drop(
            reader
                .visible_lazy_batch_observed(
                    &references,
                    CommitSeq(1),
                    None,
                    second_operation.clone(),
                )
                .unwrap(),
        );
        let second = second_operation.receipt();
        assert_eq!(second.lazy.metadata_read_calls, 0);
        assert_eq!(second.source.resident_calls, 0);
        assert_eq!(second.source.source_calls, 0);
        assert_eq!(reader.lazy_usage().metadata_read_calls, 1);
        let usage = reader.cache_usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.authority_metadata_entries, 1);
        assert_eq!(usage.authority_metadata_misses, 1);
        assert_eq!(usage.authority_metadata_hits, 1);
        assert_eq!(usage.authority_metadata_insertions, 1);
        assert!(usage.authority_metadata_bytes <= 4 * 1024);
    }

    #[test]
    fn lazy_batch_requires_strict_order_and_honors_deadline() {
        let (_, reader) = SegmentReader::build(
            vec![id_row("a", 1, 16), id_row("b", 1, 16)],
            ColumnarLimits::default(),
        )
        .unwrap();
        let a = ResourceId::parse("a").unwrap();
        let b = ResourceId::parse("b").unwrap();
        for ids in [vec![&b, &a], vec![&a, &a]] {
            assert_eq!(
                reader
                    .visible_lazy_batch(&ids, CommitSeq(1), None)
                    .unwrap_err()
                    .code,
                "COLUMNAR_LIMIT"
            );
        }
        assert_eq!(
            reader
                .visible_lazy_batch(
                    &[&a],
                    CommitSeq(1),
                    Some(cognivium_common::Deadline::after(Duration::ZERO)),
                )
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
    }

    #[test]
    fn lazy_batch_does_not_read_an_unrequested_page_gap() {
        let config = ColumnarLimits {
            row_group_rows: 16,
            max_cached_row_group_bytes: 1,
            payload_page_bytes: 4_096,
            ..Default::default()
        };
        let rows = ["a", "b", "c", "d"]
            .into_iter()
            .map(|id| id_row(id, 1, 4_096))
            .collect::<Vec<_>>();
        let (_, reader) = SegmentReader::build(rows.clone(), config).unwrap();
        let ids = ["a", "c"].map(|id| ResourceId::parse(id).unwrap());
        let selected = reader
            .visible_lazy_batch(&ids.iter().collect::<Vec<_>>(), CommitSeq(1), None)
            .unwrap();
        let actual =
            LazyPhysicalRow::materialize_optional_batch(selected, 1_000_000, None).unwrap();
        assert_eq!(actual, vec![Some(rows[0].clone()), Some(rows[2].clone())]);
        let usage = reader.lazy_usage();
        assert_eq!(usage.payload_read_pages, 2);
        assert_eq!(usage.payload_read_extents, 2);
        assert_eq!(usage.payload_read_bytes, 8_192);
    }

    #[test]
    fn deferred_point_crosses_groups_without_materializing_losers() {
        let config = ColumnarLimits {
            row_group_rows: 1,
            ..Default::default()
        };
        let (_, reader) = SegmentReader::build((1..=8).map(row).collect(), config).unwrap();
        let id = ResourceId::parse("history").unwrap();
        let lazy = reader.visible_lazy(&id, CommitSeq(7)).unwrap().unwrap();
        assert_eq!(lazy.header().commit_seq, CommitSeq(7));
        assert_eq!(reader.lazy_usage().metadata_read_calls, 1);
        assert_eq!(reader.lazy_usage().payload_read_pages, 0);
        assert_eq!(reader.cache_usage().unwrap().insertions, 0);
        assert_eq!(lazy.materialize().unwrap(), row(7));
        assert_eq!(reader.lazy_usage().payload_materializations, 1);
    }

    #[test]
    fn existing_cache_is_pinned_without_payload_clone_during_selection() {
        let config = ColumnarLimits::default();
        let cache = RowGroupCachePool::from_limits(&config).unwrap();
        let (bytes, _) = SegmentReader::build((1..=3).map(row).collect(), config.clone()).unwrap();
        let reader = SegmentReader::open_with_cache(bytes, config, cache.clone()).unwrap();
        reader.all_rows().unwrap();
        let lazy = reader
            .visible_lazy(&ResourceId::parse("history").unwrap(), CommitSeq(2))
            .unwrap()
            .unwrap();
        assert_eq!(lazy.header().commit_seq, CommitSeq(2));
        assert_eq!(cache.usage().unwrap().pinned_groups, 1);
        assert_eq!(reader.lazy_usage(), Default::default());
        drop(reader);
        assert_eq!(lazy.materialize().unwrap(), row(2));
        assert_eq!(
            crate::LazyPhysicalRow::materialize_batch(vec![lazy]).unwrap(),
            vec![row(2)]
        );
        assert_eq!(cache.usage().unwrap().pinned_groups, 0);
    }

    #[test]
    fn legacy_and_current_point_headers_agree_at_every_snapshot() {
        let config = ColumnarLimits {
            row_group_rows: 1,
            ..Default::default()
        };
        let mut rows = (1..=6).map(row).collect::<Vec<_>>();
        rows[2].operation = RowOperation::Delete;
        rows[2].payload.clear();
        let bytes = crate::codec::encode_v2_fixture(rows.clone(), &config).unwrap();
        let legacy = SegmentReader::open(bytes, config.clone()).unwrap();
        let (_, current) = SegmentReader::build(rows.clone(), config).unwrap();
        for snapshot in 0..=7 {
            let expected = rows
                .iter()
                .rfind(|row| row.commit_seq.0 <= snapshot)
                .cloned();
            for reader in [&legacy, &current] {
                let actual = reader
                    .visible_lazy(&ResourceId::parse("history").unwrap(), CommitSeq(snapshot))
                    .unwrap()
                    .map(|row| row.materialize().unwrap());
                assert_eq!(actual, expected);
            }
        }
        // Both deferred representations are safe to share and consume across threads.
        let shared = Arc::new(
            current
                .visible_lazy(&ResourceId::parse("history").unwrap(), CommitSeq(6))
                .unwrap()
                .unwrap(),
        );
        let child = Arc::clone(&shared);
        assert_eq!(
            std::thread::spawn(move || child.materialize().unwrap())
                .join()
                .unwrap(),
            row(6)
        );
        assert_eq!(shared.materialize().unwrap(), row(6));
    }

    #[test]
    fn reversed_groups_use_conservative_bounds_for_mixed_neighbor_histories() {
        // The right neighbor resets min_commit to 1 in the last history group.
        // That group must not terminate an old snapshot's search with a miss.
        let mut rows = (2..=130).step_by(2).map(row).collect::<Vec<_>>();
        rows[21].operation = RowOperation::Delete;
        rows[21].payload.clear();
        for id in ["before", "later"] {
            let mut value = row(1);
            value.resource_id = ResourceId::parse(id).unwrap();
            rows.push(value);
        }
        rows.sort_by(|a, b| (&a.resource_id, a.commit_seq).cmp(&(&b.resource_id, b.commit_seq)));
        for compression in [
            crate::PayloadCompression::Raw,
            crate::PayloadCompression::AdaptiveZstdLevel1,
        ] {
            for cached in [false, true] {
                let config = ColumnarLimits {
                    row_group_rows: 3,
                    max_cached_row_group_bytes: if cached { 8 * 1024 * 1024 } else { 1 },
                    payload_compression: compression,
                    ..Default::default()
                };
                let legacy = SegmentReader::open(
                    crate::codec::encode_v2_fixture(rows.clone(), &config).unwrap(),
                    config.clone(),
                )
                .unwrap();
                let (_, current) = SegmentReader::build(rows.clone(), config).unwrap();
                for reader in [&legacy, &current] {
                    if cached {
                        reader.all_rows().unwrap();
                    }
                    for id in ["before", "history", "inside-gap", "later", "missing"] {
                        let id = ResourceId::parse(id).unwrap();
                        for seq in [0, 1, 2, 3, 42, 43, 44, 45, 129, 130, u64::MAX] {
                            let expected = rows
                                .iter()
                                .rfind(|row| row.resource_id == id && row.commit_seq.0 <= seq)
                                .cloned();
                            assert_eq!(reader.visible(&id, CommitSeq(seq)).unwrap(), expected);
                            assert_eq!(
                                reader
                                    .visible_lazy(&id, CommitSeq(seq))
                                    .unwrap()
                                    .map(|row| row.materialize().unwrap()),
                                expected
                            );
                        }
                    }
                    let batch_ids = ["before", "history", "inside-gap", "later", "missing"]
                        .map(|id| ResourceId::parse(id).unwrap());
                    let references = batch_ids.iter().collect::<Vec<_>>();
                    for seq in [0, 1, 42, 43, 44, 129, 130, u64::MAX] {
                        let expected = batch_ids
                            .iter()
                            .map(|id| {
                                rows.iter()
                                    .rfind(|row| row.resource_id == *id && row.commit_seq.0 <= seq)
                                    .cloned()
                            })
                            .collect::<Vec<_>>();
                        let selected = reader
                            .visible_lazy_batch(&references, CommitSeq(seq), None)
                            .unwrap();
                        assert_eq!(
                            LazyPhysicalRow::materialize_optional_batch(
                                selected,
                                usize::MAX,
                                None,
                            )
                            .unwrap(),
                            expected
                        );
                    }
                }
            }
        }
    }
}
