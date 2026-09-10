use cognivium_common::Result;
use cognivium_types::{CommitSeq, ResourceId};

use std::sync::Arc;

use super::{SegmentReader, corrupt};
use crate::PointLookup;
use crate::codec::{decode_authority_visible_header, decode_visible};
use crate::format_v3;
use crate::lazy::{LazyPhysicalRow, PayloadPageReader};
use crate::model::{GroupMetadata, GroupStorage, PhysicalRow};

impl SegmentReader {
    pub fn visible(&self, id: &ResourceId, snapshot: CommitSeq) -> Result<Option<PhysicalRow>> {
        self.visible_with_lookup(&PointLookup::new(id), snapshot)
    }

    pub fn visible_with_lookup(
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
        let cache_decoded_groups = self.cache_can_hold_all();
        for group in groups {
            let candidate = if cache_decoded_groups {
                let rows = if let Some(rows) = self.decoded_groups.get(&self.cache_key(group))? {
                    rows
                } else {
                    if !self.filter_may_contain(group, lookup)? {
                        continue;
                    }
                    self.decode_after_cache_miss(group)?
                };
                visible_in_rows(&rows, id, snapshot).cloned()
            } else {
                if !self.filter_may_contain(group, lookup)? {
                    continue;
                }
                match &group.storage {
                    GroupStorage::V2 => {
                        let block = self.block(group)?;
                        decode_visible(&block, &self.limits, id, snapshot)?
                    }
                    GroupStorage::V3(layout) => self
                        .lazy_visible(group, layout, id, snapshot)?
                        .map(|row| row.materialize())
                        .transpose()?,
                }
            };
            if candidate.is_some() {
                // Open verified strict (ID, commit) order across all groups.
                return Ok(candidate);
            }
        }
        Ok(None)
    }
    fn lazy_visible(
        &self,
        group: &GroupMetadata,
        layout: &crate::model::V3GroupLayout,
        id: &ResourceId,
        snapshot: CommitSeq,
    ) -> Result<Option<LazyPhysicalRow>> {
        let metadata_bytes = layout.columns[7]
            .range
            .end
            .checked_sub(layout.columns[0].range.start)
            .ok_or_else(|| corrupt("point metadata extent range is invalid"))?;
        let _metadata = self
            .decoded_groups
            .read_memory()
            .reserve_lazy_decode(metadata_bytes)?;
        let columns = format_v3::read_lazy_metadata_columns(
            self.source.as_ref(),
            self.region_start,
            layout,
            &self.limits,
            self.decoded_groups.read_memory(),
        )?;
        self.lazy_counters.record_metadata(1, metadata_bytes);
        self.lazy_counters
            .record_payload_available(layout.payload_logical_bytes);
        let refs = columns.each_ref().map(Vec::as_slice);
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
            Arc::clone(&self.lazy_counters),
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
                visible_in_rows(&rows, id, snapshot).map(|row| {
                    let index = rows.partition_point(|candidate| {
                        (&candidate.resource_id, candidate.commit_seq)
                            < (&row.resource_id, row.commit_seq)
                    });
                    LazyPhysicalRow::shared(rows.clone(), index)
                })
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

fn visible_in_rows<'a>(
    rows: &'a [PhysicalRow],
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Option<&'a PhysicalRow> {
    let first = rows.partition_point(|row| row.resource_id.as_str() < id.as_str());
    let after = rows[first..].partition_point(|row| row.resource_id.as_str() == id.as_str());
    let matching = &rows[first..first + after];
    let visible_end = matching.partition_point(|row| row.commit_seq <= snapshot);
    matching.get(..visible_end).and_then(|rows| rows.last())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{ColumnarLimits, RowGroupCachePool, RowOperation};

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
                }
            }
        }
    }
}
