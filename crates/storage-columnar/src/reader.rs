use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

use crate::cache::{
    RowGroupCacheKey, RowGroupCachePool, RowGroupCacheRegistration, RowGroupCacheUsage,
};
use crate::codec::{
    decode_group, decode_visible, decoded_rows_estimate, encode, encode_sorted, parse,
};
use crate::model::{ColumnarLimits, GroupMetadata, PhysicalRow, RowOperation};

#[derive(Debug, Clone)]
pub struct SegmentReader {
    source: Arc<[u8]>,
    region_start: usize,
    region_end: usize,
    limits: ColumnarLimits,
    groups: Arc<[GroupMetadata]>,
    row_count: usize,
    min_commit: CommitSeq,
    max_commit: CommitSeq,
    content_digest: [u8; 32],
    decoded_groups: RowGroupCachePool,
    _cache_registration: Arc<RowGroupCacheRegistration>,
}

impl SegmentReader {
    pub fn build(rows: Vec<PhysicalRow>, limits: ColumnarLimits) -> Result<(Vec<u8>, Self)> {
        let bytes = encode(rows, &limits)?;
        let reader = Self::open(bytes.clone(), limits)?;
        Ok((bytes, reader))
    }

    pub fn build_sorted(rows: Vec<PhysicalRow>, limits: ColumnarLimits) -> Result<(Vec<u8>, Self)> {
        let bytes = encode_sorted(rows, &limits)?;
        let reader = Self::open(bytes.clone(), limits)?;
        Ok((bytes, reader))
    }

    pub fn open(bytes: Vec<u8>, limits: ColumnarLimits) -> Result<Self> {
        let cache = RowGroupCachePool::from_limits(&limits)?;
        Self::open_with_cache(bytes, limits, cache)
    }

    pub fn open_with_cache(
        bytes: Vec<u8>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
    ) -> Result<Self> {
        let source: Arc<[u8]> = Arc::from(bytes);
        let length = source.len();
        Self::open_shared_region_with_cache(source, 0..length, limits, cache)
    }

    pub fn open_shared_region_with_cache(
        source: Arc<[u8]>,
        region: Range<usize>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
    ) -> Result<Self> {
        let bytes = source
            .get(region.clone())
            .ok_or_else(|| corrupt("columnar segment region is outside its source"))?;
        let parsed = parse(bytes, &limits)?;
        let cache_registration = cache.register_segment(
            parsed.content_digest,
            parsed.groups.len(),
            parsed.decoded_estimated_bytes,
        )?;
        Ok(Self {
            source,
            region_start: region.start,
            region_end: region.end,
            limits,
            groups: Arc::from(parsed.groups),
            row_count: parsed.row_count,
            min_commit: parsed.min_commit,
            max_commit: parsed.max_commit,
            content_digest: parsed.content_digest,
            decoded_groups: cache,
            _cache_registration: cache_registration,
        })
    }

    pub const fn row_count(&self) -> usize {
        self.row_count
    }

    pub const fn min_commit(&self) -> CommitSeq {
        self.min_commit
    }

    pub const fn max_commit(&self) -> CommitSeq {
        self.max_commit
    }

    pub fn resource_range(&self) -> Option<(&str, &str)> {
        Some((
            self.groups.first()?.min_id.as_str(),
            self.groups.last()?.max_id.as_str(),
        ))
    }

    pub fn cache_usage(&self) -> Result<RowGroupCacheUsage> {
        self.decoded_groups.usage()
    }

    pub fn verify(&self) -> Result<()> {
        parse(self.bytes(), &self.limits).map(|_| ())
    }

    pub fn all_rows(&self) -> Result<Vec<PhysicalRow>> {
        let mut rows = Vec::with_capacity(self.row_count);
        let cache_decoded_groups = self.cache_can_hold_all();
        for group in self.groups.iter() {
            if cache_decoded_groups {
                rows.extend(self.decode(group)?.iter().cloned());
            } else {
                rows.extend(self.decode_uncached_rows(group)?);
            }
        }
        Ok(rows)
    }

    pub fn cursor(&self) -> SegmentCursor {
        SegmentCursor {
            reader: self.clone(),
            cache_decoded_groups: None,
            group_index: 0,
            rows: CursorRows::Empty,
        }
    }

    pub fn visible(&self, id: &ResourceId, snapshot: CommitSeq) -> Result<Option<PhysicalRow>> {
        let mut visible = None;
        let cache_decoded_groups = self.cache_can_hold_all();
        for group in self
            .candidate_groups(id)
            .iter()
            .filter(|group| group.min_commit <= snapshot)
        {
            let candidate = if cache_decoded_groups {
                let rows = self.decode(group)?;
                visible_in_rows(&rows, id, snapshot).cloned()
            } else {
                let block = self.block(group)?;
                decode_visible(block, &self.limits, id, snapshot)?
            };
            if let Some(row) = candidate
                && visible
                    .as_ref()
                    .is_none_or(|current: &PhysicalRow| current.commit_seq < row.commit_seq)
            {
                visible = Some(row);
            }
        }
        Ok(visible)
    }

    pub fn visible_rows(&self, snapshot: CommitSeq) -> Result<Vec<PhysicalRow>> {
        let mut visible = BTreeMap::<ResourceId, PhysicalRow>::new();
        let cache_decoded_groups = self.cache_can_hold_all();
        for group in self
            .groups
            .iter()
            .filter(|group| group.min_commit <= snapshot)
        {
            if cache_decoded_groups {
                for row in self
                    .decode(group)?
                    .iter()
                    .filter(|row| row.commit_seq <= snapshot)
                {
                    visible.insert(row.resource_id.clone(), row.clone());
                }
            } else {
                for row in self.decode_uncached_rows(group)? {
                    if row.commit_seq <= snapshot {
                        visible.insert(row.resource_id.clone(), row);
                    }
                }
            }
        }
        Ok(visible.into_values().collect())
    }

    pub fn visible_puts_of_type(
        &self,
        type_url: &str,
        snapshot: CommitSeq,
    ) -> Result<Vec<PhysicalRow>> {
        Ok(self
            .visible_rows(snapshot)?
            .into_iter()
            .filter(|row| row.operation == RowOperation::Put && row.type_url == type_url)
            .collect())
    }

    fn decode(&self, group: &GroupMetadata) -> Result<Arc<[PhysicalRow]>> {
        let key = self.cache_key(group);
        if let Some(rows) = self.decoded_groups.get(&key)? {
            return Ok(rows);
        }
        let block = self.block(group)?;
        let decoded: Arc<[PhysicalRow]> = Arc::from(
            decode_group(block, &self.limits, group.offset, group.first_row)
                .map(|(_, rows)| rows)?,
        );
        let estimated_bytes = decoded_rows_estimate(&decoded)?;
        self.decoded_groups
            .insert_or_get(key, decoded, estimated_bytes)
    }

    fn decode_uncached_rows(&self, group: &GroupMetadata) -> Result<Vec<PhysicalRow>> {
        let block = self.block(group)?;
        decode_group(block, &self.limits, group.offset, group.first_row).map(|(_, rows)| rows)
    }

    fn cache_can_hold_all(&self) -> bool {
        self.decoded_groups.registered_set_fits()
    }

    fn candidate_groups(&self, id: &ResourceId) -> &[GroupMetadata] {
        let target = id.as_str();
        let start = self
            .groups
            .partition_point(|group| group.max_id.as_str() < target);
        let remaining = &self.groups[start..];
        let length = remaining.partition_point(|group| group.min_id.as_str() <= target);
        &remaining[..length]
    }

    fn cache_key(&self, group: &GroupMetadata) -> RowGroupCacheKey {
        RowGroupCacheKey {
            segment_digest: self.content_digest,
            first_row: group.first_row,
        }
    }

    fn bytes(&self) -> &[u8] {
        &self.source[self.region_start..self.region_end]
    }

    fn block(&self, group: &GroupMetadata) -> Result<&[u8]> {
        let start = self
            .region_start
            .checked_add(group.offset)
            .ok_or_else(|| corrupt("row group source offset overflow"))?;
        let end = start
            .checked_add(group.length)
            .filter(|end| *end <= self.region_end)
            .ok_or_else(|| corrupt("row group source range is invalid"))?;
        self.source
            .get(start..end)
            .ok_or_else(|| corrupt("row group source is truncated"))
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

#[derive(Debug)]
pub struct SegmentCursor {
    reader: SegmentReader,
    cache_decoded_groups: Option<bool>,
    group_index: usize,
    rows: CursorRows,
}

#[derive(Debug)]
enum CursorRows {
    Empty,
    Shared {
        rows: Arc<[PhysicalRow]>,
        index: usize,
    },
    Owned(std::vec::IntoIter<PhysicalRow>),
}

impl SegmentCursor {
    pub fn next_row(&mut self) -> Result<Option<PhysicalRow>> {
        loop {
            match &mut self.rows {
                CursorRows::Shared { rows, index } => {
                    if let Some(row) = rows.get(*index) {
                        *index += 1;
                        return Ok(Some(row.clone()));
                    }
                }
                CursorRows::Owned(rows) => {
                    if let Some(row) = rows.next() {
                        return Ok(Some(row));
                    }
                }
                CursorRows::Empty => {}
            }
            let Some(group) = self.reader.groups.get(self.group_index) else {
                return Ok(None);
            };
            let cache_decoded_groups = match self.cache_decoded_groups {
                Some(value) => value,
                None => {
                    let value = self.reader.cache_can_hold_all();
                    self.cache_decoded_groups = Some(value);
                    value
                }
            };
            self.rows = if cache_decoded_groups {
                CursorRows::Shared {
                    rows: self.reader.decode(group)?,
                    index: 0,
                }
            } else {
                CursorRows::Owned(self.reader.decode_uncached_rows(group)?.into_iter())
            };
            self.group_index += 1;
        }
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}
