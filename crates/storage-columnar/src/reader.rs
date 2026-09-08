use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use cognivium_common::{Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

use crate::codec::{
    decode_group, decode_visible, decoded_rows_estimate, encode, encode_sorted, parse,
};
use crate::model::{ColumnarLimits, GroupMetadata, PhysicalRow, RowOperation};

#[derive(Debug, Clone)]
pub struct SegmentReader {
    bytes: Arc<[u8]>,
    limits: ColumnarLimits,
    groups: Arc<[GroupMetadata]>,
    row_count: usize,
    min_commit: CommitSeq,
    max_commit: CommitSeq,
    decoded_estimated_bytes: usize,
    decoded_groups: Arc<Mutex<RowGroupCache>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RowGroupCacheUsage {
    pub groups: usize,
    pub estimated_bytes: usize,
    pub evictions: u64,
}

#[derive(Debug)]
struct CacheEntry {
    rows: Arc<[PhysicalRow]>,
    estimated_bytes: usize,
    last_access: u64,
}

#[derive(Debug, Default)]
struct RowGroupCache {
    entries: BTreeMap<usize, CacheEntry>,
    estimated_bytes: usize,
    logical_clock: u64,
    evictions: u64,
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
        let parsed = parse(&bytes, &limits)?;
        Ok(Self {
            bytes: Arc::from(bytes),
            limits,
            groups: Arc::from(parsed.groups),
            row_count: parsed.row_count,
            min_commit: parsed.min_commit,
            max_commit: parsed.max_commit,
            decoded_estimated_bytes: parsed.decoded_estimated_bytes,
            decoded_groups: Arc::new(Mutex::new(RowGroupCache::default())),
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

    pub fn encoded_bytes(&self) -> Arc<[u8]> {
        self.bytes.clone()
    }

    pub fn cache_usage(&self) -> Result<RowGroupCacheUsage> {
        let cache = self.decoded_groups.lock().map_err(|_| lock_error())?;
        Ok(RowGroupCacheUsage {
            groups: cache.entries.len(),
            estimated_bytes: cache.estimated_bytes,
            evictions: cache.evictions,
        })
    }

    pub fn verify(&self) -> Result<()> {
        parse(&self.bytes, &self.limits).map(|_| ())
    }

    pub fn all_rows(&self) -> Result<Vec<PhysicalRow>> {
        let mut rows = Vec::with_capacity(self.row_count);
        for group in self.groups.iter() {
            rows.extend(self.decode(group)?.iter().cloned());
        }
        Ok(rows)
    }

    pub fn cursor(&self) -> SegmentCursor {
        SegmentCursor {
            reader: self.clone(),
            cache_decoded_groups: self.cache_can_hold_all(),
            group_index: 0,
            rows: CursorRows::Empty,
        }
    }

    pub fn visible(&self, id: &ResourceId, snapshot: CommitSeq) -> Result<Option<PhysicalRow>> {
        let mut visible = None;
        for group in self.groups.iter().filter(|group| {
            group.min_id.as_str() <= id.as_str()
                && id.as_str() <= group.max_id.as_str()
                && group.min_commit <= snapshot
        }) {
            let candidate = if let Some(rows) = self.cached(group)? {
                visible_in_rows(&rows, id, snapshot).cloned()
            } else if self.cache_can_hold_all() {
                let rows = self.decode(group)?;
                visible_in_rows(&rows, id, snapshot).cloned()
            } else {
                let block = &self.bytes[group.offset..group.offset + group.length];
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
        for group in self
            .groups
            .iter()
            .filter(|group| group.min_commit <= snapshot)
        {
            if self.cache_can_hold_all() {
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
        if let Some(rows) = self.cached(group)? {
            return Ok(rows);
        }
        let block = &self.bytes[group.offset..group.offset + group.length];
        let decoded: Arc<[PhysicalRow]> = Arc::from(
            decode_group(block, &self.limits, group.offset, group.first_row)
                .map(|(_, rows)| rows)?,
        );
        let estimated_bytes = decoded_rows_estimate(&decoded)?;
        if estimated_bytes > self.limits.max_cached_row_group_bytes {
            return Ok(decoded);
        }
        let mut cache = self.decoded_groups.lock().map_err(|_| lock_error())?;
        let access = cache.next_access()?;
        if let Some(entry) = cache.entries.get_mut(&group.first_row) {
            entry.last_access = access;
            return Ok(entry.rows.clone());
        }
        while cache.entries.len() >= self.limits.max_cached_row_groups
            || cache
                .estimated_bytes
                .checked_add(estimated_bytes)
                .is_none_or(|bytes| bytes > self.limits.max_cached_row_group_bytes)
        {
            cache.evict_oldest()?;
        }
        cache.estimated_bytes = cache
            .estimated_bytes
            .checked_add(estimated_bytes)
            .ok_or_else(|| cache_error("row-group cache byte count overflow"))?;
        cache.entries.insert(
            group.first_row,
            CacheEntry {
                rows: decoded.clone(),
                estimated_bytes,
                last_access: access,
            },
        );
        Ok(decoded)
    }

    fn cached(&self, group: &GroupMetadata) -> Result<Option<Arc<[PhysicalRow]>>> {
        let mut cache = self.decoded_groups.lock().map_err(|_| lock_error())?;
        let access = cache.next_access()?;
        Ok(cache.entries.get_mut(&group.first_row).map(|entry| {
            entry.last_access = access;
            entry.rows.clone()
        }))
    }

    fn decode_uncached_rows(&self, group: &GroupMetadata) -> Result<Vec<PhysicalRow>> {
        let block = &self.bytes[group.offset..group.offset + group.length];
        decode_group(block, &self.limits, group.offset, group.first_row).map(|(_, rows)| rows)
    }

    fn cache_can_hold_all(&self) -> bool {
        self.groups.len() <= self.limits.max_cached_row_groups
            && self.decoded_estimated_bytes <= self.limits.max_cached_row_group_bytes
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

impl RowGroupCache {
    fn next_access(&mut self) -> Result<u64> {
        self.logical_clock = self
            .logical_clock
            .checked_add(1)
            .ok_or_else(|| cache_error("row-group cache logical clock exhausted"))?;
        Ok(self.logical_clock)
    }

    fn evict_oldest(&mut self) -> Result<()> {
        let oldest = self
            .entries
            .iter()
            .min_by_key(|(first_row, entry)| (entry.last_access, **first_row))
            .map(|(first_row, _)| *first_row)
            .ok_or_else(|| cache_error("row-group cache cannot satisfy its byte limit"))?;
        let entry = self
            .entries
            .remove(&oldest)
            .ok_or_else(|| cache_error("row-group cache entry disappeared"))?;
        self.estimated_bytes = self
            .estimated_bytes
            .checked_sub(entry.estimated_bytes)
            .ok_or_else(|| cache_error("row-group cache byte count underflow"))?;
        self.evictions = self
            .evictions
            .checked_add(1)
            .ok_or_else(|| cache_error("row-group cache eviction counter exhausted"))?;
        Ok(())
    }
}

fn cache_error(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CACHE_LIMIT", message)
}

#[derive(Debug)]
pub struct SegmentCursor {
    reader: SegmentReader,
    cache_decoded_groups: bool,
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
            self.rows = if self.cache_decoded_groups {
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

fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "columnar row-group cache lock poisoned")
}
