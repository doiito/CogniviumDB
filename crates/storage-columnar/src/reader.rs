use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

use crate::cache::{
    RowGroupCacheKey, RowGroupCachePool, RowGroupCacheRegistration, RowGroupCacheUsage,
};
use crate::codec::{
    decode_authority_headers, decode_authority_visible_header, decode_group, decode_visible,
    decoded_rows_estimate, encode, encode_sorted, parse_source,
};
use crate::column_codec::ColumnCodecRegistry;
use crate::format_v3;
use crate::lazy::{LazyPhysicalRow, LazyReadCounters, LazyReadUsage, PayloadPageReader};
use crate::model::{ColumnarLimits, GroupMetadata, GroupStorage, PhysicalRow, RowOperation};
use crate::source::{
    ByteSource, ByteSourceUsage, MemoryByteSource, SourceBytes, read_source_bytes,
    validate_source_region,
};

#[derive(Debug, Clone)]
pub struct SegmentReader {
    source: Arc<dyn ByteSource>,
    region_start: u64,
    region_end: u64,
    limits: ColumnarLimits,
    groups: Arc<[GroupMetadata]>,
    row_count: usize,
    min_commit: CommitSeq,
    max_commit: CommitSeq,
    content_digest: [u8; 32],
    file_digest: Digest,
    file_crc32: u32,
    decoded_groups: RowGroupCachePool,
    _cache_registration: Arc<RowGroupCacheRegistration>,
    lazy_counters: Arc<LazyReadCounters>,
    codec_registry: Arc<ColumnCodecRegistry>,
    format_major: u16,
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
        let length = bytes.len() as u64;
        let source: Arc<dyn ByteSource> = Arc::new(MemoryByteSource::from_vec(bytes));
        Self::open_source_region_with_cache(source, 0..length, limits, cache)
    }

    pub fn open_with_codec_registry(
        bytes: Vec<u8>,
        limits: ColumnarLimits,
        codecs: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        let cache = RowGroupCachePool::from_limits(&limits)?;
        let length = bytes.len() as u64;
        let source: Arc<dyn ByteSource> = Arc::new(MemoryByteSource::from_vec(bytes));
        Self::open_source_region_with_cache_and_codecs(source, 0..length, limits, cache, codecs)
    }

    pub fn open_shared_region_with_cache(
        source: Arc<[u8]>,
        region: Range<usize>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
    ) -> Result<Self> {
        let start = u64::try_from(region.start)
            .map_err(|_| corrupt("columnar segment start exceeds byte address space"))?;
        let end = u64::try_from(region.end)
            .map_err(|_| corrupt("columnar segment end exceeds byte address space"))?;
        let source: Arc<dyn ByteSource> = Arc::new(MemoryByteSource::new(source));
        Self::open_source_region_with_cache(source, start..end, limits, cache)
    }

    pub fn open_source_region_with_cache(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
    ) -> Result<Self> {
        Self::open_source_region_with_cache_and_codecs(
            source,
            region,
            limits,
            cache,
            Arc::new(ColumnCodecRegistry::with_builtins()),
        )
    }

    pub fn open_source_region_with_cache_and_codecs(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codec_registry: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        validate_source_region(source.as_ref(), &region).map_err(source_error)?;
        let is_v3 = format_v3::source_is_v3(source.as_ref(), &region)?;
        let parsed = if is_v3 {
            format_v3::parse_source(
                source.as_ref(),
                region.clone(),
                &limits,
                codec_registry.as_ref(),
            )?
        } else {
            parse_source(source.as_ref(), region.clone(), &limits)?
        };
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
            file_digest: parsed.file_digest,
            file_crc32: parsed.file_crc32,
            decoded_groups: cache,
            _cache_registration: cache_registration,
            lazy_counters: Arc::new(LazyReadCounters::default()),
            codec_registry,
            format_major: if is_v3 { 3 } else { 2 },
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

    pub fn source_backend(&self) -> &'static str {
        self.source.backend_name()
    }

    pub fn source_usage(&self) -> ByteSourceUsage {
        self.source.usage()
    }

    pub const fn format_major(&self) -> u16 {
        self.format_major
    }

    pub fn lazy_usage(&self) -> LazyReadUsage {
        self.lazy_counters.usage()
    }

    pub const fn max_lazy_materializations_per_batch(&self) -> usize {
        self.limits.max_lazy_materializations_per_batch
    }

    pub fn encoded_len(&self) -> usize {
        usize::try_from(self.region_end - self.region_start)
            .expect("validated segment region length fits usize")
    }

    pub fn file_digest(&self) -> &Digest {
        &self.file_digest
    }

    pub const fn file_crc32(&self) -> u32 {
        self.file_crc32
    }

    pub fn verify(&self) -> Result<()> {
        let region = self.region_start..self.region_end;
        let parsed = if format_v3::source_is_v3(self.source.as_ref(), &region)? {
            format_v3::parse_source(
                self.source.as_ref(),
                region,
                &self.limits,
                self.codec_registry.as_ref(),
            )?
        } else {
            parse_source(self.source.as_ref(), region, &self.limits)?
        };
        if parsed.file_digest != self.file_digest || parsed.file_crc32 != self.file_crc32 {
            return Err(corrupt("columnar segment changed after it was opened"));
        }
        Ok(())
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

    pub fn lazy_cursor(&self) -> LazyRowCursor {
        LazyRowCursor {
            reader: self.clone(),
            group_index: 0,
            rows: Vec::new().into_iter(),
        }
    }

    pub fn is_unique_put_type_through(&self, type_url: &str, snapshot: CommitSeq) -> bool {
        self.max_commit <= snapshot
            && self.groups.iter().all(|group| {
                group.unique_resource_ids && group.homogeneous_put_type.as_deref() == Some(type_url)
            })
            && self
                .groups
                .windows(2)
                .all(|pair| pair[0].max_id < pair[1].min_id)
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
                match &group.storage {
                    GroupStorage::V2 => {
                        let block = self.block(group)?;
                        decode_visible(&block, &self.limits, id, snapshot)?
                    }
                    GroupStorage::V3(layout) => self.lazy_visible(group, layout, id, snapshot)?,
                }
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
        let decoded: Arc<[PhysicalRow]> = Arc::from(self.decode_block(group, &block)?);
        let estimated_bytes = decoded_rows_estimate(&decoded)?;
        self.decoded_groups
            .insert_or_get(key, decoded, estimated_bytes)
    }

    fn decode_uncached_rows(&self, group: &GroupMetadata) -> Result<Vec<PhysicalRow>> {
        let block = self.block(group)?;
        self.decode_block(group, &block)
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

    fn block(&self, group: &GroupMetadata) -> Result<SourceBytes<'_>> {
        let start = self
            .region_start
            .checked_add(
                u64::try_from(group.offset)
                    .map_err(|_| corrupt("row group offset exceeds byte address space"))?,
            )
            .ok_or_else(|| corrupt("row group source offset overflow"))?;
        let end = start
            .checked_add(
                u64::try_from(group.length)
                    .map_err(|_| corrupt("row group length exceeds byte address space"))?,
            )
            .filter(|end| *end <= self.region_end)
            .ok_or_else(|| corrupt("row group source range is invalid"))?;
        debug_assert_eq!(end - start, group.length as u64);
        read_source_bytes(self.source.as_ref(), start, group.length).map_err(source_error)
    }

    fn decode_block(&self, group: &GroupMetadata, block: &[u8]) -> Result<Vec<PhysicalRow>> {
        match &group.storage {
            GroupStorage::V2 => decode_group(block, &self.limits, group.offset, group.first_row)
                .map(|(_, rows)| rows),
            GroupStorage::V3(_) => format_v3::decode_group(
                block,
                &self.limits,
                self.codec_registry.as_ref(),
                group.offset,
                group.first_row,
            )
            .map(|(_, rows)| rows),
        }
    }

    fn lazy_group(&self, group: &GroupMetadata) -> Result<Vec<LazyPhysicalRow>> {
        match &group.storage {
            GroupStorage::V2 => Ok(self
                .decode_uncached_rows(group)?
                .into_iter()
                .map(LazyPhysicalRow::inline)
                .collect()),
            GroupStorage::V3(layout) => {
                let columns = format_v3::read_lazy_metadata_columns(
                    self.source.as_ref(),
                    self.region_start,
                    layout,
                    &self.limits,
                )?;
                let metadata_bytes = layout.columns[7]
                    .range
                    .end
                    .checked_sub(layout.columns[0].range.start)
                    .ok_or_else(|| corrupt("lazy metadata extent range is invalid"))?;
                self.lazy_counters.record_metadata(1, metadata_bytes);
                self.lazy_counters
                    .record_payload_available(layout.payload_logical_bytes);
                let refs = columns.each_ref().map(Vec::as_slice);
                let (headers, ranges) = decode_authority_headers(
                    refs,
                    layout.payload_logical_bytes,
                    group.row_count,
                    &self.limits,
                )?;
                let page_reader = PayloadPageReader::new(
                    Arc::clone(&self.source),
                    self.region_start,
                    Arc::clone(&layout.payload_pages),
                    &self.limits,
                    Arc::clone(&self.lazy_counters),
                );
                Ok(headers
                    .into_iter()
                    .zip(ranges)
                    .map(|(header, range)| {
                        LazyPhysicalRow::paged(header, Arc::clone(&page_reader), range)
                    })
                    .collect())
            }
        }
    }

    fn lazy_visible(
        &self,
        group: &GroupMetadata,
        layout: &crate::model::V3GroupLayout,
        id: &ResourceId,
        snapshot: CommitSeq,
    ) -> Result<Option<PhysicalRow>> {
        let columns = format_v3::read_lazy_metadata_columns(
            self.source.as_ref(),
            self.region_start,
            layout,
            &self.limits,
        )?;
        let metadata_bytes = layout.columns[7]
            .range
            .end
            .checked_sub(layout.columns[0].range.start)
            .ok_or_else(|| corrupt("point metadata extent range is invalid"))?;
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
        );
        LazyPhysicalRow::paged(header, page_reader, range)
            .materialize()
            .map(Some)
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

#[derive(Debug)]
pub struct LazyRowCursor {
    reader: SegmentReader,
    group_index: usize,
    rows: std::vec::IntoIter<LazyPhysicalRow>,
}

impl LazyRowCursor {
    pub fn next_row(&mut self) -> Result<Option<LazyPhysicalRow>> {
        loop {
            if let Some(row) = self.rows.next() {
                return Ok(Some(row));
            }
            let Some(group) = self.reader.groups.get(self.group_index) else {
                return Ok(None);
            };
            self.rows = self.reader.lazy_group(group)?.into_iter();
            self.group_index += 1;
        }
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}

fn source_error(error: StableError) -> StableError {
    StableError::new(
        if error.code == "BYTE_SOURCE_LIMIT" {
            "COLUMNAR_LIMIT"
        } else {
            "COLUMNAR_CORRUPT"
        },
        error.message,
    )
}
