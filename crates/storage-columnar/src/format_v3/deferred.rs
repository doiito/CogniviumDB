//! Manifest-bound v3 metadata open. Payload bodies remain unread until use.

use std::ops::Range;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_page_codec::PageCodecKey;
use cognivium_types::CommitSeq;

use super::*;
use crate::codec::{ParsedSegment, decode_authority_headers};
use crate::column_codec::CODEC_MEMBERSHIP;
use crate::model::{GroupMetadata, GroupStorage, RowHeader, V3ColumnLocation};
use crate::payload_codec::PAGE_CODEC_VERSION;
use crate::reader::ExpectedSegmentIntegrity;

const DECODED_ROW_ESTIMATE: usize = 96;
mod boundary;
#[cfg(feature = "metadata-tail")]
pub(crate) mod tail;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DeferredParseUsage {
    pub payload_pages: u64,
    pub payload_bytes: u64,
    pub coalesced_groups: u64,
    pub legacy_groups: u64,
    pub metadata_bytes: u64,
}

pub(crate) fn parse_source_deferred(
    source: &dyn ByteSource,
    region: Range<u64>,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    expected: &ExpectedSegmentIntegrity,
) -> Result<(ParsedSegment, DeferredParseUsage)> {
    validate_expected_digest(&expected.digest)?;
    limits.validate()?;
    validate_source_region(source, &region).map_err(columnar_source_error)?;
    let segment_len = to_usize(
        region
            .end
            .checked_sub(region.start)
            .ok_or_else(|| corrupt("segment region is invalid"))?,
    )?;
    if segment_len > limits.max_segment_bytes {
        return Err(limit("segment exceeds configured maximum"));
    }
    if segment_len < HEADER_LEN + DIRECTORY_HEADER_LEN + FOOTER_LEN {
        return Err(corrupt("segment is truncated"));
    }
    let header = read_region(source, &region, 0, HEADER_LEN, memory)?;
    validate_segment_header(&header)?;
    let group_count = to_usize(read_u32_at(&header, 20)?.into())?;
    let row_count = to_usize(read_u64_at(&header, 24)?)?;
    if group_count > limits.max_row_groups || row_count > limits.max_rows {
        return Err(limit("segment declared counts exceed configured maximum"));
    }
    if row_count != expected.row_count {
        return Err(corrupt("segment row count does not match manifest proof"));
    }
    if (row_count == 0) != (group_count == 0) {
        return Err(corrupt("empty segment counts are inconsistent"));
    }
    let min_commit = CommitSeq(read_u64_at(&header, 32)?);
    let max_commit = CommitSeq(read_u64_at(&header, 40)?);
    if min_commit > max_commit {
        return Err(corrupt("segment commit range is invalid"));
    }
    let directory_offset = to_usize(read_u64_at(&header, 48)?)?;
    let footer_offset = segment_len
        .checked_sub(FOOTER_LEN)
        .ok_or_else(|| corrupt("segment footer is truncated"))?;
    let footer = read_region(source, &region, footer_offset, FOOTER_LEN, memory)?;
    verify_footer(&footer, segment_len, directory_offset)?;
    let content_digest: [u8; 32] = footer[24..56]
        .try_into()
        .map_err(|_| corrupt("segment content digest is truncated"))?;
    let directory_len = DIRECTORY_HEADER_LEN
        .checked_add(
            group_count
                .checked_mul(DIRECTORY_ENTRY_LEN)
                .ok_or_else(|| corrupt("directory size overflow"))?,
        )
        .ok_or_else(|| corrupt("directory size overflow"))?;
    if directory_offset < HEADER_LEN
        || directory_offset
            .checked_add(directory_len)
            .ok_or_else(|| corrupt("directory offset overflow"))?
            != footer_offset
    {
        return Err(corrupt("segment directory is invalid"));
    }
    let directory = read_region(source, &region, directory_offset, directory_len, memory)?;
    if directory.get(..8) != Some(DIRECTORY_MAGIC.as_slice())
        || to_usize(read_u32_at(&directory, 8)?.into())? != group_count
        || read_u32_at(&directory, 12)? != 0
    {
        return Err(corrupt("segment directory is invalid"));
    }

    let mut groups = crate::fence_directory::GroupDirectoryBuilder::new(group_count, Some(memory))?;
    let mut total_payload = 0usize;
    let mut decoded_estimated_bytes = 0usize;
    let mut expected_offset = HEADER_LEN;
    let mut expected_first_row = 0usize;
    let mut previous_last = crate::parse_memory::PreviousKey::default();
    let mut usage = DeferredParseUsage::default();
    let mut boundaries = boundary::BoundaryReads::new(source, &region, memory);
    for index in 0..group_count {
        let entry = DIRECTORY_HEADER_LEN + index * DIRECTORY_ENTRY_LEN;
        let offset = to_usize(read_u64_at(&directory, entry)?)?;
        let length = to_usize(read_u64_at(&directory, entry + 8)?)?;
        let first_row = to_usize(read_u64_at(&directory, entry + 16)?)?;
        let declared_rows = to_usize(read_u32_at(&directory, entry + 24)?.into())?;
        let declared_crc = read_u32_at(&directory, entry + 28)?;
        if offset != expected_offset
            || first_row != expected_first_row
            || declared_rows == 0
            || declared_rows > limits.row_group_rows
            || length > limits.max_row_group_bytes
        {
            return Err(corrupt("row group directory is not canonical"));
        }
        let end = offset
            .checked_add(length)
            .filter(|end| *end <= directory_offset)
            .ok_or_else(|| corrupt("row group range is invalid"))?;
        boundaries.expect_following(first_row.checked_add(declared_rows).and_then(|next_row| {
            boundary::following_header(
                &directory,
                index + 1,
                end,
                next_row,
                directory_offset,
                limits,
            )
        }));
        let parsed = parse_group_deferred(
            source,
            &region,
            offset,
            length,
            first_row,
            declared_rows,
            declared_crc,
            limits,
            codecs,
            memory,
            &mut boundaries,
            &mut crate::parse_memory::ParseAdmission::source(memory, &mut groups),
        )?;
        if !previous_last.precedes(parsed.metadata.min_id()?, parsed.first_commit) {
            return Err(corrupt("segment MVCC rows are not strictly ordered"));
        }
        if index + 1 < group_count {
            previous_last.update(parsed.metadata.max_id()?, parsed.last_commit, memory)?;
        }
        total_payload = total_payload
            .checked_add(parsed.payload_logical_bytes)
            .ok_or_else(|| limit("decoded payload byte count overflow"))?;
        if total_payload > limits.max_total_payload_bytes {
            return Err(limit("decoded payload bytes exceed configured maximum"));
        }
        decoded_estimated_bytes = decoded_estimated_bytes
            .checked_add(parsed.metadata.decoded_estimated_bytes())
            .ok_or_else(|| limit("decoded row estimate overflow"))?;
        usage.payload_pages = usage.payload_pages.saturating_add(parsed.payload_pages);
        usage.payload_bytes = usage.payload_bytes.saturating_add(parsed.payload_bytes);
        if parsed.coalesced_metadata {
            usage.coalesced_groups = usage.coalesced_groups.saturating_add(1);
        } else {
            usage.legacy_groups = usage.legacy_groups.saturating_add(1);
        }
        usage.metadata_bytes = usage
            .metadata_bytes
            .saturating_add(parsed.metadata_prefix_bytes);
        expected_offset = end;
        expected_first_row = expected_first_row
            .checked_add(declared_rows)
            .ok_or_else(|| corrupt("row count overflow"))?;
        groups.push_parsed(parsed.metadata)?;
    }
    let groups = groups.finish()?;
    if expected_offset != directory_offset || expected_first_row != row_count {
        return Err(corrupt("row groups do not cover the declared segment"));
    }
    let actual_min = groups
        .iter()
        .map(|group| group.min_commit)
        .min()
        .unwrap_or_default();
    let actual_max = groups
        .iter()
        .map(|group| group.max_commit)
        .max()
        .unwrap_or_default();
    if actual_min != min_commit || actual_max != max_commit {
        return Err(corrupt("segment commit range does not match row groups"));
    }
    Ok((
        ParsedSegment {
            groups,
            row_count,
            min_commit,
            max_commit,
            decoded_estimated_bytes,
            content_digest,
            file_digest: expected.digest.clone(),
            file_crc32: expected.crc32,
            payload_codec_usage: PayloadCodecUsage::default(),
        },
        usage,
    ))
}

pub(crate) struct DeferredGroup {
    pub(crate) metadata: crate::parse_memory::ParsedGroupMetadata,
    pub(crate) first_commit: CommitSeq,
    pub(crate) last_commit: CommitSeq,
    pub(crate) payload_logical_bytes: usize,
    pub(crate) payload_pages: u64,
    pub(crate) payload_bytes: u64,
    pub(crate) coalesced_metadata: bool,
    pub(crate) metadata_prefix_bytes: u64,
}

#[allow(clippy::too_many_arguments)]
fn parse_group_deferred(
    source: &dyn ByteSource,
    region: &Range<u64>,
    absolute_offset: usize,
    block_len: usize,
    first_row: usize,
    declared_rows: usize,
    declared_crc: u32,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    boundaries: &mut boundary::BoundaryReads<'_>,
    admission: &mut crate::parse_memory::ParseAdmission<'_, '_>,
) -> Result<DeferredGroup> {
    let header = boundaries.header(absolute_offset)?;
    let metadata_prefix = validate_group_header(&header, block_len, limits)?;
    let row_count = to_usize(read_u32_at(&header, 20)?.into())?;
    if row_count != declared_rows {
        return Err(corrupt("row group does not match directory"));
    }
    let column_count = to_usize(read_u32_at(&header, 24)?.into())?;
    let descriptor_len = to_usize(read_u32_at(&header, 28)?.into())?;
    match metadata_prefix {
        Some(metadata_prefix_bytes) => parse_group_coalesced(
            source,
            region,
            absolute_offset,
            block_len,
            first_row,
            declared_crc,
            limits,
            codecs,
            memory,
            header,
            column_count,
            descriptor_len,
            metadata_prefix_bytes,
            boundaries,
            admission,
        ),
        None => parse_group_legacy(
            source,
            region,
            absolute_offset,
            block_len,
            first_row,
            declared_crc,
            limits,
            codecs,
            memory,
            header,
            column_count,
            descriptor_len,
            boundaries,
            admission,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn parse_group_legacy(
    source: &dyn ByteSource,
    region: &Range<u64>,
    absolute_offset: usize,
    block_len: usize,
    first_row: usize,
    declared_crc: u32,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    header: [u8; BLOCK_HEADER_LEN],
    column_count: usize,
    descriptor_len: usize,
    boundaries: &mut boundary::BoundaryReads<'_>,
    admission: &mut crate::parse_memory::ParseAdmission<'_, '_>,
) -> Result<DeferredGroup> {
    let row_count = to_usize(read_u32_at(&header, 20)?.into())?;
    let descriptor_offset = absolute_offset
        .checked_add(BLOCK_HEADER_LEN)
        .ok_or_else(|| corrupt("v3 descriptor offset overflow"))?;
    let descriptors = read_region(source, region, descriptor_offset, descriptor_len, memory)?;
    let _column_scratch = admission.columns(column_count)?;
    let locations = parse_column_locations(
        &descriptors,
        column_count,
        row_count,
        block_len,
        absolute_offset,
        limits,
        codecs,
    )?;

    let metadata_start = locations[0].range.start;
    let metadata_end = locations[7].range.end;
    let metadata_len = metadata_end
        .checked_sub(metadata_start)
        .filter(|length| *length <= limits.max_row_group_bytes)
        .ok_or_else(|| limit("v3 authority metadata extent exceeds configured maximum"))?;
    let metadata = read_region(source, region, metadata_start, metadata_len, memory)?;
    let mut columns = [&[][..]; AUTHORITY_COLUMN_COUNT - 1];
    for (index, location) in locations[..8].iter().enumerate() {
        let start = location.range.start - metadata_start;
        let end = location.range.end - metadata_start;
        let bytes = metadata
            .get(start..end)
            .ok_or_else(|| corrupt("v3 authority column is outside metadata extent"))?;
        if cognivium_common::checksum::hash(bytes) != location.crc32 {
            return Err(corrupt("v3 authority column checksum is invalid"));
        }
        columns[index] = bytes;
    }
    let payload_location = &locations[8];
    if payload_location.range.len() < PAGE_HEADER_LEN {
        return Err(corrupt("v3 payload page directory is truncated"));
    }
    let page_header = read_region(
        source,
        region,
        payload_location.range.start,
        PAGE_HEADER_LEN,
        memory,
    )?;
    let page_count = to_usize(read_u32_at(&page_header, 8)?.into())?;
    let page_directory_len = to_usize(read_u64_at(&page_header, 24)?)?;
    let expected_directory_len = PAGE_HEADER_LEN
        .checked_add(
            page_count
                .checked_mul(PAGE_ENTRY_LEN)
                .ok_or_else(|| corrupt("v3 payload page directory overflow"))?,
        )
        .ok_or_else(|| corrupt("v3 payload page directory overflow"))?;
    if page_directory_len != expected_directory_len
        || page_directory_len > payload_location.range.len()
        || page_count > limits.max_payload_pages_per_group
    {
        return Err(corrupt("v3 payload page header is invalid"));
    }
    let page_directory = read_region(
        source,
        region,
        payload_location.range.start,
        page_directory_len,
        memory,
    )?;
    if cognivium_common::checksum::hash(&page_directory) != payload_location.crc32 {
        return Err(corrupt("v3 payload directory checksum is invalid"));
    }
    let metadata_prefix_bytes = payload_location
        .range
        .start
        .checked_sub(absolute_offset)
        .and_then(|start| start.checked_add(page_directory_len))
        .ok_or_else(|| corrupt("v3 metadata prefix length overflow"))?;
    let pages = parse_page_directory(&page_directory, payload_location, limits, codecs, memory)?;
    let payload_logical_bytes = payload_location.logical_bytes;
    let (header_memory, _scratch) =
        admission.authority(columns[0], columns[2], row_count, 0, 0, 0, limits)?;
    let (headers, ranges) =
        decode_authority_headers(columns, payload_logical_bytes, row_count, limits)?;
    let descriptor_digest = *blake3::hash(&descriptors).as_bytes();
    drop(page_directory);
    drop(metadata);
    drop(descriptors);
    finish_deferred_group(
        source,
        region,
        absolute_offset,
        block_len,
        first_row,
        declared_crc,
        limits,
        codecs,
        memory,
        &header,
        descriptor_digest,
        locations,
        pages,
        headers,
        ranges,
        metadata_prefix_bytes,
        false,
        header_memory,
        boundaries,
        admission,
    )
}

#[allow(clippy::too_many_arguments)]
fn parse_group_coalesced(
    source: &dyn ByteSource,
    region: &Range<u64>,
    absolute_offset: usize,
    block_len: usize,
    first_row: usize,
    declared_crc: u32,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    header: [u8; BLOCK_HEADER_LEN],
    column_count: usize,
    descriptor_len: usize,
    metadata_prefix_bytes: usize,
    boundaries: &mut boundary::BoundaryReads<'_>,
    admission: &mut crate::parse_memory::ParseAdmission<'_, '_>,
) -> Result<DeferredGroup> {
    let physical = region
        .start
        .checked_add(to_u64(absolute_offset)?)
        .ok_or_else(|| corrupt("v3 metadata prefix source offset overflow"))?;
    let prefix = read_source_bytes_governed_with_prefix(
        source,
        physical,
        metadata_prefix_bytes,
        &header,
        memory,
    )
    .map_err(columnar_source_error)?;
    let descriptor_end = BLOCK_HEADER_LEN
        .checked_add(descriptor_len)
        .ok_or_else(|| corrupt("v3 descriptor range overflow"))?;
    let descriptors = prefix
        .get(BLOCK_HEADER_LEN..descriptor_end)
        .ok_or_else(|| corrupt("v3 descriptors exceed metadata prefix"))?;
    let _column_scratch = admission.columns(column_count)?;
    let locations = parse_column_locations(
        descriptors,
        column_count,
        to_usize(read_u32_at(&header, 20)?.into())?,
        block_len,
        absolute_offset,
        limits,
        codecs,
    )?;
    let mut columns = [&[][..]; AUTHORITY_COLUMN_COUNT - 1];
    for (index, location) in locations[..8].iter().enumerate() {
        let start = location
            .range
            .start
            .checked_sub(absolute_offset)
            .ok_or_else(|| corrupt("v3 authority column precedes its group"))?;
        let end = location
            .range
            .end
            .checked_sub(absolute_offset)
            .ok_or_else(|| corrupt("v3 authority column exceeds its group"))?;
        let bytes = prefix
            .get(start..end)
            .ok_or_else(|| corrupt("v3 authority column exceeds metadata prefix"))?;
        if cognivium_common::checksum::hash(bytes) != location.crc32 {
            return Err(corrupt("v3 authority column checksum is invalid"));
        }
        columns[index] = bytes;
    }
    let payload_location = &locations[8];
    let payload_start = payload_location
        .range
        .start
        .checked_sub(absolute_offset)
        .ok_or_else(|| corrupt("v3 payload column precedes its group"))?;
    let page_header_end = payload_start
        .checked_add(PAGE_HEADER_LEN)
        .ok_or_else(|| corrupt("v3 payload page header overflow"))?;
    let page_header = prefix
        .get(payload_start..page_header_end)
        .ok_or_else(|| corrupt("v3 payload page header exceeds metadata prefix"))?;
    let page_count = to_usize(read_u32_at(page_header, 8)?.into())?;
    let page_directory_len = to_usize(read_u64_at(page_header, 24)?)?;
    let expected_directory_len = PAGE_HEADER_LEN
        .checked_add(
            page_count
                .checked_mul(PAGE_ENTRY_LEN)
                .ok_or_else(|| corrupt("v3 payload page directory overflow"))?,
        )
        .ok_or_else(|| corrupt("v3 payload page directory overflow"))?;
    let expected_prefix = payload_start
        .checked_add(page_directory_len)
        .ok_or_else(|| corrupt("v3 metadata prefix length overflow"))?;
    if page_directory_len != expected_directory_len
        || page_directory_len > payload_location.range.len()
        || page_count > limits.max_payload_pages_per_group
        || expected_prefix != metadata_prefix_bytes
    {
        return Err(corrupt("v3 payload page header is invalid"));
    }
    let page_directory = prefix
        .get(payload_start..expected_prefix)
        .ok_or_else(|| corrupt("v3 payload page directory exceeds metadata prefix"))?;
    if cognivium_common::checksum::hash(page_directory) != payload_location.crc32 {
        return Err(corrupt("v3 payload directory checksum is invalid"));
    }
    let pages = parse_page_directory(page_directory, payload_location, limits, codecs, memory)?;
    let payload_logical_bytes = payload_location.logical_bytes;
    let row_count = to_usize(read_u32_at(&header, 20)?.into())?;
    let (header_memory, _scratch) =
        admission.authority(columns[0], columns[2], row_count, 0, 0, 0, limits)?;
    let (headers, ranges) =
        decode_authority_headers(columns, payload_logical_bytes, row_count, limits)?;
    let descriptor_digest = *blake3::hash(descriptors).as_bytes();
    drop(prefix);
    finish_deferred_group(
        source,
        region,
        absolute_offset,
        block_len,
        first_row,
        declared_crc,
        limits,
        codecs,
        memory,
        &header,
        descriptor_digest,
        locations,
        pages,
        headers,
        ranges,
        metadata_prefix_bytes,
        true,
        header_memory,
        boundaries,
        admission,
    )
}

#[allow(clippy::too_many_arguments)]
fn finish_deferred_group(
    source: &dyn ByteSource,
    region: &Range<u64>,
    absolute_offset: usize,
    block_len: usize,
    first_row: usize,
    declared_crc: u32,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    header: &[u8],
    descriptor_digest: [u8; 32],
    locations: Vec<V3ColumnLocation>,
    pages: Arc<crate::page_directory::PageDirectory>,
    headers: Vec<RowHeader>,
    ranges: Vec<Range<usize>>,
    metadata_prefix_bytes: usize,
    coalesced_metadata: bool,
    header_memory: crate::cursor_memory::HeaderMemoryPlan,
    boundaries: &mut boundary::BoundaryReads<'_>,
    admission: &mut crate::parse_memory::ParseAdmission<'_, '_>,
) -> Result<DeferredGroup> {
    let row_count = headers.len();
    let payload_location = &locations[8];
    let payload_logical_bytes = payload_location.logical_bytes;
    let actual_min = headers
        .iter()
        .map(|row| row.commit_seq)
        .min()
        .unwrap_or_default();
    let actual_max = headers
        .iter()
        .map(|row| row.commit_seq)
        .max()
        .unwrap_or_default();
    let min_commit = CommitSeq(read_u64_at(header, 32)?);
    let max_commit = CommitSeq(read_u64_at(header, 40)?);
    if actual_min != min_commit || actual_max != max_commit {
        return Err(corrupt("v3 row group commit range is inconsistent"));
    }
    let membership_digest =
        verify_membership(source, region, &locations, &headers, codecs, memory)?;
    // Keep cold-HDD reads monotonic within a group: the footer physically follows
    // authority metadata, skipped payload pages and the optional membership column.
    let footer_offset = absolute_offset
        .checked_add(block_len - BLOCK_FOOTER_LEN)
        .ok_or_else(|| corrupt("v3 footer offset overflow"))?;
    let footer = boundaries.footer(footer_offset)?;
    validate_group_footer(&footer, block_len, &descriptor_digest, declared_crc)?;
    let decoded_estimated_bytes = decoded_headers_estimate(&headers, &ranges)?;
    if decoded_estimated_bytes > limits.max_decoded_row_group_bytes {
        return Err(limit(
            "decoded v3 row group exceeds configured memory maximum",
        ));
    }
    let unique_resource_ids = headers
        .windows(2)
        .all(|pair| pair[0].resource_id != pair[1].resource_id);
    let first_commit = headers
        .first()
        .expect("nonempty validated headers")
        .commit_seq;
    let last_commit = headers
        .last()
        .expect("nonempty validated headers")
        .commit_seq;
    let parts = admission.consume_header_metadata(headers, Some(locations.len()))?;
    let payload_bytes = pages.iter().try_fold(0u64, |total, page| {
        total
            .checked_add(
                u64::try_from(page.physical_range.len())
                    .map_err(|_| limit("v3 payload page bytes exceed u64"))?,
            )
            .ok_or_else(|| limit("v3 deferred payload bytes overflow"))
    })?;
    let payload_pages =
        u64::try_from(pages.len()).map_err(|_| limit("v3 payload page count exceeds u64"))?;
    drop(ranges);
    Ok(DeferredGroup {
        metadata: parts.into_metadata(|homogeneous_put_type, source_schema_summary| {
            GroupMetadata {
                offset: absolute_offset,
                length: block_len,
                first_row,
                row_count,
                decoded_estimated_bytes,
                governed_header_memory: Some(header_memory),
                min_commit,
                max_commit,
                fences: (),
                unique_resource_ids,
                homogeneous_put_type,
                source_schema_summary,
                storage: GroupStorage::V3(Box::new(V3GroupLayout {
                    columns: locations.into_boxed_slice(),
                    payload_pages: pages,
                    payload_logical_bytes,
                    membership_digest,
                })),
            }
        }),
        first_commit,
        last_commit,
        payload_logical_bytes,
        payload_pages,
        payload_bytes,
        coalesced_metadata,
        metadata_prefix_bytes: u64::try_from(metadata_prefix_bytes)
            .map_err(|_| limit("v3 metadata prefix bytes exceed u64"))?,
    })
}

fn validate_segment_header(header: &[u8]) -> Result<()> {
    if header.get(..8) != Some(FILE_MAGIC.as_slice())
        || read_u16_at(header, 8)? != MAJOR
        || read_u16_at(header, 10)? > MINOR
    {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "columnar segment version is unsupported",
        ));
    }
    if read_u64_at(header, 12)? != FEATURES {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "columnar segment requires unknown features",
        ));
    }
    if read_u32_at(header, 56)? != cognivium_common::checksum::hash(&header[..56])
        || read_u32_at(header, 60)? != 0
    {
        return Err(corrupt(
            "segment header checksum or reserved bytes are invalid",
        ));
    }
    Ok(())
}

fn validate_group_footer(
    footer: &[u8],
    block_len: usize,
    descriptor_digest: &[u8; 32],
    declared_crc: u32,
) -> Result<()> {
    if footer.get(..8) != Some(BLOCK_FOOTER_MAGIC.as_slice())
        || to_usize(read_u64_at(footer, 8)?)? != block_len
        || footer.get(16..48) != Some(descriptor_digest.as_slice())
        || read_u32_at(footer, 48)? != declared_crc
        || read_u32_at(footer, 52)? != cognivium_common::checksum::hash(&footer[..52])
    {
        return Err(corrupt(
            "v3 row group footer or checksum declaration is invalid",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn parse_column_locations(
    descriptors: &[u8],
    column_count: usize,
    row_count: usize,
    block_len: usize,
    absolute_offset: usize,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
) -> Result<Vec<V3ColumnLocation>> {
    let descriptor_end = BLOCK_HEADER_LEN
        .checked_add(descriptors.len())
        .ok_or_else(|| corrupt("v3 descriptor range overflow"))?;
    let footer_start = block_len
        .checked_sub(BLOCK_FOOTER_LEN)
        .ok_or_else(|| corrupt("v3 row group footer is truncated"))?;
    let mut locations = Vec::new();
    locations
        .try_reserve_exact(column_count)
        .map_err(|_| limit("v3 column directory allocation failed"))?;
    let mut expected_offset = descriptor_end;
    let mut previous_column_id = 0u16;
    for index in 0..column_count {
        let base = index * COLUMN_DESCRIPTOR_LEN;
        let column_id = read_u16_at(descriptors, base)?;
        let codec_id = read_u16_at(descriptors, base + 2)?;
        let flags = read_u32_at(descriptors, base + 4)?;
        let start = to_usize(read_u64_at(descriptors, base + 8)?)?;
        let length = to_usize(read_u64_at(descriptors, base + 16)?)?;
        let logical_values = to_usize(read_u64_at(descriptors, base + 24)?)?;
        let logical_bytes = to_usize(read_u64_at(descriptors, base + 32)?)?;
        let crc32 = read_u32_at(descriptors, base + 40)?;
        let reserved = read_u32_at(descriptors, base + 44)?;
        if column_id == 0
            || column_id <= previous_column_id
            || flags & !KNOWN_COLUMN_FLAGS != 0
            || start != expected_offset
            || length > limits.max_column_bytes
            || logical_values != row_count
            || reserved != 0
        {
            return Err(corrupt("v3 column descriptor is non-canonical"));
        }
        if index < AUTHORITY_COLUMN_COUNT {
            let expected_flags = REQUIRED_COLUMN_FLAG
                | if index == AUTHORITY_COLUMN_COUNT - 1 {
                    PAGED_COLUMN_FLAG
                } else {
                    0
                };
            if usize::from(column_id) != index + 1
                || codec_id != AUTHORITY_CODECS[index]
                || flags != expected_flags
            {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    "v3 authority column or codec is unsupported",
                ));
            }
            codecs.require(codec_id, AUTHORITY_CAPABILITIES[index])?;
        } else {
            if flags & REQUIRED_COLUMN_FLAG != 0 {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    format!("required v3 column {column_id} is not supported"),
                ));
            }
            if flags & PAGED_COLUMN_FLAG != 0 {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    "unknown paged v3 column is not supported",
                ));
            }
            if let Some(codec) = codecs.codec(codec_id) {
                codec.validate_parameters(&[])?;
            }
        }
        let end = start
            .checked_add(length)
            .filter(|end| *end <= footer_start)
            .ok_or_else(|| corrupt("v3 column range is invalid"))?;
        locations.push(V3ColumnLocation {
            column_id,
            codec_id,
            flags,
            range: absolute_offset
                .checked_add(start)
                .ok_or_else(|| corrupt("v3 column offset overflow"))?
                ..absolute_offset
                    .checked_add(end)
                    .ok_or_else(|| corrupt("v3 column offset overflow"))?,
            logical_values,
            logical_bytes,
            crc32,
        });
        expected_offset = end;
        previous_column_id = column_id;
    }
    if expected_offset != footer_start {
        return Err(corrupt("v3 columns do not cover the row group"));
    }
    Ok(locations)
}

fn parse_page_directory(
    bytes: &[u8],
    location: &V3ColumnLocation,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
) -> Result<Arc<crate::page_directory::PageDirectory>> {
    if bytes.len() < PAGE_HEADER_LEN
        || bytes.get(..8) != Some(PAGE_MAGIC.as_slice())
        || read_u32_at(bytes, 12)? != 0
    {
        return Err(corrupt("v3 payload page directory is truncated"));
    }
    let page_count = to_usize(read_u32_at(bytes, 8)?.into())?;
    let logical_bytes = to_usize(read_u64_at(bytes, 16)?)?;
    let directory_len = to_usize(read_u64_at(bytes, 24)?)?;
    if page_count > limits.max_payload_pages_per_group
        || logical_bytes != location.logical_bytes
        || directory_len != bytes.len()
        || (logical_bytes == 0) != (page_count == 0)
    {
        return Err(corrupt("v3 payload page header is invalid"));
    }
    let mut pages = crate::page_directory::PageDirectoryBuilder::new(page_count, Some(memory))?;
    let mut expected_logical = 0usize;
    let mut expected_physical = directory_len;
    for index in 0..page_count {
        let base = PAGE_HEADER_LEN + index * PAGE_ENTRY_LEN;
        let logical_start = to_usize(read_u64_at(bytes, base)?)?;
        let logical_len = to_usize(read_u64_at(bytes, base + 8)?)?;
        let physical_start = to_usize(read_u64_at(bytes, base + 16)?)?;
        let physical_len = to_usize(read_u64_at(bytes, base + 24)?)?;
        let encoded_crc32 = read_u32_at(bytes, base + 32)?;
        let decoded_crc32 = read_u32_at(bytes, base + 36)?;
        let codec_id = read_u16_at(bytes, base + 40)?;
        let codec_version = read_u16_at(bytes, base + 42)?;
        if read_u32_at(bytes, base + 44)? != 0
            || logical_start != expected_logical
            || physical_start != expected_physical
            || logical_len == 0
            || physical_len == 0
            || logical_len > limits.payload_page_bytes
            || logical_len > physical_len.saturating_mul(limits.max_page_expansion_ratio)
        {
            return Err(corrupt("v3 payload page entry is non-canonical"));
        }
        if codec_id == PAGE_CODEC_RAW {
            if codec_version != PAGE_CODEC_VERSION
                || physical_len != logical_len
                || encoded_crc32 != decoded_crc32
            {
                return Err(corrupt("v3 raw payload page descriptor is invalid"));
            }
        } else if codecs
            .page_codecs()
            .codec(PageCodecKey::new(codec_id, codec_version))
            .is_none()
        {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "v3 payload page codec is unavailable",
            ));
        }
        let logical_end = logical_start
            .checked_add(logical_len)
            .ok_or_else(|| corrupt("v3 payload logical range overflow"))?;
        let physical_end = physical_start
            .checked_add(physical_len)
            .filter(|end| *end <= location.range.len())
            .ok_or_else(|| corrupt("v3 payload physical range is invalid"))?;
        pages.push(V3PayloadPage {
            logical_range: logical_start..logical_end,
            physical_range: location
                .range
                .start
                .checked_add(physical_start)
                .ok_or_else(|| corrupt("v3 payload physical offset overflow"))?
                ..location
                    .range
                    .start
                    .checked_add(physical_end)
                    .ok_or_else(|| corrupt("v3 payload physical offset overflow"))?,
            encoded_crc32,
            decoded_crc32,
            codec_id,
            codec_version,
        })?;
        expected_logical = logical_end;
        expected_physical = physical_end;
    }
    if expected_logical != logical_bytes || expected_physical != location.range.len() {
        return Err(corrupt("v3 payload pages do not cover the column"));
    }
    pages.finish()
}

fn verify_membership(
    source: &dyn ByteSource,
    region: &Range<u64>,
    locations: &[V3ColumnLocation],
    headers: &[RowHeader],
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
) -> Result<Option<[u8; 32]>> {
    let Some(location) = locations.get(9).filter(|location| {
        location.column_id == crate::point_filter::COLUMN_ID
            && location.codec_id == CODEC_MEMBERSHIP
    }) else {
        return Ok(None);
    };
    let bytes = read_region(
        source,
        region,
        location.range.start,
        location.range.len(),
        memory,
    )?;
    if cognivium_common::checksum::hash(&bytes) != location.crc32 {
        return Err(corrupt("membership partition checksum is invalid"));
    }
    crate::point_filter::verify_headers(&bytes, location.logical_bytes, headers, codecs)
}

fn decoded_headers_estimate(headers: &[RowHeader], ranges: &[Range<usize>]) -> Result<usize> {
    headers
        .iter()
        .zip(ranges)
        .try_fold(0usize, |total, (header, payload)| {
            total
                .checked_add(header.resource_id.as_str().len())
                .and_then(|value| value.checked_add(header.type_url.len()))
                .and_then(|value| value.checked_add(payload.len()))
                .and_then(|value| value.checked_add(DECODED_ROW_ESTIMATE))
                .ok_or_else(|| limit("decoded row byte estimate overflow"))
        })
}

fn validate_expected_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest.value.bytes().all(|byte| byte.is_ascii_hexdigit())
        || digest.value.bytes().any(|byte| byte.is_ascii_uppercase())
    {
        return Err(corrupt("manifest segment digest is not canonical blake3"));
    }
    Ok(())
}
