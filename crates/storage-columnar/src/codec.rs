#[cfg(test)]
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::ops::Range;

use cognivium_common::{Digest, Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

use crate::PayloadCodecUsage;
use crate::dictionary;
use crate::model::{ColumnarLimits, GroupStorage, PhysicalRow, RowHeader, RowOperation};
use crate::read_memory::ReadMemoryPool;
use crate::source::{
    ByteSource, GovernedSourceBytes, columnar_source_error, read_source_bytes_governed,
    validate_source_region,
};

const FILE_MAGIC: &[u8; 8] = b"CVCLSG02";
const BLOCK_MAGIC: &[u8; 8] = b"CVCLBL02";
const DIRECTORY_MAGIC: &[u8; 8] = b"CVCLDR02";
const FOOTER_MAGIC: &[u8; 8] = b"CVCLFT02";
const MAJOR: u16 = 2;
const MINOR: u16 = 0;
const FEATURES: u64 = 0;
const HEADER_LEN: usize = 64;
const BLOCK_HEADER_LEN: usize = 108;
const DIRECTORY_HEADER_LEN: usize = 16;
const DIRECTORY_ENTRY_LEN: usize = 32;
const FOOTER_LEN: usize = 60;
pub(crate) const AUTHORITY_COLUMN_COUNT: usize = 9;
const COLUMN_COUNT: usize = AUTHORITY_COLUMN_COUNT;
const ROW_DECODED_ESTIMATE: usize = 96;
#[cfg(test)]
const HASH_BUFFER_BYTES: usize = 128 * 1024;

#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct EncodedGroupEntry {
    pub offset: usize,
    pub length: usize,
    pub first_row: usize,
    pub row_count: usize,
    pub block_crc: u32,
}

#[derive(Debug)]
pub(crate) struct ParsedSegment {
    pub groups: crate::directory_owner::ParsedDirectory,
    pub row_count: usize,
    pub min_commit: CommitSeq,
    pub max_commit: CommitSeq,
    pub decoded_estimated_bytes: usize,
    pub content_digest: [u8; 32],
    pub file_digest: Digest,
    pub file_crc32: u32,
    pub payload_codec_usage: PayloadCodecUsage,
}

pub(crate) fn encode(mut rows: Vec<PhysicalRow>, limits: &ColumnarLimits) -> Result<Vec<u8>> {
    rows.sort_by(|left, right| {
        (left.resource_id.as_str(), left.commit_seq)
            .cmp(&(right.resource_id.as_str(), right.commit_seq))
    });
    encode_sorted(rows, limits)
}

pub(crate) fn encode_sorted(rows: Vec<PhysicalRow>, limits: &ColumnarLimits) -> Result<Vec<u8>> {
    let mut encoder = crate::stream_encoder::SortedSegmentEncoder::new(limits.clone())?;
    for row in rows {
        encoder.push(row)?;
    }
    encoder.finish().map(|(bytes, _)| bytes)
}

#[cfg(test)]
fn segment_fixed_estimate() -> Result<usize> {
    HEADER_LEN
        .checked_add(DIRECTORY_HEADER_LEN)
        .and_then(|value| value.checked_add(FOOTER_LEN))
        .ok_or_else(|| limit("segment size estimate overflow"))
}

#[cfg(test)]
fn begin_encoded_segment<S: Read + Write + Seek>(mut sink: S, region_start: u64) -> Result<S> {
    if sink.seek(SeekFrom::End(0)).map_err(io_error)? != region_start {
        return Err(StableError::new(
            "COLUMNAR_ENCODER_SINK",
            "columnar segment sink length must equal its region start",
        ));
    }
    sink.seek(SeekFrom::Start(region_start)).map_err(io_error)?;
    sink.write_all(&[0; HEADER_LEN]).map_err(io_error)?;
    Ok(sink)
}

#[cfg(test)]
fn encode_group_into<S: Read + Write + Seek>(
    sink: &mut S,
    entries: &mut Vec<EncodedGroupEntry>,
    group: &[PhysicalRow],
    first_row: usize,
    region_start: u64,
    limits: &ColumnarLimits,
) -> Result<()> {
    let offset = relative_position(sink, region_start)?;
    let block = encode_group(group)?;
    if block.len() > limits.max_row_group_bytes {
        return Err(limit("encoded row group exceeds configured byte maximum"));
    }
    let block_crc = cognivium_common::checksum::hash(&block[..block.len() - 4]);
    sink.write_all(&block).map_err(io_error)?;
    entries.push(EncodedGroupEntry {
        offset,
        length: block.len(),
        first_row,
        row_count: group.len(),
        block_crc,
    });
    Ok(())
}

#[cfg(test)]
struct FinishedSegment<S> {
    pub sink: S,
    pub encoded_bytes: usize,
    pub digest: Digest,
    pub crc32: u32,
}

#[cfg(test)]
fn finish_encoded_segment<S: Read + Write + Seek>(
    mut sink: S,
    entries: &[EncodedGroupEntry],
    row_count: usize,
    min_commit: CommitSeq,
    max_commit: CommitSeq,
    limits: &ColumnarLimits,
    region_start: u64,
) -> Result<FinishedSegment<S>> {
    let directory_offset = relative_position(&mut sink, region_start)?;
    let mut directory_header = [0u8; DIRECTORY_HEADER_LEN];
    directory_header[..8].copy_from_slice(DIRECTORY_MAGIC);
    put_u32(&mut directory_header, 8, to_u32(entries.len())?);
    sink.write_all(&directory_header).map_err(io_error)?;
    for entry in entries {
        let mut encoded = [0u8; DIRECTORY_ENTRY_LEN];
        put_u64(&mut encoded, 0, to_u64(entry.offset)?);
        put_u64(&mut encoded, 8, to_u64(entry.length)?);
        put_u64(&mut encoded, 16, to_u64(entry.first_row)?);
        put_u32(&mut encoded, 24, to_u32(entry.row_count)?);
        put_u32(&mut encoded, 28, entry.block_crc);
        sink.write_all(&encoded).map_err(io_error)?;
    }
    let footer_offset = relative_position(&mut sink, region_start)?;
    let total_length = footer_offset
        .checked_add(FOOTER_LEN)
        .ok_or_else(|| limit("segment length overflow"))?;
    if total_length > limits.max_segment_bytes {
        return Err(limit("encoded segment exceeds configured maximum"));
    }

    let mut header = [0u8; HEADER_LEN];
    header[..8].copy_from_slice(FILE_MAGIC);
    put_u16(&mut header, 8, MAJOR);
    put_u16(&mut header, 10, MINOR);
    put_u64(&mut header, 12, FEATURES);
    put_u32(&mut header, 20, to_u32(entries.len())?);
    put_u64(&mut header, 24, to_u64(row_count)?);
    put_u64(&mut header, 32, min_commit.0);
    put_u64(&mut header, 40, max_commit.0);
    put_u64(&mut header, 48, to_u64(directory_offset)?);
    let header_crc = cognivium_common::checksum::hash(&header[..56]);
    put_u32(&mut header, 56, header_crc);
    sink.seek(SeekFrom::Start(region_start)).map_err(io_error)?;
    sink.write_all(&header).map_err(io_error)?;
    sink.flush().map_err(io_error)?;

    sink.seek(SeekFrom::Start(region_start)).map_err(io_error)?;
    let mut content_hasher = blake3::Hasher::new();
    let mut file_hasher = blake3::Hasher::new();
    let mut file_crc = cognivium_common::checksum::Hasher::new();
    let mut remaining = footer_offset;
    let mut buffer = vec![0u8; HASH_BUFFER_BYTES.min(remaining.max(1))];
    while remaining > 0 {
        let requested = buffer.len().min(remaining);
        sink.read_exact(&mut buffer[..requested])
            .map_err(io_error)?;
        content_hasher.update(&buffer[..requested]);
        file_hasher.update(&buffer[..requested]);
        file_crc.update(&buffer[..requested]);
        remaining -= requested;
    }

    let mut footer = [0u8; FOOTER_LEN];
    footer[..8].copy_from_slice(FOOTER_MAGIC);
    put_u64(&mut footer, 8, to_u64(directory_offset)?);
    put_u64(&mut footer, 16, to_u64(total_length)?);
    footer[24..56].copy_from_slice(content_hasher.finalize().as_bytes());
    let footer_crc = cognivium_common::checksum::hash(&footer[..56]);
    put_u32(&mut footer, 56, footer_crc);
    sink.write_all(&footer).map_err(io_error)?;
    sink.flush().map_err(io_error)?;
    file_hasher.update(&footer);
    file_crc.update(&footer);
    let digest = Digest {
        algorithm: "blake3".into(),
        value: file_hasher.finalize().to_hex().to_string(),
    };
    Ok(FinishedSegment {
        sink,
        encoded_bytes: total_length,
        digest,
        crc32: file_crc.finalize(),
    })
}

#[cfg(test)]
fn encode_group(rows: &[PhysicalRow]) -> Result<Vec<u8>> {
    let columns = encode_authority_columns(rows)?;
    let min_commit = rows
        .iter()
        .map(|row| row.commit_seq)
        .min()
        .unwrap_or_default();
    let max_commit = rows
        .iter()
        .map(|row| row.commit_seq)
        .max()
        .unwrap_or_default();
    let capacity = columns.iter().try_fold(BLOCK_HEADER_LEN, |bytes, column| {
        bytes
            .checked_add(column.len())
            .ok_or_else(|| limit("row group size overflow"))
    })?;
    let mut bytes = Vec::with_capacity(
        capacity
            .checked_add(4)
            .ok_or_else(|| limit("row group size overflow"))?,
    );
    bytes.extend_from_slice(BLOCK_MAGIC);
    push_u32(&mut bytes, to_u32(rows.len())?);
    push_u32(&mut bytes, 0);
    push_u64(&mut bytes, min_commit.0);
    push_u64(&mut bytes, max_commit.0);
    for column in &columns {
        push_u64(&mut bytes, to_u64(column.len())?);
    }
    let header_crc = cognivium_common::checksum::hash(&bytes);
    push_u32(&mut bytes, header_crc);
    debug_assert_eq!(bytes.len(), BLOCK_HEADER_LEN);
    for column in columns {
        bytes.extend_from_slice(&column);
    }
    let block_crc = cognivium_common::checksum::hash(&bytes);
    push_u32(&mut bytes, block_crc);
    Ok(bytes)
}

#[cfg(test)]
pub(crate) fn encode_v2_fixture(
    mut rows: Vec<PhysicalRow>,
    limits: &ColumnarLimits,
) -> Result<Vec<u8>> {
    limits.validate()?;
    let _ = segment_fixed_estimate()?;
    rows.sort_by(|left, right| {
        (left.resource_id.as_str(), left.commit_seq)
            .cmp(&(right.resource_id.as_str(), right.commit_seq))
    });
    for row in &rows {
        limits.validate_row(row)?;
    }
    verify_rows(&rows)?;
    let min_commit = rows
        .iter()
        .map(|row| row.commit_seq)
        .min()
        .unwrap_or_default();
    let max_commit = rows
        .iter()
        .map(|row| row.commit_seq)
        .max()
        .unwrap_or_default();
    let mut sink = begin_encoded_segment(Cursor::new(Vec::new()), 0)?;
    let mut entries = Vec::new();
    for (group_index, group) in rows.chunks(limits.row_group_rows).enumerate() {
        encode_group_into(
            &mut sink,
            &mut entries,
            group,
            group_index * limits.row_group_rows,
            0,
            limits,
        )?;
    }
    let finished = finish_encoded_segment(
        sink,
        &entries,
        rows.len(),
        min_commit,
        max_commit,
        limits,
        0,
    )?;
    let _ = (&finished.digest, finished.encoded_bytes, finished.crc32);
    Ok(finished.sink.into_inner())
}

pub(crate) fn encode_authority_columns(
    rows: &[PhysicalRow],
) -> Result<[Vec<u8>; AUTHORITY_COLUMN_COUNT]> {
    let (ids, id_ordinals) = dictionary::build(rows.iter().map(|row| row.resource_id.as_str()));
    let (types, type_ordinals) = dictionary::build(rows.iter().map(|row| row.type_url.as_str()));
    Ok([
        dictionary::encode(&ids)?,
        encode_u32_column(&id_ordinals),
        dictionary::encode(&types)?,
        encode_u32_column(&type_ordinals),
        encode_commit_deltas(rows, &id_ordinals)?,
        encode_schema_rle(rows)?,
        encode_operations(rows),
        encode_payload_offsets(rows)?,
        rows.iter()
            .flat_map(|row| row.payload.iter().copied())
            .collect(),
    ])
}

pub(crate) fn parse_source(
    source: &dyn ByteSource,
    region: Range<u64>,
    limits: &ColumnarLimits,
    memory: &ReadMemoryPool,
) -> Result<ParsedSegment> {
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
    if header.get(..8) != Some(FILE_MAGIC.as_slice()) {
        return Err(corrupt("segment magic is invalid"));
    }
    if read_u16_at(&header, 8)? != MAJOR || read_u16_at(&header, 10)? > MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "columnar segment version is unsupported",
        ));
    }
    if read_u64_at(&header, 12)? != FEATURES {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "columnar segment requires unknown features",
        ));
    }
    if read_u32_at(&header, 56)? != cognivium_common::checksum::hash(&header[..56])
        || read_u32_at(&header, 60)? != 0
    {
        return Err(corrupt(
            "segment header checksum or reserved bytes are invalid",
        ));
    }
    let group_count = to_usize(read_u32_at(&header, 20)?.into())?;
    let row_count = to_usize(read_u64_at(&header, 24)?)?;
    if group_count > limits.max_row_groups || row_count > limits.max_rows {
        return Err(limit("segment declared counts exceed configured maximum"));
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
    let content_digest = footer[24..56]
        .try_into()
        .map_err(|_| corrupt("segment content digest is truncated"))?;
    let expected_directory_len = DIRECTORY_HEADER_LEN
        .checked_add(
            group_count
                .checked_mul(DIRECTORY_ENTRY_LEN)
                .ok_or_else(|| corrupt("directory size overflow"))?,
        )
        .ok_or_else(|| corrupt("directory size overflow"))?;
    if directory_offset < HEADER_LEN
        || directory_offset
            .checked_add(expected_directory_len)
            .ok_or_else(|| corrupt("directory offset overflow"))?
            != footer_offset
    {
        return Err(corrupt("segment directory is invalid"));
    }
    let directory = read_region(
        source,
        &region,
        directory_offset,
        expected_directory_len,
        memory,
    )?;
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
    let mut content_hasher = blake3::Hasher::new();
    let mut file_hasher = blake3::Hasher::new();
    let mut file_crc = cognivium_common::checksum::Hasher::new();
    content_hasher.update(&header);
    file_hasher.update(&header);
    file_crc.update(&header);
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
        {
            return Err(corrupt("row group directory is not canonical"));
        }
        if length < BLOCK_HEADER_LEN + 4 || length > limits.max_row_group_bytes {
            return Err(limit("row group byte length exceeds configured maximum"));
        }
        let end = offset
            .checked_add(length)
            .ok_or_else(|| corrupt("row group range overflow"))?;
        if end > directory_offset {
            return Err(corrupt("row group is truncated"));
        }
        let block = read_region(source, &region, offset, length, memory)?;
        content_hasher.update(&block);
        file_hasher.update(&block);
        file_crc.update(&block);
        if read_u32_at(&block, length - 4)? != declared_crc
            || cognivium_common::checksum::hash(&block[..length - 4]) != declared_crc
        {
            return Err(corrupt("row group checksum is invalid"));
        }
        let mut parsed = decode_group(
            &block,
            limits,
            offset,
            first_row,
            crate::parse_memory::ParseAdmission::source(memory, &mut groups),
        )?;
        let decoded_rows = &parsed.rows;
        if parsed
            .metadata
            .as_ref()
            .expect("source metadata")
            .row_count()
            != declared_rows
            || decoded_rows.len() != declared_rows
        {
            return Err(corrupt("row group count does not match directory"));
        }
        if let Some(first) = decoded_rows.first() {
            let first_key = (first.resource_id.as_str(), first.commit_seq);
            if !previous_last.precedes(first_key.0, first_key.1) {
                return Err(corrupt("segment MVCC rows are not strictly ordered"));
            }
        }
        if index + 1 < group_count
            && let Some(row) = decoded_rows.last()
        {
            previous_last.update(row.resource_id.as_str(), row.commit_seq, memory)?;
        }
        total_payload = decoded_rows.iter().try_fold(total_payload, |bytes, row| {
            bytes
                .checked_add(row.payload.len())
                .ok_or_else(|| limit("decoded payload byte count overflow"))
        })?;
        if total_payload > limits.max_total_payload_bytes {
            return Err(limit("decoded payload bytes exceed configured maximum"));
        }
        decoded_estimated_bytes =
            decoded_rows_estimate_from(decoded_estimated_bytes, decoded_rows)?;
        expected_offset = end;
        expected_first_row = expected_first_row
            .checked_add(declared_rows)
            .ok_or_else(|| corrupt("row count overflow"))?;
        groups.push_parsed(parsed.take_source_metadata()?)?;
    }
    let groups = groups.finish()?;
    if expected_offset != directory_offset || expected_first_row != row_count {
        return Err(corrupt("row groups do not cover the declared segment"));
    }
    content_hasher.update(&directory);
    file_hasher.update(&directory);
    file_crc.update(&directory);
    if content_hasher.finalize().as_bytes() != &content_digest {
        return Err(corrupt("segment strong digest is invalid"));
    }
    file_hasher.update(&footer);
    file_crc.update(&footer);
    let file_digest = Digest {
        algorithm: "blake3".into(),
        value: file_hasher.finalize().to_hex().to_string(),
    };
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
    Ok(ParsedSegment {
        groups,
        row_count,
        min_commit,
        max_commit,
        decoded_estimated_bytes,
        content_digest,
        file_digest,
        file_crc32: file_crc.finalize(),
        payload_codec_usage: PayloadCodecUsage::default(),
    })
}

pub(crate) fn decoded_rows_estimate(rows: &[PhysicalRow]) -> Result<usize> {
    decoded_rows_estimate_from(0, rows)
}

fn read_region<'a>(
    source: &'a dyn ByteSource,
    region: &Range<u64>,
    offset: usize,
    length: usize,
    memory: &ReadMemoryPool,
) -> Result<GovernedSourceBytes<'a>> {
    let relative_end = offset
        .checked_add(length)
        .ok_or_else(|| corrupt("segment relative range overflow"))?;
    let relative_end = u64::try_from(relative_end)
        .map_err(|_| limit("segment relative range exceeds the byte address space"))?;
    let region_length = region
        .end
        .checked_sub(region.start)
        .ok_or_else(|| corrupt("segment source region is invalid"))?;
    if relative_end > region_length {
        return Err(corrupt("segment source region is truncated"));
    }
    let physical_offset = region
        .start
        .checked_add(
            u64::try_from(offset)
                .map_err(|_| limit("segment offset exceeds the byte address space"))?,
        )
        .ok_or_else(|| corrupt("segment physical offset overflow"))?;
    read_source_bytes_governed(source, physical_offset, length, memory)
        .map_err(columnar_source_error)
}

fn decoded_rows_estimate_from(mut total: usize, rows: &[PhysicalRow]) -> Result<usize> {
    for row in rows {
        total = total
            .checked_add(row.resource_id.as_str().len())
            .and_then(|value| value.checked_add(row.type_url.len()))
            .and_then(|value| value.checked_add(row.payload.len()))
            .and_then(|value| value.checked_add(ROW_DECODED_ESTIMATE))
            .ok_or_else(|| limit("decoded row byte estimate overflow"))?;
    }
    Ok(total)
}

fn verify_footer(footer: &[u8], segment_len: usize, directory_offset: usize) -> Result<()> {
    if footer.get(..8) != Some(FOOTER_MAGIC.as_slice())
        || to_usize(read_u64_at(footer, 8)?)? != directory_offset
        || to_usize(read_u64_at(footer, 16)?)? != segment_len
        || read_u32_at(footer, 56)? != cognivium_common::checksum::hash(&footer[..56])
    {
        return Err(corrupt("segment footer is invalid"));
    }
    Ok(())
}

pub(crate) fn decode_group(
    block: &[u8],
    limits: &ColumnarLimits,
    absolute_offset: usize,
    first_row: usize,
    mut admission: crate::parse_memory::ParseAdmission<'_, '_>,
) -> Result<crate::parse_memory::ParsedBlock> {
    if block.len() < BLOCK_HEADER_LEN + 4
        || block.get(..8) != Some(BLOCK_MAGIC.as_slice())
        || read_u32_at(block, 12)? != 0
        || read_u32_at(block, 104)? != cognivium_common::checksum::hash(&block[..104])
    {
        return Err(corrupt("row group header is invalid"));
    }
    let row_count = to_usize(read_u32_at(block, 8)?.into())?;
    if row_count == 0 || row_count > limits.row_group_rows {
        return Err(corrupt("row group row count is invalid"));
    }
    let min_commit = CommitSeq(read_u64_at(block, 16)?);
    let max_commit = CommitSeq(read_u64_at(block, 24)?);
    if min_commit > max_commit {
        return Err(corrupt("row group commit range is invalid"));
    }
    let mut lengths = [0usize; COLUMN_COUNT];
    for (index, length) in lengths.iter_mut().enumerate() {
        *length = to_usize(read_u64_at(block, 32 + index * 8)?)?;
    }
    let data_end = lengths
        .iter()
        .try_fold(BLOCK_HEADER_LEN, |offset, length| {
            offset
                .checked_add(*length)
                .ok_or_else(|| corrupt("row group column range overflow"))
        })?;
    if data_end.checked_add(4) != Some(block.len()) {
        return Err(corrupt("row group column lengths are inconsistent"));
    }
    let columns = split_columns(block, &lengths)?;
    let copies = usize::from(!admission.rows_prepaid);
    let (_, scratch) = admission.authority(
        columns[0],
        columns[2],
        row_count,
        columns[8].len(),
        copies,
        0,
        limits,
    )?;
    let rows = decode_authority_columns(columns, row_count, limits)?;
    let actual_min = rows
        .iter()
        .map(|row| row.commit_seq)
        .min()
        .unwrap_or_default();
    let actual_max = rows
        .iter()
        .map(|row| row.commit_seq)
        .max()
        .unwrap_or_default();
    if actual_min != min_commit || actual_max != max_commit {
        return Err(corrupt("row group commit range is inconsistent"));
    }
    let decoded_estimated_bytes = decoded_rows_estimate(&rows)?;
    if decoded_estimated_bytes > limits.max_decoded_row_group_bytes {
        return Err(limit("decoded row group exceeds configured memory maximum"));
    }
    let metadata = if admission.keep_metadata {
        let unique_resource_ids = rows
            .windows(2)
            .all(|pair| pair[0].resource_id != pair[1].resource_id);
        Some(
            admission.metadata_from_rows(&rows, None, || crate::model::GroupMetadataFields {
                offset: absolute_offset,
                length: block.len(),
                first_row,
                row_count,
                decoded_estimated_bytes,
                governed_header_memory: None,
                min_commit,
                max_commit,
                unique_resource_ids,
                storage: GroupStorage::V2,
            })?,
        )
    } else {
        None
    };
    Ok(crate::parse_memory::ParsedBlock {
        metadata,
        rows,
        payload_codec_usage: PayloadCodecUsage::default(),
        _scratch: scratch,
    })
}

pub(crate) fn decode_authority_columns(
    columns: [&[u8]; AUTHORITY_COLUMN_COUNT],
    row_count: usize,
    limits: &ColumnarLimits,
) -> Result<Vec<PhysicalRow>> {
    let (headers, ranges) = decode_authority_headers(
        [
            columns[0], columns[1], columns[2], columns[3], columns[4], columns[5], columns[6],
            columns[7],
        ],
        columns[8].len(),
        row_count,
        limits,
    )?;
    let mut rows = Vec::with_capacity(row_count);
    for (header, range) in headers.into_iter().zip(ranges) {
        let row = PhysicalRow {
            resource_id: header.resource_id,
            commit_seq: header.commit_seq,
            type_url: header.type_url,
            schema_version: header.schema_version,
            operation: header.operation,
            payload: columns[8][range].to_vec(),
        };
        limits
            .validate_row(&row)
            .map_err(|_| corrupt("stored row is invalid"))?;
        rows.push(row);
    }
    verify_rows(&rows)?;
    Ok(rows)
}

#[cfg(test)]
mod single_tests;

pub(crate) fn decode_authority_headers(
    columns: [&[u8]; AUTHORITY_COLUMN_COUNT - 1],
    payload_bytes: usize,
    row_count: usize,
    limits: &ColumnarLimits,
) -> Result<(Vec<RowHeader>, Vec<Range<usize>>)> {
    if row_count == 1 {
        // Validate the columns in wire order, just as in decode_header_rows.
        // Neither a dictionary table nor a per-column vector is needed here.
        let id = single_string(columns[0], columns[1], limits.max_resource_id_bytes)?;
        let ty = single_string(columns[2], columns[3], limits.max_type_url_bytes)?;
        let mut cursor = 0;
        let commit = decode_varint(columns[4], &mut cursor)?;
        if cursor != columns[4].len() {
            return Err(corrupt("commit delta column has trailing bytes"));
        }
        let schema = schema_at(columns[5], 1, 0)?;
        let operation = operation_at(columns[6], 1, 0)?;
        if columns[7].len() != 2 * size_of::<u64>() {
            return Err(corrupt("payload offsets length is invalid"));
        }
        // Convert both offsets before checking bounds, including on 32-bit hosts.
        let start = to_usize(read_u64_at(columns[7], 0)?)?;
        let end = to_usize(read_u64_at(columns[7], 8)?)?;
        if start != 0 || end != payload_bytes {
            return Err(corrupt("payload offsets are invalid"));
        }
        let range = start..end;
        let header = checked_header(id, ty, commit, schema, operation, range.len(), limits)?;
        return Ok((vec![header], vec![range]));
    }
    decode_header_rows(columns, payload_bytes, row_count, limits)
}

fn single_string<'a>(dictionary: &'a [u8], ordinal: &[u8], max_bytes: usize) -> Result<&'a str> {
    let value = dictionary::single_value(dictionary, max_bytes)?;
    let Some(value) = value.filter(|_| ordinal.len() == 4) else {
        return Err(corrupt("ordinal column length is invalid"));
    };
    if ordinal != 0u32.to_le_bytes() {
        return Err(corrupt("dictionary ordinal is out of range"));
    }
    Ok(value)
}

fn checked_header(
    id: &str,
    type_url: &str,
    commit: u64,
    schema_version: u32,
    operation: RowOperation,
    payload_len: usize,
    limits: &ColumnarLimits,
) -> Result<RowHeader> {
    let resource_id =
        ResourceId::parse(id).map_err(|_| corrupt("stored resource ID is invalid"))?;
    if type_url.trim().is_empty()
        || type_url.len() > limits.max_type_url_bytes
        || schema_version == 0
        || operation == RowOperation::Delete && payload_len != 0
        || payload_len > limits.max_payload_bytes
    {
        return Err(corrupt("stored row header is invalid"));
    }
    Ok(RowHeader {
        resource_id,
        commit_seq: CommitSeq(commit),
        type_url: type_url.to_owned(),
        schema_version,
        operation,
    })
}

fn decode_header_rows(
    columns: [&[u8]; AUTHORITY_COLUMN_COUNT - 1],
    payload_bytes: usize,
    row_count: usize,
    limits: &ColumnarLimits,
) -> Result<(Vec<RowHeader>, Vec<Range<usize>>)> {
    let ids = dictionary::decode(columns[0], row_count, limits.max_resource_id_bytes)?;
    let id_ordinals = decode_u32_column(columns[1], row_count, ids.len())?;
    let types = dictionary::decode(columns[2], row_count, limits.max_type_url_bytes)?;
    let type_ordinals = decode_u32_column(columns[3], row_count, types.len())?;
    let commits = decode_commit_deltas(columns[4], &id_ordinals)?;
    let schemas = decode_schema_rle(columns[5], row_count)?;
    let operations = decode_operations(columns[6], row_count)?;
    let payload_ranges = decode_payload_offsets(columns[7], payload_bytes, row_count)?;
    let mut headers = Vec::with_capacity(row_count);
    for index in 0..row_count {
        headers.push(checked_header(
            &ids[id_ordinals[index] as usize],
            &types[type_ordinals[index] as usize],
            commits[index],
            schemas[index],
            operations[index],
            payload_ranges[index].len(),
            limits,
        )?);
    }
    if headers.windows(2).any(|pair| {
        (&pair[0].resource_id, pair[0].commit_seq) >= (&pair[1].resource_id, pair[1].commit_seq)
    }) {
        return Err(corrupt("row group MVCC rows are not strictly ordered"));
    }
    Ok((headers, payload_ranges))
}

pub(crate) fn decode_authority_visible_header(
    columns: [&[u8]; COLUMN_COUNT - 1],
    payload_logical_bytes: usize,
    row_count: usize,
    limits: &ColumnarLimits,
    resource_id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<(crate::model::RowHeader, Range<usize>)>> {
    let (id_count, Some(target_ordinal)) = dictionary::find_ordinal(
        columns[0],
        resource_id.as_str(),
        row_count,
        limits.max_resource_id_bytes,
    )?
    else {
        return Ok(None);
    };
    validate_fixed_ordinals(columns[1], row_count, id_count, true)?;
    let first = ordinal_partition_point(columns[1], row_count, target_ordinal, false)?;
    let end = ordinal_partition_point(columns[1], row_count, target_ordinal, true)?;
    if first == end {
        return Ok(None);
    }

    let mut commit_cursor = 0usize;
    let mut previous_id = None;
    let mut previous_commit = 0u64;
    let mut selected = None;
    for index in 0..end {
        let id = fixed_ordinal_at(columns[1], index)?;
        let encoded = decode_varint(columns[4], &mut commit_cursor)?;
        let commit = if previous_id == Some(id) {
            previous_commit
                .checked_add(encoded)
                .filter(|_| encoded > 0)
                .ok_or_else(|| corrupt("commit delta is invalid"))?
        } else {
            encoded
        };
        if index >= first && commit <= snapshot.0 {
            selected = Some((index, commit));
        }
        previous_id = Some(id);
        previous_commit = commit;
    }
    let Some((index, commit)) = selected else {
        return Ok(None);
    };

    let type_count = dictionary::entry_count(columns[2], row_count)?;
    validate_fixed_ordinals(columns[3], row_count, type_count, false)?;
    let type_ordinal = fixed_ordinal_at(columns[3], index)?;
    let type_url = dictionary::value_at(
        columns[2],
        type_ordinal,
        row_count,
        limits.max_type_url_bytes,
    )?;
    let schema_version = schema_at(columns[5], row_count, index)?;
    let operation = operation_at(columns[6], row_count, index)?;
    let payload_range = payload_range_at(columns[7], payload_logical_bytes, row_count, index)?;
    if type_url.trim().is_empty()
        || schema_version == 0
        || payload_range.len() > limits.max_payload_bytes
        || operation == RowOperation::Delete && !payload_range.is_empty()
    {
        return Err(corrupt("stored row header is invalid"));
    }
    Ok(Some((
        crate::model::RowHeader {
            resource_id: resource_id.clone(),
            commit_seq: CommitSeq(commit),
            type_url,
            schema_version,
            operation,
        },
        payload_range,
    )))
}

#[derive(Debug)]
pub(crate) struct VisibleHeader {
    pub output_index: usize,
    pub header: crate::model::RowHeader,
    pub payload_range: Range<usize>,
}

pub(crate) fn decode_authority_visible_headers_batch(
    columns: [&[u8]; COLUMN_COUNT - 1],
    payload_logical_bytes: usize,
    row_count: usize,
    limits: &ColumnarLimits,
    candidates: &[(usize, &ResourceId)],
    snapshot: CommitSeq,
) -> Result<Vec<VisibleHeader>> {
    if candidates.len() > limits.max_lazy_materializations_per_batch {
        return Err(limit("point batch exceeds lazy materialization limit"));
    }
    let (id_count, present) = dictionary::find_ordinals(
        columns[0],
        candidates.iter().map(|(_, id)| id.as_str()),
        row_count,
        limits.max_resource_id_bytes,
    )?;
    validate_fixed_ordinals(columns[1], row_count, id_count, true)?;
    let mut positions: Vec<(usize, usize, u64)> = Vec::with_capacity(present.len());
    let mut commit_cursor = 0usize;
    let mut previous_id = None;
    let mut previous_commit = 0u64;
    let mut target = 0usize;
    for index in 0..row_count {
        let id = fixed_ordinal_at(columns[1], index)?;
        let encoded = decode_varint(columns[4], &mut commit_cursor)?;
        let commit = if previous_id == Some(id) {
            previous_commit
                .checked_add(encoded)
                .filter(|_| encoded > 0)
                .ok_or_else(|| corrupt("commit delta is invalid"))?
        } else {
            encoded
        };
        while target < present.len() && present[target].0 < id {
            target += 1;
        }
        if target < present.len() && present[target].0 == id && commit <= snapshot.0 {
            // IDs are ordered and commits increase within one ID. Only the
            // last selection can be superseded by the current row.
            let request = present[target].1;
            let position = (request, index, commit);
            match positions.last_mut() {
                Some(last) if last.0 == request => *last = position,
                _ => positions.push(position),
            }
        }
        previous_id = Some(id);
        previous_commit = commit;
    }
    if commit_cursor != columns[4].len() {
        return Err(corrupt("commit delta column has trailing bytes"));
    }

    drop(present);
    let indexes = positions
        .iter()
        .map(|(_, index, _)| *index)
        .collect::<Vec<_>>();
    let type_count = dictionary::entry_count(columns[2], row_count)?;
    validate_fixed_ordinals(columns[3], row_count, type_count, false)?;
    let type_ordinals = indexes
        .iter()
        .map(|index| fixed_ordinal_at(columns[3], *index))
        .collect::<Result<Vec<_>>>()?;
    let types = dictionary::values_at(
        columns[2],
        &type_ordinals,
        row_count,
        limits.max_type_url_bytes,
    )?;
    let schemas = schema_values_at(columns[5], row_count, &indexes)?;
    let operations = operation_values_at(columns[6], row_count, &indexes)?;
    let payload_ranges = payload_ranges_at(columns[7], payload_logical_bytes, row_count, &indexes)?;
    let mut output = Vec::with_capacity(positions.len());
    for ((((request, _, commit), type_url), schema_version), (operation, payload_range)) in
        positions
            .into_iter()
            .zip(types)
            .zip(schemas)
            .zip(operations.into_iter().zip(payload_ranges))
    {
        if type_url.trim().is_empty()
            || schema_version == 0
            || payload_range.len() > limits.max_payload_bytes
            || operation == RowOperation::Delete && !payload_range.is_empty()
        {
            return Err(corrupt("stored row header is invalid"));
        }
        let (output_index, id) = candidates[request];
        output.push(VisibleHeader {
            output_index,
            header: crate::model::RowHeader {
                resource_id: id.clone(),
                commit_seq: CommitSeq(commit),
                type_url,
                schema_version,
                operation,
            },
            payload_range,
        });
    }
    Ok(output)
}

fn schema_values_at(bytes: &[u8], row_count: usize, selected: &[usize]) -> Result<Vec<u32>> {
    if selected.windows(2).any(|pair| pair[0] >= pair[1]) || bytes.len() < 4 {
        return Err(corrupt("schema batch selection is invalid"));
    }
    let runs = to_usize(read_u32_at(bytes, 0)?.into())?;
    if bytes.len()
        != 4usize
            .checked_add(
                runs.checked_mul(8)
                    .ok_or_else(|| corrupt("RLE size overflow"))?,
            )
            .ok_or_else(|| corrupt("RLE size overflow"))?
    {
        return Err(corrupt("schema RLE column length is invalid"));
    }
    let mut output = Vec::with_capacity(selected.len());
    let mut requested = 0usize;
    let mut covered = 0usize;
    let mut previous = None;
    for run in 0..runs {
        let value = read_u32_at(bytes, 4 + run * 8)?;
        let count = to_usize(read_u32_at(bytes, 8 + run * 8)?.into())?;
        let end = covered
            .checked_add(count)
            .ok_or_else(|| corrupt("RLE row count overflow"))?;
        if value == 0 || count == 0 || previous == Some(value) || end > row_count {
            return Err(corrupt("schema RLE run is non-canonical"));
        }
        while requested < selected.len() && selected[requested] < end {
            if selected[requested] < covered {
                return Err(corrupt("schema batch selection is invalid"));
            }
            output.push(value);
            requested += 1;
        }
        covered = end;
        previous = Some(value);
    }
    if covered != row_count || requested != selected.len() {
        return Err(corrupt("schema RLE rows do not match row count"));
    }
    Ok(output)
}

fn operation_values_at(
    bytes: &[u8],
    row_count: usize,
    selected: &[usize],
) -> Result<Vec<RowOperation>> {
    if selected.windows(2).any(|pair| pair[0] >= pair[1])
        || selected.last().is_some_and(|index| *index >= row_count)
        || bytes.len() != row_count.div_ceil(8)
    {
        return Err(corrupt("operation batch selection is invalid"));
    }
    let used = row_count % 8;
    if used != 0
        && bytes
            .last()
            .is_some_and(|value| *value & !((1u8 << used) - 1) != 0)
    {
        return Err(corrupt("operation bitmap padding is non-zero"));
    }
    Ok(selected
        .iter()
        .map(|index| {
            if bytes[*index / 8] & (1 << (*index % 8)) == 0 {
                RowOperation::Delete
            } else {
                RowOperation::Put
            }
        })
        .collect())
}

fn payload_ranges_at(
    bytes: &[u8],
    data_len: usize,
    rows: usize,
    selected: &[usize],
) -> Result<Vec<Range<usize>>> {
    let count = rows
        .checked_add(1)
        .ok_or_else(|| corrupt("payload offset count overflow"))?;
    if selected.windows(2).any(|pair| pair[0] >= pair[1])
        || selected.last().is_some_and(|index| *index >= rows)
        || bytes.len()
            != count
                .checked_mul(8)
                .ok_or_else(|| corrupt("payload offset size overflow"))?
    {
        return Err(corrupt("payload offsets are invalid"));
    }
    let mut output = Vec::with_capacity(selected.len());
    let mut requested = 0usize;
    let mut previous = to_usize(read_u64_at(bytes, 0)?)?;
    if previous != 0 {
        return Err(corrupt("payload offsets are invalid"));
    }
    for index in 0..rows {
        let next = to_usize(read_u64_at(bytes, (index + 1) * 8)?)?;
        if previous > next || next > data_len {
            return Err(corrupt("payload offsets are invalid"));
        }
        if requested < selected.len() && selected[requested] == index {
            output.push(previous..next);
            requested += 1;
        }
        previous = next;
    }
    if previous != data_len || requested != selected.len() {
        return Err(corrupt("payload offsets are invalid"));
    }
    Ok(output)
}

pub(crate) fn decode_visible(
    block: &[u8],
    limits: &ColumnarLimits,
    resource_id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    let (row_count, columns) = point_columns(block, limits)?;
    let (id_count, Some(target_ordinal)) = dictionary::find_ordinal(
        columns[0],
        resource_id.as_str(),
        row_count,
        limits.max_resource_id_bytes,
    )?
    else {
        return Ok(None);
    };
    validate_fixed_ordinals(columns[1], row_count, id_count, true)?;
    let first = ordinal_partition_point(columns[1], row_count, target_ordinal, false)?;
    let end = ordinal_partition_point(columns[1], row_count, target_ordinal, true)?;
    if first == end {
        return Ok(None);
    }

    let mut commit_cursor = 0usize;
    let mut previous_id = None;
    let mut previous_commit = 0u64;
    let mut selected = None;
    for index in 0..end {
        let id = fixed_ordinal_at(columns[1], index)?;
        let encoded = decode_varint(columns[4], &mut commit_cursor)?;
        let commit = if previous_id == Some(id) {
            previous_commit
                .checked_add(encoded)
                .filter(|_| encoded > 0)
                .ok_or_else(|| corrupt("commit delta is invalid"))?
        } else {
            encoded
        };
        if index >= first && commit <= snapshot.0 {
            selected = Some((index, commit));
        }
        previous_id = Some(id);
        previous_commit = commit;
    }
    let Some((index, commit)) = selected else {
        return Ok(None);
    };

    let type_count = dictionary::entry_count(columns[2], row_count)?;
    validate_fixed_ordinals(columns[3], row_count, type_count, false)?;
    let type_ordinal = fixed_ordinal_at(columns[3], index)?;
    let type_url = dictionary::value_at(
        columns[2],
        type_ordinal,
        row_count,
        limits.max_type_url_bytes,
    )?;
    let schema_version = schema_at(columns[5], row_count, index)?;
    let operation = operation_at(columns[6], row_count, index)?;
    let payload_range = payload_range_at(columns[7], columns[8].len(), row_count, index)?;
    let row = PhysicalRow {
        resource_id: resource_id.clone(),
        commit_seq: CommitSeq(commit),
        type_url,
        schema_version,
        operation,
        payload: columns[8][payload_range].to_vec(),
    };
    limits
        .validate_row(&row)
        .map_err(|_| corrupt("stored row is invalid"))?;
    Ok(Some(row))
}

fn point_columns<'a>(
    block: &'a [u8],
    limits: &ColumnarLimits,
) -> Result<(usize, [&'a [u8]; COLUMN_COUNT])> {
    if block.len() < BLOCK_HEADER_LEN + 4
        || block.get(..8) != Some(BLOCK_MAGIC.as_slice())
        || read_u32_at(block, 12)? != 0
        || read_u32_at(block, 104)? != cognivium_common::checksum::hash(&block[..104])
    {
        return Err(corrupt("row group header is invalid"));
    }
    let row_count = to_usize(read_u32_at(block, 8)?.into())?;
    if row_count == 0 || row_count > limits.row_group_rows {
        return Err(corrupt("row group row count is invalid"));
    }
    let mut lengths = [0usize; COLUMN_COUNT];
    for (index, length) in lengths.iter_mut().enumerate() {
        *length = to_usize(read_u64_at(block, 32 + index * 8)?)?;
    }
    let data_end = lengths
        .iter()
        .try_fold(BLOCK_HEADER_LEN, |offset, length| {
            offset
                .checked_add(*length)
                .ok_or_else(|| corrupt("row group column range overflow"))
        })?;
    if data_end.checked_add(4) != Some(block.len()) {
        return Err(corrupt("row group column lengths are inconsistent"));
    }
    Ok((row_count, split_columns(block, &lengths)?))
}

fn validate_fixed_ordinals(
    bytes: &[u8],
    rows: usize,
    dictionary_len: usize,
    require_ordered: bool,
) -> Result<()> {
    if dictionary_len == 0
        || bytes.len()
            != rows
                .checked_mul(4)
                .ok_or_else(|| corrupt("ordinal size overflow"))?
    {
        return Err(corrupt("ordinal column length is invalid"));
    }
    let mut previous = None;
    for index in 0..rows {
        let value = fixed_ordinal_at(bytes, index)?;
        if value as usize >= dictionary_len
            || require_ordered && previous.is_some_and(|prior| prior > value)
        {
            return Err(corrupt("dictionary ordinal is out of range or unordered"));
        }
        previous = Some(value);
    }
    Ok(())
}

fn fixed_ordinal_at(bytes: &[u8], index: usize) -> Result<u32> {
    let offset = index
        .checked_mul(4)
        .ok_or_else(|| corrupt("ordinal offset overflow"))?;
    read_u32_at(bytes, offset)
}

fn ordinal_partition_point(
    bytes: &[u8],
    rows: usize,
    target: u32,
    include_equal: bool,
) -> Result<usize> {
    let mut left = 0usize;
    let mut right = rows;
    while left < right {
        let middle = left + (right - left) / 2;
        let value = fixed_ordinal_at(bytes, middle)?;
        if value < target || include_equal && value == target {
            left = middle + 1;
        } else {
            right = middle;
        }
    }
    Ok(left)
}

fn schema_at(bytes: &[u8], row_count: usize, selected: usize) -> Result<u32> {
    if bytes.len() < 4 {
        return Err(corrupt("schema RLE column is truncated"));
    }
    let runs = to_usize(read_u32_at(bytes, 0)?.into())?;
    if bytes.len()
        != 4usize
            .checked_add(
                runs.checked_mul(8)
                    .ok_or_else(|| corrupt("RLE size overflow"))?,
            )
            .ok_or_else(|| corrupt("RLE size overflow"))?
    {
        return Err(corrupt("schema RLE column length is invalid"));
    }
    let mut covered = 0usize;
    let mut previous = None;
    let mut result = None;
    for run in 0..runs {
        let value = read_u32_at(bytes, 4 + run * 8)?;
        let count = to_usize(read_u32_at(bytes, 8 + run * 8)?.into())?;
        let end = covered
            .checked_add(count)
            .ok_or_else(|| corrupt("RLE row count overflow"))?;
        if value == 0 || count == 0 || previous == Some(value) || end > row_count {
            return Err(corrupt("schema RLE run is non-canonical"));
        }
        if covered <= selected && selected < end {
            result = Some(value);
        }
        covered = end;
        previous = Some(value);
    }
    if covered != row_count {
        return Err(corrupt("schema RLE rows do not match row count"));
    }
    result.ok_or_else(|| corrupt("selected schema row is out of range"))
}

fn operation_at(bytes: &[u8], row_count: usize, selected: usize) -> Result<RowOperation> {
    if selected >= row_count || bytes.len() != row_count.div_ceil(8) {
        return Err(corrupt("operation bitmap length is invalid"));
    }
    let used = row_count % 8;
    if used != 0
        && bytes
            .last()
            .is_some_and(|value| *value & !((1u8 << used) - 1) != 0)
    {
        return Err(corrupt("operation bitmap padding is non-zero"));
    }
    Ok(if bytes[selected / 8] & (1 << (selected % 8)) == 0 {
        RowOperation::Delete
    } else {
        RowOperation::Put
    })
}

fn payload_range_at(
    bytes: &[u8],
    data_len: usize,
    rows: usize,
    selected: usize,
) -> Result<std::ops::Range<usize>> {
    let count = rows
        .checked_add(1)
        .ok_or_else(|| corrupt("payload offset count overflow"))?;
    if selected >= rows
        || bytes.len()
            != count
                .checked_mul(8)
                .ok_or_else(|| corrupt("payload offset size overflow"))?
        || to_usize(read_u64_at(bytes, 0)?)? != 0
        || to_usize(read_u64_at(bytes, rows * 8)?)? != data_len
    {
        return Err(corrupt("payload offsets are invalid"));
    }
    let start = to_usize(read_u64_at(bytes, selected * 8)?)?;
    let end = to_usize(read_u64_at(bytes, (selected + 1) * 8)?)?;
    if start > end || end > data_len {
        return Err(corrupt("selected payload range is invalid"));
    }
    Ok(start..end)
}

fn split_columns<'a>(
    block: &'a [u8],
    lengths: &[usize; COLUMN_COUNT],
) -> Result<[&'a [u8]; COLUMN_COUNT]> {
    let mut cursor = BLOCK_HEADER_LEN;
    let mut columns = [&[][..]; COLUMN_COUNT];
    for (index, length) in lengths.iter().enumerate() {
        let end = cursor
            .checked_add(*length)
            .ok_or_else(|| corrupt("column offset overflow"))?;
        columns[index] = block
            .get(cursor..end)
            .ok_or_else(|| corrupt("column is truncated"))?;
        cursor = end;
    }
    Ok(columns)
}

fn verify_rows(rows: &[PhysicalRow]) -> Result<()> {
    for pair in rows.windows(2) {
        let left = (&pair[0].resource_id, pair[0].commit_seq);
        let right = (&pair[1].resource_id, pair[1].commit_seq);
        if left >= right {
            return Err(corrupt("row group MVCC rows are not strictly ordered"));
        }
    }
    Ok(())
}

fn encode_u32_column(values: &[u32]) -> Vec<u8> {
    values
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect()
}

fn decode_u32_column(bytes: &[u8], rows: usize, dictionary_len: usize) -> Result<Vec<u32>> {
    if dictionary_len == 0
        || bytes.len()
            != rows
                .checked_mul(4)
                .ok_or_else(|| corrupt("ordinal size overflow"))?
    {
        return Err(corrupt("ordinal column length is invalid"));
    }
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| {
            let value = u32::from_le_bytes(*chunk);
            if value as usize >= dictionary_len {
                Err(corrupt("dictionary ordinal is out of range"))
            } else {
                Ok(value)
            }
        })
        .collect()
}

fn encode_commit_deltas(rows: &[PhysicalRow], id_ordinals: &[u32]) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut previous_id = None;
    let mut previous_commit = 0u64;
    for (row, id) in rows.iter().zip(id_ordinals) {
        let value = if previous_id == Some(*id) {
            row.commit_seq
                .0
                .checked_sub(previous_commit)
                .filter(|delta| *delta > 0)
                .ok_or_else(|| corrupt("commit sequence is not increasing per resource"))?
        } else {
            row.commit_seq.0
        };
        encode_varint(value, &mut bytes);
        previous_id = Some(*id);
        previous_commit = row.commit_seq.0;
    }
    Ok(bytes)
}

fn decode_commit_deltas(bytes: &[u8], id_ordinals: &[u32]) -> Result<Vec<u64>> {
    let mut cursor = 0usize;
    let mut commits = Vec::with_capacity(id_ordinals.len());
    let mut previous_id = None;
    let mut previous_commit = 0u64;
    for id in id_ordinals {
        let encoded = decode_varint(bytes, &mut cursor)?;
        let commit = if previous_id == Some(*id) {
            previous_commit
                .checked_add(encoded)
                .filter(|_| encoded > 0)
                .ok_or_else(|| corrupt("commit delta is invalid"))?
        } else {
            encoded
        };
        commits.push(commit);
        previous_id = Some(*id);
        previous_commit = commit;
    }
    if cursor != bytes.len() {
        return Err(corrupt("commit delta column has trailing bytes"));
    }
    Ok(commits)
}

fn encode_schema_rle(rows: &[PhysicalRow]) -> Result<Vec<u8>> {
    let mut runs = Vec::<(u32, u32)>::new();
    for row in rows {
        match runs.last_mut() {
            Some((schema, count)) if *schema == row.schema_version => {
                *count = count
                    .checked_add(1)
                    .ok_or_else(|| limit("RLE count overflow"))?;
            }
            _ => runs.push((row.schema_version, 1)),
        }
    }
    let mut bytes = Vec::new();
    push_u32(&mut bytes, to_u32(runs.len())?);
    for (value, count) in runs {
        push_u32(&mut bytes, value);
        push_u32(&mut bytes, count);
    }
    Ok(bytes)
}

fn decode_schema_rle(bytes: &[u8], row_count: usize) -> Result<Vec<u32>> {
    if bytes.len() < 4 {
        return Err(corrupt("schema RLE column is truncated"));
    }
    let runs = to_usize(read_u32_at(bytes, 0)?.into())?;
    if bytes.len()
        != 4usize
            .checked_add(
                runs.checked_mul(8)
                    .ok_or_else(|| corrupt("RLE size overflow"))?,
            )
            .ok_or_else(|| corrupt("RLE size overflow"))?
    {
        return Err(corrupt("schema RLE column length is invalid"));
    }
    let mut result = Vec::with_capacity(row_count);
    let mut previous = None;
    for index in 0..runs {
        let value = read_u32_at(bytes, 4 + index * 8)?;
        let count = to_usize(read_u32_at(bytes, 8 + index * 8)?.into())?;
        if value == 0
            || count == 0
            || previous == Some(value)
            || result.len().saturating_add(count) > row_count
        {
            return Err(corrupt("schema RLE run is non-canonical"));
        }
        result.resize(result.len() + count, value);
        previous = Some(value);
    }
    if result.len() != row_count {
        return Err(corrupt("schema RLE rows do not match row count"));
    }
    Ok(result)
}

fn encode_operations(rows: &[PhysicalRow]) -> Vec<u8> {
    let mut bitmap = vec![0u8; rows.len().div_ceil(8)];
    for (index, row) in rows.iter().enumerate() {
        if row.operation == RowOperation::Put {
            bitmap[index / 8] |= 1 << (index % 8);
        }
    }
    bitmap
}

fn decode_operations(bytes: &[u8], row_count: usize) -> Result<Vec<RowOperation>> {
    if bytes.len() != row_count.div_ceil(8) {
        return Err(corrupt("operation bitmap length is invalid"));
    }
    let used = row_count % 8;
    if used != 0
        && bytes
            .last()
            .is_some_and(|value| *value & !((1u8 << used) - 1) != 0)
    {
        return Err(corrupt("operation bitmap padding is non-zero"));
    }
    Ok((0..row_count)
        .map(|index| {
            if bytes[index / 8] & (1 << (index % 8)) == 0 {
                RowOperation::Delete
            } else {
                RowOperation::Put
            }
        })
        .collect())
}

fn encode_payload_offsets(rows: &[PhysicalRow]) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity((rows.len() + 1) * 8);
    let mut offset = 0u64;
    push_u64(&mut bytes, offset);
    for row in rows {
        offset = offset
            .checked_add(to_u64(row.payload.len())?)
            .ok_or_else(|| limit("payload offset overflow"))?;
        push_u64(&mut bytes, offset);
    }
    Ok(bytes)
}

fn decode_payload_offsets(
    bytes: &[u8],
    data_len: usize,
    rows: usize,
) -> Result<Vec<std::ops::Range<usize>>> {
    let count = rows
        .checked_add(1)
        .ok_or_else(|| corrupt("payload offset count overflow"))?;
    if bytes.len()
        != count
            .checked_mul(8)
            .ok_or_else(|| corrupt("payload offset size overflow"))?
    {
        return Err(corrupt("payload offsets length is invalid"));
    }
    let offsets = (0..count)
        .map(|index| read_u64_at(bytes, index * 8).and_then(to_usize))
        .collect::<Result<Vec<_>>>()?;
    if offsets.first() != Some(&0)
        || offsets.last() != Some(&data_len)
        || offsets.windows(2).any(|pair| pair[0] > pair[1])
    {
        return Err(corrupt("payload offsets are invalid"));
    }
    Ok(offsets.windows(2).map(|pair| pair[0]..pair[1]).collect())
}

fn encode_varint(mut value: u64, bytes: &mut Vec<u8>) {
    while value >= 0x80 {
        bytes.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

fn decode_varint(bytes: &[u8], cursor: &mut usize) -> Result<u64> {
    let mut value = 0u64;
    for shift in (0..=63).step_by(7) {
        let byte = *bytes
            .get(*cursor)
            .ok_or_else(|| corrupt("varint is truncated"))?;
        *cursor += 1;
        if shift == 63 && byte > 1 {
            return Err(corrupt("varint overflows u64"));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            if shift > 0 && byte == 0 {
                return Err(corrupt("varint is not canonical"));
            }
            return Ok(value);
        }
    }
    Err(corrupt("varint is too long"))
}

fn read_u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(read_array(bytes, offset)?))
}

fn read_u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(read_array(bytes, offset)?))
}

fn read_u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(read_array(bytes, offset)?))
}

fn read_array<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    let end = offset
        .checked_add(N)
        .ok_or_else(|| corrupt("offset overflow"))?;
    bytes
        .get(offset..end)
        .ok_or_else(|| corrupt("encoded integer is truncated"))?
        .try_into()
        .map_err(|_| corrupt("encoded integer length is invalid"))
}

fn push_u32(bytes: &mut Vec<u8>, value: u32) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn push_u64(bytes: &mut Vec<u8>, value: u64) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

#[cfg(test)]
fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

#[cfg(test)]
fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

#[cfg(test)]
fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("value exceeds u32"))
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("value exceeds u64"))
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| limit("value exceeds address space"))
}

#[cfg(test)]
fn relative_position<S: Seek>(sink: &mut S, region_start: u64) -> Result<usize> {
    let physical = sink.stream_position().map_err(io_error)?;
    let relative = physical
        .checked_sub(region_start)
        .ok_or_else(|| corrupt("segment sink position precedes its region"))?;
    to_usize(relative)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_LIMIT", message)
}

#[cfg(test)]
fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}
