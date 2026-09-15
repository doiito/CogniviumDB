use std::io::{IoSlice, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey};
use cognivium_types::CommitSeq;

use crate::codec::{
    AUTHORITY_COLUMN_COUNT, ParsedSegment, decode_authority_columns, decoded_rows_estimate,
    encode_authority_columns, homogeneous_put_type,
};
use crate::codec_usage::{PayloadCodecUsage, to_u64 as usage_u64};
use crate::column_codec::{
    CODEC_BITMAP, CODEC_DELTA_VARINT, CODEC_DICTIONARY, CODEC_PAGED_BYTES, CODEC_RLE,
    CODEC_TYPED_PROJECTION_PACK, CODEC_TYPED_STATISTICS, CODEC_U32, CODEC_U64_OFFSETS,
    ColumnCodecCapability, ColumnCodecRegistry,
};
use crate::model::{
    ColumnarLimits, GroupMetadata, GroupStorage, PayloadCompression, PhysicalRow, RowOperation,
    V3ColumnLocation, V3GroupLayout, V3PayloadPage,
};
#[cfg(test)]
use crate::payload_codec::{PAGE_CODEC_LZ4, PAGE_CODEC_VERSION, PAGE_CODEC_ZSTD, decode_checked};
use crate::payload_codec::{PAGE_CODEC_RAW, PageDescriptor, decode_checked_accounted};
use crate::read_memory::ReadMemoryPool;
use crate::source::{
    ByteSource, GovernedSourceBytes, columnar_source_error, read_source_bytes_governed,
    read_source_bytes_governed_with_prefix, validate_source_region,
};

const FILE_MAGIC: &[u8; 8] = b"CVCLSG03";
const BLOCK_MAGIC: &[u8; 8] = b"CVCLBL03";
const BLOCK_FOOTER_MAGIC: &[u8; 8] = b"CVCLBF03";
const DIRECTORY_MAGIC: &[u8; 8] = b"CVCLDR03";
const FOOTER_MAGIC: &[u8; 8] = b"CVCLFT03";
const PAGE_MAGIC: &[u8; 8] = b"CVPGDT03";
const MAJOR: u16 = 3;
const LEGACY_MINOR: u16 = 0;
const WRITE_MINOR: u16 = 1;
const MINOR: u16 = 2;
const FEATURES: u64 = 0;
const BLOCK_FEATURES: u64 = 1;
const HEADER_LEN: usize = 64;
const BLOCK_HEADER_LEN: usize = 64;
const COLUMN_DESCRIPTOR_LEN: usize = 48;
const BLOCK_FOOTER_LEN: usize = 56;
const DIRECTORY_HEADER_LEN: usize = 16;
const DIRECTORY_ENTRY_LEN: usize = 32;
const FOOTER_LEN: usize = 60;
const PAGE_HEADER_LEN: usize = 32;
const PAGE_ENTRY_LEN: usize = 48;
const PAGED_COLUMN_FLAG: u32 = 1;
const REQUIRED_COLUMN_FLAG: u32 = 1 << 1;
const KNOWN_COLUMN_FLAGS: u32 = PAGED_COLUMN_FLAG | REQUIRED_COLUMN_FLAG;
const HASH_BUFFER_BYTES: usize = 128 * 1024;
const GROUP_COALESCE_BYTES: usize = 128 * 1024;
pub(crate) const TYPED_PACK_COLUMN_ID: u16 = 11;
pub(crate) const TYPED_STATISTICS_COLUMN_ID: u16 = 12;
const MAX_TYPED_FIELDS_PER_GROUP: usize = 256;
mod deferred;
#[cfg(test)]
mod filter_tests;
#[cfg(test)]
mod hdd_codec_bench;
#[cfg(test)]
mod metadata_bench;
#[cfg(test)]
mod typed_bench_support;
#[cfg(test)]
mod typed_coalescing_bench;
#[cfg(test)]
mod typed_extent_bench;
#[cfg(test)]
mod typed_predicate_bench;
#[cfg(test)]
mod writer_bench;

const AUTHORITY_CODECS: [u16; AUTHORITY_COLUMN_COUNT] = [
    CODEC_DICTIONARY,
    CODEC_U32,
    CODEC_DICTIONARY,
    CODEC_U32,
    CODEC_DELTA_VARINT,
    CODEC_RLE,
    CODEC_BITMAP,
    CODEC_U64_OFFSETS,
    CODEC_PAGED_BYTES,
];
const AUTHORITY_CAPABILITIES: [ColumnCodecCapability; AUTHORITY_COLUMN_COUNT] = [
    ColumnCodecCapability::Dictionary,
    ColumnCodecCapability::FixedWidth,
    ColumnCodecCapability::Dictionary,
    ColumnCodecCapability::FixedWidth,
    ColumnCodecCapability::DeltaInteger,
    ColumnCodecCapability::RunLength,
    ColumnCodecCapability::Bitmap,
    ColumnCodecCapability::Offset,
    ColumnCodecCapability::PagedBytes,
];

#[derive(Debug, Clone, Copy)]
pub(crate) struct EncodedGroupEntry {
    pub offset: usize,
    pub length: usize,
    pub first_row: usize,
    pub row_count: usize,
    pub block_crc: u32,
    pub minor: u16,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct GroupEncodeUsage {
    pub filter_bytes: usize,
    pub typed_projection_bytes: usize,
    pub payload_codec: PayloadCodecUsage,
}

pub(crate) struct FinishedSegment<S> {
    pub sink: S,
    pub encoded_bytes: usize,
    pub digest: Digest,
    pub crc32: u32,
}

#[derive(Debug)]
struct ParsedBlock {
    metadata: GroupMetadata,
    rows: Vec<PhysicalRow>,
    payload_codec_usage: PayloadCodecUsage,
}

pub(crate) fn source_is_v3(
    source: &dyn ByteSource,
    region: &Range<u64>,
    memory: &ReadMemoryPool,
) -> Result<bool> {
    validate_source_region(source, region).map_err(columnar_source_error)?;
    if region.end.saturating_sub(region.start) < FILE_MAGIC.len() as u64 {
        return Ok(false);
    }
    Ok(
        &*read_source_bytes_governed(source, region.start, FILE_MAGIC.len(), memory)
            .map_err(columnar_source_error)?
            == FILE_MAGIC,
    )
}

pub(crate) fn segment_fixed_estimate() -> Result<usize> {
    HEADER_LEN
        .checked_add(DIRECTORY_HEADER_LEN)
        .and_then(|value| value.checked_add(FOOTER_LEN))
        .ok_or_else(|| limit("segment size estimate overflow"))
}

pub(crate) fn begin_encoded_segment<S: Read + Write + Seek>(
    mut sink: S,
    region_start: u64,
) -> Result<S> {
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

pub(crate) fn encode_group_into<S: Read + Write + Seek>(
    sink: &mut S,
    entries: &mut Vec<EncodedGroupEntry>,
    group: &[PhysicalRow],
    first_row: usize,
    region_start: u64,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
) -> Result<GroupEncodeUsage> {
    let offset = relative_position(sink, region_start)?;
    let (block, usage) = prepare_group(group, limits, codecs)?;
    let complete_size = entries
        .len()
        .checked_add(1)
        .and_then(|count| count.checked_mul(DIRECTORY_ENTRY_LEN))
        .and_then(|size| size.checked_add(DIRECTORY_HEADER_LEN + FOOTER_LEN))
        .and_then(|size| size.checked_add(offset))
        .and_then(|size| size.checked_add(block.total_len))
        .ok_or_else(|| limit("encoded segment size overflow"))?;
    if complete_size > limits.max_segment_bytes {
        return Err(limit("encoded segment exceeds configured maximum"));
    }
    let block_len = block.total_len;
    let block_crc = block.block_crc;
    let block_minor = block.minor;
    block.write_into(sink)?;
    entries.push(EncodedGroupEntry {
        offset,
        length: block_len,
        first_row,
        row_count: group.len(),
        block_crc,
        minor: block_minor,
    });
    Ok(usage)
}

pub(crate) fn finish_encoded_segment<S: Read + Write + Seek>(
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
    let file_minor = entries
        .iter()
        .map(|entry| entry.minor)
        .max()
        .unwrap_or(WRITE_MINOR);
    put_u16(&mut header, 10, file_minor);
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
    Ok(FinishedSegment {
        sink,
        encoded_bytes: total_length,
        digest: Digest {
            algorithm: "blake3".into(),
            value: file_hasher.finalize().to_hex().to_string(),
        },
        crc32: file_crc.finalize(),
    })
}

#[derive(Debug)]
struct EncodedColumn {
    column_id: u16,
    codec_id: u16,
    flags: u32,
    logical_values: usize,
    logical_bytes: usize,
    bytes: Vec<u8>,
    directory_crc_only: bool,
}

#[derive(Debug)]
struct EncodedGroupParts {
    header: [u8; BLOCK_HEADER_LEN],
    descriptors: Vec<u8>,
    columns: Vec<EncodedColumn>,
    footer: [u8; BLOCK_FOOTER_LEN],
    total_len: usize,
    block_crc: u32,
    minor: u16,
}

impl EncodedGroupParts {
    fn write_into(self, sink: &mut impl Write) -> Result<()> {
        if self.total_len <= GROUP_COALESCE_BYTES {
            return sink.write_all(&self.into_bytes()).map_err(io_error);
        }
        let mut buffers = Vec::new();
        buffers
            .try_reserve_exact(self.columns.len() + 3)
            .map_err(|_| limit("row-group I/O vector allocation failed"))?;
        buffers.push(IoSlice::new(&self.header));
        buffers.push(IoSlice::new(&self.descriptors));
        buffers.extend(
            self.columns
                .iter()
                .map(|column| IoSlice::new(&column.bytes)),
        );
        buffers.push(IoSlice::new(&self.footer));
        cognivium_common::stream_io::write_all_vectored(sink, &mut buffers).map_err(io_error)
    }

    fn into_bytes(self) -> Vec<u8> {
        let mut block = Vec::with_capacity(self.total_len);
        block.extend_from_slice(&self.header);
        block.extend_from_slice(&self.descriptors);
        for column in self.columns {
            block.extend_from_slice(&column.bytes);
        }
        block.extend_from_slice(&self.footer);
        debug_assert_eq!(block.len(), self.total_len);
        block
    }
}

fn prepare_group(
    rows: &[PhysicalRow],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
) -> Result<(EncodedGroupParts, GroupEncodeUsage)> {
    let (mut columns, payload_codec) = encoded_authority_columns_accounted(rows, limits, codecs)?;
    let mut filter_bytes = 0;
    let authority_bytes = columns.iter().try_fold(0usize, |total, column| {
        total
            .checked_add(column.bytes.len())
            .ok_or_else(|| limit("column byte estimate overflow"))
    })?;
    let typed_available = limits
        .max_row_group_bytes
        .saturating_sub(authority_bytes)
        .saturating_sub(
            BLOCK_HEADER_LEN
                + BLOCK_FOOTER_LEN
                + (AUTHORITY_COLUMN_COUNT + 2) * COLUMN_DESCRIPTOR_LEN,
        )
        .min(limits.max_column_bytes);
    let typed = if limits.max_columns_per_group >= AUTHORITY_COLUMN_COUNT + 2 {
        crate::typed::encode_projection_artifacts(
            rows,
            codecs.typed_projections(),
            MAX_TYPED_FIELDS_PER_GROUP,
            typed_available,
        )?
    } else {
        None
    };
    let typed_columns = usize::from(typed.is_some()) * 2;
    if limits.max_columns_per_group > AUTHORITY_COLUMN_COUNT + typed_columns {
        let available = limits
            .max_row_group_bytes
            .saturating_sub(authority_bytes)
            .saturating_sub(
                typed
                    .as_ref()
                    .map_or(0, |typed| typed.pack.len() + typed.statistics.len()),
            )
            .saturating_sub(
                BLOCK_HEADER_LEN
                    + BLOCK_FOOTER_LEN
                    + (AUTHORITY_COLUMN_COUNT + typed_columns + 1) * COLUMN_DESCRIPTOR_LEN,
            );
        if let Some(bytes) = crate::point_filter::encode(rows, limits, codecs, available)? {
            filter_bytes = bytes.len();
            columns.push(EncodedColumn {
                column_id: crate::point_filter::COLUMN_ID,
                codec_id: crate::column_codec::CODEC_MEMBERSHIP,
                flags: 0,
                logical_values: rows.len(),
                logical_bytes: bytes.len(),
                bytes,
                directory_crc_only: false,
            });
        }
    }
    let typed_projection_bytes = typed
        .as_ref()
        .map_or(0, |typed| typed.pack.len() + typed.statistics.len());
    if let Some(typed) = typed {
        columns.push(EncodedColumn {
            column_id: TYPED_PACK_COLUMN_ID,
            codec_id: CODEC_TYPED_PROJECTION_PACK,
            flags: 0,
            logical_values: rows.len(),
            logical_bytes: typed.pack.len(),
            bytes: typed.pack,
            directory_crc_only: false,
        });
        columns.push(EncodedColumn {
            column_id: TYPED_STATISTICS_COLUMN_ID,
            codec_id: CODEC_TYPED_STATISTICS,
            flags: 0,
            logical_values: rows.len(),
            logical_bytes: typed.statistics.len(),
            bytes: typed.statistics,
            directory_crc_only: false,
        });
    }
    Ok((
        prepare_group_columns(rows, columns, limits)?,
        GroupEncodeUsage {
            filter_bytes,
            typed_projection_bytes,
            payload_codec,
        },
    ))
}

fn encoded_authority_columns_accounted(
    rows: &[PhysicalRow],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
) -> Result<(Vec<EncodedColumn>, PayloadCodecUsage)> {
    let [
        resource_dictionary,
        id_ordinals,
        type_dictionary,
        type_ordinals,
        commit_sequences,
        schema_versions,
        operations,
        payload_offsets,
        payload,
    ] = encode_authority_columns(rows)?;
    let payload_logical_bytes = payload.len();
    let (paged_payload, usage) = encode_paged_payload_accounted(&payload, limits, codecs)?;
    let mut columns = Vec::with_capacity(AUTHORITY_COLUMN_COUNT);
    let authority = [
        resource_dictionary,
        id_ordinals,
        type_dictionary,
        type_ordinals,
        commit_sequences,
        schema_versions,
        operations,
        payload_offsets,
    ];
    for (index, bytes) in authority.into_iter().enumerate() {
        columns.push(EncodedColumn {
            column_id: to_u16(index + 1)?,
            codec_id: AUTHORITY_CODECS[index],
            flags: REQUIRED_COLUMN_FLAG,
            logical_values: rows.len(),
            logical_bytes: bytes.len(),
            bytes,
            directory_crc_only: false,
        });
    }
    columns.push(EncodedColumn {
        column_id: to_u16(AUTHORITY_COLUMN_COUNT)?,
        codec_id: CODEC_PAGED_BYTES,
        flags: REQUIRED_COLUMN_FLAG | PAGED_COLUMN_FLAG,
        logical_values: rows.len(),
        logical_bytes: payload_logical_bytes,
        bytes: paged_payload,
        directory_crc_only: true,
    });
    Ok((columns, usage))
}

#[cfg(test)]
fn encoded_authority_columns(
    rows: &[PhysicalRow],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
) -> Result<Vec<EncodedColumn>> {
    encoded_authority_columns_accounted(rows, limits, codecs).map(|(columns, _)| columns)
}

fn prepare_group_columns(
    rows: &[PhysicalRow],
    columns: Vec<EncodedColumn>,
    limits: &ColumnarLimits,
) -> Result<EncodedGroupParts> {
    if columns.len() < AUTHORITY_COLUMN_COUNT || columns.len() > limits.max_columns_per_group {
        return Err(limit("encoded column count exceeds configured maximum"));
    }
    for column in &columns {
        if column.bytes.len() > limits.max_column_bytes {
            return Err(limit("encoded column exceeds configured byte maximum"));
        }
    }
    let descriptor_bytes = columns
        .len()
        .checked_mul(COLUMN_DESCRIPTOR_LEN)
        .ok_or_else(|| limit("column descriptor size overflow"))?;
    let data_start = BLOCK_HEADER_LEN
        .checked_add(descriptor_bytes)
        .ok_or_else(|| limit("row group header size overflow"))?;
    let mut cursor = data_start;
    for column in &columns {
        cursor = cursor
            .checked_add(column.bytes.len())
            .ok_or_else(|| limit("row group column range overflow"))?;
    }
    let total_len = cursor
        .checked_add(BLOCK_FOOTER_LEN)
        .ok_or_else(|| limit("row group length overflow"))?;
    if total_len > limits.max_row_group_bytes {
        return Err(limit("encoded row group exceeds configured byte maximum"));
    }
    let payload = columns
        .get(AUTHORITY_COLUMN_COUNT - 1)
        .ok_or_else(|| limit("encoded payload column is missing"))?;
    let metadata_prefix_bytes = columns[..AUTHORITY_COLUMN_COUNT - 1]
        .iter()
        .try_fold(data_start, |total, column| {
            total
                .checked_add(column.bytes.len())
                .ok_or_else(|| limit("row group metadata prefix size overflow"))
        })?
        .checked_add(paged_directory_len(&payload.bytes, limits)?)
        .filter(|bytes| *bytes <= total_len - BLOCK_FOOTER_LEN)
        .ok_or_else(|| limit("row group metadata prefix exceeds the group"))?;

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
    let mut header = [0u8; BLOCK_HEADER_LEN];
    header[..8].copy_from_slice(BLOCK_MAGIC);
    put_u16(&mut header, 8, MAJOR);
    let minor = if columns
        .iter()
        .any(|column| column.column_id == TYPED_PACK_COLUMN_ID)
    {
        MINOR
    } else {
        WRITE_MINOR
    };
    put_u16(&mut header, 10, minor);
    put_u64(&mut header, 12, BLOCK_FEATURES);
    put_u32(&mut header, 20, to_u32(rows.len())?);
    put_u32(&mut header, 24, to_u32(columns.len())?);
    put_u32(&mut header, 28, to_u32(descriptor_bytes)?);
    put_u64(&mut header, 32, min_commit.0);
    put_u64(&mut header, 40, max_commit.0);
    put_u64(&mut header, 48, to_u64(total_len)?);
    put_u32(&mut header, 60, to_u32(metadata_prefix_bytes)?);
    let crc = group_header_crc(&header, minor)?;
    put_u32(&mut header, 56, crc);

    let mut descriptors = Vec::with_capacity(descriptor_bytes);
    let mut column_offset = data_start;
    for column in &columns {
        let encoded_crc = if column.directory_crc_only {
            let directory_len = paged_directory_len(&column.bytes, limits)?;
            cognivium_common::checksum::hash(&column.bytes[..directory_len])
        } else {
            cognivium_common::checksum::hash(&column.bytes)
        };
        push_u16(&mut descriptors, column.column_id);
        push_u16(&mut descriptors, column.codec_id);
        push_u32(&mut descriptors, column.flags);
        push_u64(&mut descriptors, to_u64(column_offset)?);
        push_u64(&mut descriptors, to_u64(column.bytes.len())?);
        push_u64(&mut descriptors, to_u64(column.logical_values)?);
        push_u64(&mut descriptors, to_u64(column.logical_bytes)?);
        push_u32(&mut descriptors, encoded_crc);
        push_u32(&mut descriptors, 0);
        column_offset = column_offset
            .checked_add(column.bytes.len())
            .ok_or_else(|| limit("row group column range overflow"))?;
    }
    debug_assert_eq!(descriptors.len(), descriptor_bytes);

    let mut block_crc = cognivium_common::checksum::Hasher::new();
    block_crc.update(&header);
    block_crc.update(&descriptors);
    for column in &columns {
        block_crc.update(&column.bytes);
    }
    let block_crc = block_crc.finalize();
    let mut footer = [0u8; BLOCK_FOOTER_LEN];
    footer[..8].copy_from_slice(BLOCK_FOOTER_MAGIC);
    put_u64(&mut footer, 8, to_u64(total_len)?);
    footer[16..48].copy_from_slice(blake3::hash(&descriptors).as_bytes());
    put_u32(&mut footer, 48, block_crc);
    let footer_crc = cognivium_common::checksum::hash(&footer[..52]);
    put_u32(&mut footer, 52, footer_crc);
    Ok(EncodedGroupParts {
        header,
        descriptors,
        columns,
        footer,
        total_len,
        block_crc,
        minor,
    })
}

#[cfg(test)]
fn encode_group_columns(
    rows: &[PhysicalRow],
    columns: Vec<EncodedColumn>,
    limits: &ColumnarLimits,
) -> Result<Vec<u8>> {
    prepare_group_columns(rows, columns, limits).map(EncodedGroupParts::into_bytes)
}

#[derive(Debug)]
enum EncodedPayloadPage {
    Raw,
    Owned { bytes: Vec<u8>, key: PageCodecKey },
}

impl EncodedPayloadPage {
    fn bytes<'a>(&'a self, raw: &'a [u8]) -> &'a [u8] {
        match self {
            Self::Raw => raw,
            Self::Owned { bytes, .. } => bytes,
        }
    }

    fn key(&self) -> PageCodecKey {
        match self {
            Self::Raw => PageCodecKey::raw(),
            Self::Owned { key, .. } => *key,
        }
    }
}

fn encode_paged_payload_accounted(
    payload: &[u8],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
) -> Result<(Vec<u8>, PayloadCodecUsage)> {
    let page_count = if payload.is_empty() {
        0
    } else {
        payload.len().div_ceil(limits.payload_page_bytes)
    };
    if page_count > limits.max_payload_pages_per_group {
        return Err(limit("payload page count exceeds configured maximum"));
    }
    let directory_len = PAGE_HEADER_LEN
        .checked_add(
            page_count
                .checked_mul(PAGE_ENTRY_LEN)
                .ok_or_else(|| limit("payload page directory overflow"))?,
        )
        .ok_or_else(|| limit("payload page directory overflow"))?;
    let maximum_total_len = directory_len
        .checked_add(payload.len())
        .ok_or_else(|| limit("paged payload length overflow"))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(maximum_total_len.min(limits.max_column_bytes))
        .map_err(|_| limit("paged payload allocation exceeds address space"))?;
    bytes.extend_from_slice(PAGE_MAGIC);
    push_u32(&mut bytes, to_u32(page_count)?);
    push_u32(&mut bytes, 0);
    push_u64(&mut bytes, to_u64(payload.len())?);
    push_u64(&mut bytes, to_u64(directory_len)?);
    bytes.resize(directory_len, 0);
    let mut logical_start = 0usize;
    let mut physical_start = directory_len;
    let mut usage = PayloadCodecUsage::default();
    let mut encoders = PageCodecEncoderPool::with_runtime(codecs.page_codec_runtime().clone());
    for (index, page) in payload.chunks(limits.payload_page_bytes).enumerate() {
        let encoded = encode_payload_page_accounted(page, limits, &mut encoders, &mut usage)?;
        let key = encoded.key();
        let encoded_bytes = encoded.bytes(page);
        let next_physical_start = physical_start
            .checked_add(encoded_bytes.len())
            .ok_or_else(|| limit("encoded payload byte count overflow"))?;
        if next_physical_start > limits.max_column_bytes {
            return Err(limit("paged payload exceeds configured column maximum"));
        }
        let decoded_crc32 = cognivium_common::checksum::hash(page);
        usage.encoded_crc_calls = usage.encoded_crc_calls.saturating_add(1);
        usage.encoded_crc_bytes = usage
            .encoded_crc_bytes
            .saturating_add(usage_u64(encoded_bytes.len()));
        let encoded_crc32 = if key.id == PAGE_CODEC_RAW {
            decoded_crc32
        } else {
            usage.decoded_crc_calls = usage.decoded_crc_calls.saturating_add(1);
            usage.decoded_crc_bytes = usage
                .decoded_crc_bytes
                .saturating_add(usage_u64(page.len()));
            cognivium_common::checksum::hash(encoded_bytes)
        };
        let entry = PAGE_HEADER_LEN
            .checked_add(
                index
                    .checked_mul(PAGE_ENTRY_LEN)
                    .ok_or_else(|| limit("payload page directory overflow"))?,
            )
            .ok_or_else(|| limit("payload page directory overflow"))?;
        put_u64(&mut bytes, entry, to_u64(logical_start)?);
        put_u64(&mut bytes, entry + 8, to_u64(page.len())?);
        put_u64(&mut bytes, entry + 16, to_u64(physical_start)?);
        put_u64(&mut bytes, entry + 24, to_u64(encoded_bytes.len())?);
        put_u32(&mut bytes, entry + 32, encoded_crc32);
        put_u32(&mut bytes, entry + 36, decoded_crc32);
        put_u16(&mut bytes, entry + 40, key.id);
        put_u16(&mut bytes, entry + 42, key.version);
        put_u32(&mut bytes, entry + 44, 0);
        bytes.extend_from_slice(encoded_bytes);
        logical_start = logical_start
            .checked_add(page.len())
            .ok_or_else(|| limit("payload logical offset overflow"))?;
        physical_start = next_physical_start;
    }
    debug_assert_eq!(bytes.len(), physical_start);
    debug_assert!(usage.invariants_hold());
    Ok((bytes, usage))
}

#[cfg(test)]
fn encode_paged_payload(
    payload: &[u8],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
) -> Result<Vec<u8>> {
    encode_paged_payload_accounted(payload, limits, codecs).map(|(bytes, _)| bytes)
}

fn encode_payload_page_accounted(
    page: &[u8],
    limits: &ColumnarLimits,
    encoders: &mut PageCodecEncoderPool,
    usage: &mut PayloadCodecUsage,
) -> Result<EncodedPayloadPage> {
    if let Some(key) = compression_key(limits.payload_compression) {
        let probe = encoders
            .runtime()
            .compression_probes()
            .require(limits.payload_compression_probe)
            .map_err(compression_probe_error)?;
        usage.compression_probe_calls = usage.compression_probe_calls.saturating_add(1);
        usage.compression_probe_input_bytes = usage
            .compression_probe_input_bytes
            .saturating_add(usage_u64(page.len()));
        if !probe.should_attempt(page) {
            usage.compression_prescreen_rejected_pages =
                usage.compression_prescreen_rejected_pages.saturating_add(1);
        } else {
            usage.compression_attempts = usage.compression_attempts.saturating_add(1);
            let before = encoders.usage();
            let compressed = encoders.encode(
                key,
                page,
                limits.payload_page_bytes,
                limits.max_column_bytes,
            );
            usage
                .codec_encode
                .saturating_merge(encoders.usage().saturating_difference(before));
            let compressed = compressed.map_err(|error| {
                usage.errors = usage.errors.saturating_add(1);
                codec_error(error)
            })?;
            let minimum_saving = page.len().div_ceil(8);
            let expansion_allowed = page.len()
                <= compressed
                    .len()
                    .saturating_mul(limits.max_page_expansion_ratio);
            if expansion_allowed
                && compressed
                    .len()
                    .checked_add(minimum_saving)
                    .is_some_and(|length| length <= page.len())
            {
                usage.compression_accepted_pages =
                    usage.compression_accepted_pages.saturating_add(1);
                usage.compressed_pages = usage.compressed_pages.saturating_add(1);
                return Ok(EncodedPayloadPage::Owned {
                    bytes: compressed,
                    key,
                });
            }
            usage.compression_fallback_pages = usage.compression_fallback_pages.saturating_add(1);
        }
    }
    usage.raw_pages = usage.raw_pages.saturating_add(1);
    Ok(EncodedPayloadPage::Raw)
}

#[cfg(test)]
pub(crate) fn encode_payload_page(
    page: &[u8],
    limits: &ColumnarLimits,
    encoders: &mut PageCodecEncoderPool,
) -> Result<(Vec<u8>, PageCodecKey)> {
    let encoded =
        encode_payload_page_accounted(page, limits, encoders, &mut PayloadCodecUsage::default())?;
    Ok((encoded.bytes(page).to_vec(), encoded.key()))
}

fn compression_key(compression: PayloadCompression) -> Option<PageCodecKey> {
    match compression {
        PayloadCompression::Raw => None,
        PayloadCompression::AdaptiveZstdLevel1 => Some(PageCodecKey::zstd_level1()),
        PayloadCompression::AdaptiveLz4Fast => Some(PageCodecKey::lz4_fast()),
        PayloadCompression::Adaptive {
            codec_id,
            codec_version,
        } => Some(PageCodecKey::new(codec_id, codec_version)),
    }
}

fn compression_probe_error(error: StableError) -> StableError {
    StableError::new("COLUMNAR_COMPRESSION_PROBE", error.message)
}

pub(crate) fn parse_source(
    source: &dyn ByteSource,
    region: Range<u64>,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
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
    if header.get(..8) != Some(FILE_MAGIC.as_slice())
        || read_u16_at(&header, 8)? != MAJOR
        || read_u16_at(&header, 10)? > MINOR
    {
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

    let mut groups = Vec::with_capacity(group_count);
    let mut total_payload = 0usize;
    let mut decoded_estimated_bytes = 0usize;
    let mut expected_offset = HEADER_LEN;
    let mut expected_first_row = 0usize;
    let mut previous_last = None;
    let mut payload_codec_usage = PayloadCodecUsage::default();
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
        if length > limits.max_row_group_bytes {
            return Err(limit("row group byte length exceeds configured maximum"));
        }
        let end = offset
            .checked_add(length)
            .filter(|end| *end <= directory_offset)
            .ok_or_else(|| corrupt("row group range is invalid"))?;
        let block = read_region(source, &region, offset, length, memory)?;
        content_hasher.update(&block);
        file_hasher.update(&block);
        file_crc.update(&block);
        let parsed = parse_block(&block, limits, codecs, offset, first_row, Some(memory))?;
        if parsed.metadata.row_count != declared_rows
            || read_u32_at(&block, block.len() - 8)? != declared_crc
        {
            return Err(corrupt("row group does not match directory"));
        }
        if let Some(first) = parsed.rows.first() {
            let first_key = (first.resource_id.as_str(), first.commit_seq);
            if previous_last
                .as_ref()
                .is_some_and(|(id, commit): &(String, CommitSeq)| {
                    (id.as_str(), *commit) >= first_key
                })
            {
                return Err(corrupt("segment MVCC rows are not strictly ordered"));
            }
        }
        previous_last = parsed
            .rows
            .last()
            .map(|row| (row.resource_id.as_str().to_owned(), row.commit_seq));
        total_payload = parsed.rows.iter().try_fold(total_payload, |bytes, row| {
            bytes
                .checked_add(row.payload.len())
                .ok_or_else(|| limit("decoded payload byte count overflow"))
        })?;
        if total_payload > limits.max_total_payload_bytes {
            return Err(limit("decoded payload bytes exceed configured maximum"));
        }
        decoded_estimated_bytes = decoded_estimated_bytes
            .checked_add(decoded_rows_estimate(&parsed.rows)?)
            .ok_or_else(|| limit("decoded row estimate overflow"))?;
        payload_codec_usage.saturating_merge(parsed.payload_codec_usage);
        expected_offset = end;
        expected_first_row = expected_first_row
            .checked_add(declared_rows)
            .ok_or_else(|| corrupt("row count overflow"))?;
        groups.push(parsed.metadata);
    }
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
        file_digest: Digest {
            algorithm: "blake3".into(),
            value: file_hasher.finalize().to_hex().to_string(),
        },
        file_crc32: file_crc.finalize(),
        payload_codec_usage,
    })
}

pub(crate) use deferred::{DeferredParseUsage, parse_source_deferred};

pub(crate) fn decode_group(
    block: &[u8],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    absolute_offset: usize,
    first_row: usize,
    memory: Option<&ReadMemoryPool>,
) -> Result<(GroupMetadata, Vec<PhysicalRow>, PayloadCodecUsage)> {
    let parsed = parse_block(block, limits, codecs, absolute_offset, first_row, memory)?;
    Ok((parsed.metadata, parsed.rows, parsed.payload_codec_usage))
}

fn parse_block(
    block: &[u8],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    absolute_offset: usize,
    first_row: usize,
    memory: Option<&ReadMemoryPool>,
) -> Result<ParsedBlock> {
    let metadata_prefix_bytes = validate_group_header(block, block.len(), limits)?;
    let row_count = to_usize(read_u32_at(block, 20)?.into())?;
    if row_count == 0 || row_count > limits.row_group_rows {
        return Err(corrupt("v3 row group row count is invalid"));
    }
    let column_count = to_usize(read_u32_at(block, 24)?.into())?;
    if column_count < AUTHORITY_COLUMN_COUNT || column_count > limits.max_columns_per_group {
        return Err(limit("v3 row group column count exceeds configured limits"));
    }
    let descriptor_len = to_usize(read_u32_at(block, 28)?.into())?;
    if descriptor_len
        != column_count
            .checked_mul(COLUMN_DESCRIPTOR_LEN)
            .ok_or_else(|| corrupt("v3 descriptor length overflow"))?
        || to_usize(read_u64_at(block, 48)?)? != block.len()
    {
        return Err(corrupt("v3 row group descriptor length is invalid"));
    }
    let min_commit = CommitSeq(read_u64_at(block, 32)?);
    let max_commit = CommitSeq(read_u64_at(block, 40)?);
    if min_commit > max_commit {
        return Err(corrupt("v3 row group commit range is invalid"));
    }
    let footer_start = block
        .len()
        .checked_sub(BLOCK_FOOTER_LEN)
        .ok_or_else(|| corrupt("v3 row group footer is truncated"))?;
    let footer = &block[footer_start..];
    let descriptors_end = BLOCK_HEADER_LEN
        .checked_add(descriptor_len)
        .ok_or_else(|| corrupt("v3 descriptor range overflow"))?;
    let descriptors = block
        .get(BLOCK_HEADER_LEN..descriptors_end)
        .ok_or_else(|| corrupt("v3 descriptors are truncated"))?;
    if footer.get(..8) != Some(BLOCK_FOOTER_MAGIC.as_slice())
        || to_usize(read_u64_at(footer, 8)?)? != block.len()
        || footer.get(16..48) != Some(blake3::hash(descriptors).as_bytes())
        || read_u32_at(footer, 48)? != cognivium_common::checksum::hash(&block[..footer_start])
        || read_u32_at(footer, 52)? != cognivium_common::checksum::hash(&footer[..52])
    {
        return Err(corrupt("v3 row group footer or checksum is invalid"));
    }

    let mut locations = Vec::with_capacity(column_count);
    let mut expected_offset = descriptors_end;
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
            range: absolute_offset + start..absolute_offset + end,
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

    let mut typed_pack = None;
    let mut typed_statistics = None;
    let mut typed_decode_memory = None;
    let mut typed_statistics_memory = None;
    for location in &locations[AUTHORITY_COLUMN_COUNT..] {
        let relative = location.range.start - absolute_offset..location.range.end - absolute_offset;
        let bytes = block
            .get(relative)
            .ok_or_else(|| corrupt("v3 optional column is truncated"))?;
        if cognivium_common::checksum::hash(bytes) != location.crc32 {
            return Err(corrupt("v3 optional column checksum is invalid"));
        }
        if location.column_id == TYPED_PACK_COLUMN_ID {
            if location.codec_id != CODEC_TYPED_PROJECTION_PACK {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    "typed projection pack uses an unsupported codec",
                ));
            }
            let decoded_bound = crate::typed::projection_pack_decode_memory_bound(
                bytes,
                row_count,
                MAX_TYPED_FIELDS_PER_GROUP,
                limits.max_column_bytes,
            )?;
            typed_decode_memory = memory
                .map(|memory| memory.reserve_lazy_decode(decoded_bound))
                .transpose()?;
            let decoded = crate::typed::decode_projection_pack(
                bytes,
                row_count,
                MAX_TYPED_FIELDS_PER_GROUP,
                limits.max_column_bytes,
            )?;
            if decoded.rows != row_count {
                return Err(corrupt("typed projection pack row count is inconsistent"));
            }
            typed_pack = Some(decoded);
        } else if location.column_id == TYPED_STATISTICS_COLUMN_ID {
            if location.codec_id != CODEC_TYPED_STATISTICS {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    "typed statistics use an unsupported codec",
                ));
            }
            let decoded_bound = crate::typed::projection_statistics_decode_memory_bound(
                bytes,
                MAX_TYPED_FIELDS_PER_GROUP,
                limits.max_column_bytes,
            )?;
            typed_statistics_memory = memory
                .map(|memory| memory.reserve_lazy_decode(decoded_bound))
                .transpose()?;
            typed_statistics = Some(crate::typed::decode_projection_statistics(
                bytes,
                row_count,
                MAX_TYPED_FIELDS_PER_GROUP,
                limits.max_column_bytes,
            )?);
        }
    }

    let mut column_slices = [&[][..]; AUTHORITY_COLUMN_COUNT - 1];
    for (index, location) in locations[..8].iter().enumerate() {
        let relative = location.range.start - absolute_offset..location.range.end - absolute_offset;
        let bytes = block
            .get(relative)
            .ok_or_else(|| corrupt("v3 authority column is truncated"))?;
        if cognivium_common::checksum::hash(bytes) != location.crc32 {
            return Err(corrupt("v3 authority column checksum is invalid"));
        }
        column_slices[index] = bytes;
    }
    let payload_location = &locations[8];
    let payload_relative = payload_location.range.start - absolute_offset
        ..payload_location.range.end - absolute_offset;
    let payload_column = block
        .get(payload_relative)
        .ok_or_else(|| corrupt("v3 payload column is truncated"))?;
    let (pages, directory_len, payload, payload_codec_usage) = parse_payload_pages(
        payload_column,
        payload_location.range.start,
        payload_location.logical_bytes,
        limits,
        codecs,
    )?;
    if cognivium_common::checksum::hash(&payload_column[..directory_len]) != payload_location.crc32
    {
        return Err(corrupt("v3 payload directory checksum is invalid"));
    }
    validate_metadata_prefix(
        metadata_prefix_bytes,
        payload_location
            .range
            .start
            .checked_sub(absolute_offset)
            .and_then(|start| start.checked_add(directory_len))
            .ok_or_else(|| corrupt("v3 metadata prefix length overflow"))?,
    )?;
    let columns = [
        column_slices[0],
        column_slices[1],
        column_slices[2],
        column_slices[3],
        column_slices[4],
        column_slices[5],
        column_slices[6],
        column_slices[7],
        payload.as_slice(),
    ];
    let rows = decode_authority_columns(columns, row_count, limits)?;
    if let Some(pack) = typed_pack.as_ref() {
        validate_registered_typed_pack(pack, &rows, codecs)?;
        if let Some(statistics) = typed_statistics.as_ref() {
            crate::typed::validate_statistics_against_pack(statistics, pack)?;
        }
    } else if typed_statistics.is_some() {
        return Err(corrupt("typed statistics exist without a typed value pack"));
    }
    drop(typed_decode_memory);
    drop(typed_statistics_memory);
    let membership_digest =
        crate::point_filter::verify(block, absolute_offset, &locations, &rows, codecs)?;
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
        return Err(corrupt("v3 row group commit range is inconsistent"));
    }
    let homogeneous_put_type = homogeneous_put_type(&rows);
    let source_schema_summary = crate::source_schema_summary::SourceSchemaSummary::from_rows(&rows);
    let unique_resource_ids = rows
        .windows(2)
        .all(|pair| pair[0].resource_id != pair[1].resource_id);
    let decoded_estimated_bytes = decoded_rows_estimate(&rows)?;
    if decoded_estimated_bytes > limits.max_decoded_row_group_bytes {
        return Err(limit(
            "decoded v3 row group exceeds configured memory maximum",
        ));
    }
    Ok(ParsedBlock {
        metadata: GroupMetadata {
            offset: absolute_offset,
            length: block.len(),
            first_row,
            row_count,
            decoded_estimated_bytes,
            min_commit,
            max_commit,
            min_id: rows
                .first()
                .expect("non-empty checked")
                .resource_id
                .as_str()
                .into(),
            max_id: rows
                .last()
                .expect("non-empty checked")
                .resource_id
                .as_str()
                .into(),
            unique_resource_ids,
            homogeneous_put_type,
            source_schema_summary,
            storage: GroupStorage::V3(Arc::new(V3GroupLayout {
                columns: Arc::from(locations),
                payload_pages: Arc::from(pages),
                payload_logical_bytes: payload.len(),
                membership_digest,
            })),
        },
        rows,
        payload_codec_usage,
    })
}

fn validate_registered_typed_pack(
    pack: &crate::typed::DecodedProjectionPack,
    rows: &[PhysicalRow],
    codecs: &ColumnCodecRegistry,
) -> Result<()> {
    let mut start = 0;
    let mut validated_schemas = Vec::new();
    while start < pack.columns.len() {
        let first = &pack.columns[start];
        let identity = (first.schema_id, first.schema_version);
        let mut end = start + 1;
        while end < pack.columns.len()
            && (
                pack.columns[end].schema_id,
                pack.columns[end].schema_version,
            ) == identity
        {
            end += 1;
        }
        let Some(schema) = codecs.typed_projections().schema(identity.0, identity.1) else {
            start = end;
            continue;
        };
        let columns = &pack.columns[start..end];
        if columns.len() != schema.fields.len()
            || columns.iter().zip(&schema.fields).any(|(column, field)| {
                column.schema_digest != schema.digest()
                    || column.generation != schema.generation
                    || column.field_id != field.field_id
                    || column.kind != field.kind
            })
        {
            return Err(corrupt(
                "typed projection pack does not match the registered schema",
            ));
        }
        for (column, field) in columns.iter().zip(&schema.fields) {
            for (row, value) in rows.iter().zip(&column.values) {
                let applicable = row.operation == RowOperation::Put
                    && schema.accepts(&row.type_url, row.schema_version);
                if (!applicable && value.is_some())
                    || (applicable && !field.nullable && value.is_none())
                    || value
                        .as_ref()
                        .is_some_and(|value| value.value_bytes() > field.max_value_bytes)
                {
                    return Err(corrupt(
                        "typed projection pack violates registered field applicability or bounds",
                    ));
                }
            }
        }
        validated_schemas.push(identity);
        start = end;
    }
    for row in rows.iter().filter(|row| row.operation == RowOperation::Put) {
        if let Some(schema) = codecs
            .typed_projections()
            .schema_for(&row.type_url, row.schema_version)
            && !validated_schemas.contains(&(schema.schema_id, schema.version))
        {
            return Err(corrupt(
                "typed projection pack omits an applicable registered schema",
            ));
        }
    }
    Ok(())
}

fn validate_group_header(
    header: &[u8],
    block_len: usize,
    limits: &ColumnarLimits,
) -> Result<Option<usize>> {
    if header.len() < BLOCK_HEADER_LEN
        || block_len < BLOCK_HEADER_LEN + BLOCK_FOOTER_LEN
        || header.get(..8) != Some(BLOCK_MAGIC.as_slice())
        || read_u16_at(header, 8)? != MAJOR
        || read_u64_at(header, 12)? != BLOCK_FEATURES
    {
        return Err(corrupt("v3 row group header is invalid"));
    }
    let minor = read_u16_at(header, 10)?;
    if minor > MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "columnar row group version is unsupported",
        ));
    }
    if read_u32_at(header, 56)? != group_header_crc(header, minor)? {
        return Err(corrupt("v3 row group header checksum is invalid"));
    }
    let metadata_prefix_bytes = to_usize(read_u32_at(header, 60)?.into())?;
    if minor == LEGACY_MINOR && metadata_prefix_bytes != 0 {
        return Err(corrupt("legacy v3 row group reserved bytes are invalid"));
    }
    let row_count = to_usize(read_u32_at(header, 20)?.into())?;
    let column_count = to_usize(read_u32_at(header, 24)?.into())?;
    if column_count > limits.max_columns_per_group {
        return Err(limit("v3 row group column count exceeds configured limits"));
    }
    let descriptor_len = to_usize(read_u32_at(header, 28)?.into())?;
    if row_count == 0
        || row_count > limits.row_group_rows
        || column_count < AUTHORITY_COLUMN_COUNT
        || descriptor_len
            != column_count
                .checked_mul(COLUMN_DESCRIPTOR_LEN)
                .ok_or_else(|| corrupt("v3 descriptor length overflow"))?
        || to_usize(read_u64_at(header, 48)?)? != block_len
        || CommitSeq(read_u64_at(header, 32)?) > CommitSeq(read_u64_at(header, 40)?)
    {
        return Err(corrupt("v3 row group header declarations are invalid"));
    }
    let minimum_prefix = BLOCK_HEADER_LEN
        .checked_add(descriptor_len)
        .and_then(|bytes| bytes.checked_add(PAGE_HEADER_LEN))
        .ok_or_else(|| corrupt("v3 metadata prefix minimum overflows"))?;
    if minor > LEGACY_MINOR
        && (metadata_prefix_bytes < minimum_prefix
            || metadata_prefix_bytes > block_len - BLOCK_FOOTER_LEN
            || metadata_prefix_bytes > limits.max_row_group_bytes)
    {
        return Err(corrupt("v3 row group metadata prefix is invalid"));
    }
    Ok((minor > LEGACY_MINOR).then_some(metadata_prefix_bytes))
}

fn validate_metadata_prefix(declared: Option<usize>, actual: usize) -> Result<()> {
    if declared.is_some_and(|declared| declared != actual) {
        return Err(corrupt(
            "v3 row group metadata prefix does not match its page directory",
        ));
    }
    Ok(())
}

fn group_header_crc(header: &[u8], minor: u16) -> Result<u32> {
    let first = header
        .get(..56)
        .ok_or_else(|| corrupt("v3 row group header is truncated"))?;
    if minor == LEGACY_MINOR {
        return Ok(cognivium_common::checksum::hash(first));
    }
    let metadata = header
        .get(60..64)
        .ok_or_else(|| corrupt("v3 row group metadata length is truncated"))?;
    let mut crc = cognivium_common::checksum::Hasher::new();
    crc.update(first);
    crc.update(metadata);
    Ok(crc.finalize())
}

fn parse_payload_pages(
    bytes: &[u8],
    absolute_column_start: usize,
    expected_logical_bytes: usize,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
) -> Result<(Vec<V3PayloadPage>, usize, Vec<u8>, PayloadCodecUsage)> {
    if bytes.len() < PAGE_HEADER_LEN || bytes.get(..8) != Some(PAGE_MAGIC.as_slice()) {
        return Err(corrupt("v3 payload page directory is truncated"));
    }
    let page_count = to_usize(read_u32_at(bytes, 8)?.into())?;
    if page_count > limits.max_payload_pages_per_group || read_u32_at(bytes, 12)? != 0 {
        return Err(limit("v3 payload page count exceeds configured maximum"));
    }
    let logical_bytes = to_usize(read_u64_at(bytes, 16)?)?;
    let directory_len = to_usize(read_u64_at(bytes, 24)?)?;
    let expected_directory = PAGE_HEADER_LEN
        .checked_add(
            page_count
                .checked_mul(PAGE_ENTRY_LEN)
                .ok_or_else(|| corrupt("v3 payload page directory overflow"))?,
        )
        .ok_or_else(|| corrupt("v3 payload page directory overflow"))?;
    if directory_len != expected_directory
        || directory_len > bytes.len()
        || logical_bytes != expected_logical_bytes
        || (logical_bytes == 0) != (page_count == 0)
    {
        return Err(corrupt("v3 payload page header is invalid"));
    }
    let mut pages = Vec::new();
    pages
        .try_reserve_exact(page_count)
        .map_err(|_| limit("v3 payload page metadata exceeds address space"))?;
    let mut decoded_payload = Vec::new();
    decoded_payload
        .try_reserve_exact(logical_bytes)
        .map_err(|_| limit("v3 decoded payload exceeds address space"))?;
    let mut expected_logical = 0usize;
    let mut expected_physical = directory_len;
    let mut usage = PayloadCodecUsage::default();
    let mut decoders = PageCodecDecoderPool::with_runtime(codecs.page_codec_runtime().clone());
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
        {
            return Err(corrupt("v3 payload page entry is non-canonical"));
        }
        let logical_end = logical_start
            .checked_add(logical_len)
            .ok_or_else(|| corrupt("v3 payload logical range overflow"))?;
        let physical_end = physical_start
            .checked_add(physical_len)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| corrupt("v3 payload physical range is invalid"))?;
        let encoded = &bytes[physical_start..physical_end];
        let decoded = decode_checked_accounted(
            encoded,
            PageDescriptor {
                decoded_len: logical_len,
                codec_id,
                codec_version,
                encoded_crc32,
                decoded_crc32,
            },
            limits,
            &mut decoders,
            &mut usage,
        )?;
        decoded_payload.extend_from_slice(&decoded);
        pages.push(V3PayloadPage {
            logical_range: logical_start..logical_end,
            physical_range: absolute_column_start + physical_start
                ..absolute_column_start + physical_end,
            encoded_crc32,
            decoded_crc32,
            codec_id,
            codec_version,
        });
        expected_logical = logical_end;
        expected_physical = physical_end;
    }
    if expected_logical != logical_bytes || expected_physical != bytes.len() {
        return Err(corrupt("v3 payload pages do not cover the column"));
    }
    debug_assert!(usage.invariants_hold());
    Ok((pages, directory_len, decoded_payload, usage))
}

pub(crate) fn read_lazy_metadata_columns(
    source: &dyn ByteSource,
    region_start: u64,
    layout: &V3GroupLayout,
    limits: &ColumnarLimits,
    memory: &ReadMemoryPool,
    observer: Option<&cognivium_common::read_observer::ReadOperationObserver>,
) -> Result<[Vec<u8>; AUTHORITY_COLUMN_COUNT - 1]> {
    let mut columns: [Vec<u8>; AUTHORITY_COLUMN_COUNT - 1] = Default::default();
    let locations = &layout.columns[..AUTHORITY_COLUMN_COUNT - 1];
    let extent_start = locations
        .first()
        .ok_or_else(|| corrupt("v3 authority column directory is empty"))?
        .range
        .start;
    let extent_end = locations
        .last()
        .ok_or_else(|| corrupt("v3 authority column directory is empty"))?
        .range
        .end;
    let extent_len = extent_end
        .checked_sub(extent_start)
        .filter(|length| *length <= limits.max_row_group_bytes)
        .ok_or_else(|| limit("v3 authority metadata extent exceeds configured maximum"))?;
    let source_start = region_start
        .checked_add(to_u64(extent_start)?)
        .ok_or_else(|| corrupt("v3 authority metadata source offset overflow"))?;
    let extent = match observer {
        Some(observer) => crate::source::read_source_bytes_governed_observed(
            source,
            source_start,
            extent_len,
            memory,
            observer,
        ),
        None => read_source_bytes_governed(source, source_start, extent_len, memory),
    }
    .map_err(columnar_source_error)?;
    for (index, location) in locations.iter().enumerate() {
        let length = location.range.len();
        if length > limits.max_column_bytes {
            return Err(limit("v3 authority column exceeds configured maximum"));
        }
        let start = location
            .range
            .start
            .checked_sub(extent_start)
            .ok_or_else(|| corrupt("v3 authority column precedes metadata extent"))?;
        let end = location
            .range
            .end
            .checked_sub(extent_start)
            .ok_or_else(|| corrupt("v3 authority column exceeds metadata extent"))?;
        let bytes = extent
            .get(start..end)
            .ok_or_else(|| corrupt("v3 authority column is outside metadata extent"))?;
        if cognivium_common::checksum::hash(bytes) != location.crc32 {
            return Err(corrupt("v3 authority column checksum is invalid"));
        }
        columns[index].extend_from_slice(bytes);
    }
    Ok(columns)
}

fn paged_directory_len(bytes: &[u8], limits: &ColumnarLimits) -> Result<usize> {
    if bytes.len() < PAGE_HEADER_LEN || bytes.get(..8) != Some(PAGE_MAGIC.as_slice()) {
        return Err(corrupt("encoded payload page directory is invalid"));
    }
    let page_count = to_usize(read_u32_at(bytes, 8)?.into())?;
    if page_count > limits.max_payload_pages_per_group {
        return Err(limit(
            "encoded payload page count exceeds configured maximum",
        ));
    }
    let directory_len = to_usize(read_u64_at(bytes, 24)?)?;
    if directory_len
        != PAGE_HEADER_LEN
            .checked_add(
                page_count
                    .checked_mul(PAGE_ENTRY_LEN)
                    .ok_or_else(|| corrupt("encoded payload directory overflow"))?,
            )
            .ok_or_else(|| corrupt("encoded payload directory overflow"))?
        || directory_len > bytes.len()
    {
        return Err(corrupt("encoded payload directory length is invalid"));
    }
    Ok(directory_len)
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

fn read_region<'a>(
    source: &'a dyn ByteSource,
    region: &Range<u64>,
    offset: usize,
    length: usize,
    memory: &ReadMemoryPool,
) -> Result<GovernedSourceBytes<'a>> {
    let end = offset
        .checked_add(length)
        .ok_or_else(|| corrupt("segment relative range overflow"))?;
    if to_u64(end)? > region.end - region.start {
        return Err(corrupt("segment source region is truncated"));
    }
    let physical = region
        .start
        .checked_add(to_u64(offset)?)
        .ok_or_else(|| corrupt("segment physical offset overflow"))?;
    read_source_bytes_governed(source, physical, length, memory).map_err(columnar_source_error)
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
        .ok_or_else(|| corrupt("encoded integer offset overflow"))?;
    bytes
        .get(offset..end)
        .ok_or_else(|| corrupt("encoded integer is truncated"))?
        .try_into()
        .map_err(|_| corrupt("encoded integer length is invalid"))
}

fn push_u16(bytes: &mut Vec<u8>, value: u16) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn push_u32(bytes: &mut Vec<u8>, value: u32) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn push_u64(bytes: &mut Vec<u8>, value: u64) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn to_u16(value: usize) -> Result<u16> {
    u16::try_from(value).map_err(|_| limit("value exceeds u16"))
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

fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}

fn codec_error(error: StableError) -> StableError {
    match error.code.as_str() {
        "PAGE_CODEC_UNAVAILABLE" => StableError::new("INCOMPATIBLE_FORMAT", error.message),
        "PAGE_CODEC_LIMIT" => limit(error.message),
        "PAGE_CODEC_MEMORY_LIMIT" => StableError {
            code: "COLUMNAR_CODEC_MEMORY".into(),
            message: error.message,
            retryable: error.retryable,
        },
        "PAGE_CODEC_MEMORY_CONTRACT" => StableError::new("COLUMNAR_CODEC_CONTRACT", error.message),
        _ => corrupt(error.message),
    }
}

#[cfg(test)]
pub(crate) fn downgrade_to_minor0_fixture(mut bytes: Vec<u8>) -> Result<Vec<u8>> {
    if bytes.len() < HEADER_LEN + DIRECTORY_HEADER_LEN + FOOTER_LEN
        || bytes.get(..8) != Some(FILE_MAGIC.as_slice())
        || read_u16_at(&bytes, 10)? != WRITE_MINOR
    {
        return Err(corrupt("minor-1 fixture is invalid"));
    }
    let directory_offset = to_usize(read_u64_at(&bytes, 48)?)?;
    let group_count = to_usize(read_u32_at(&bytes, 20)?.into())?;
    let directory_len = DIRECTORY_HEADER_LEN
        .checked_add(
            group_count
                .checked_mul(DIRECTORY_ENTRY_LEN)
                .ok_or_else(|| corrupt("fixture directory size overflow"))?,
        )
        .ok_or_else(|| corrupt("fixture directory size overflow"))?;
    let footer_offset = directory_offset
        .checked_add(directory_len)
        .ok_or_else(|| corrupt("fixture footer offset overflow"))?;
    if footer_offset.checked_add(FOOTER_LEN) != Some(bytes.len()) {
        return Err(corrupt("fixture directory is invalid"));
    }
    for index in 0..group_count {
        let entry = directory_offset + DIRECTORY_HEADER_LEN + index * DIRECTORY_ENTRY_LEN;
        let offset = to_usize(read_u64_at(&bytes, entry)?)?;
        let length = to_usize(read_u64_at(&bytes, entry + 8)?)?;
        let group_end = offset
            .checked_add(length)
            .filter(|end| *end <= directory_offset)
            .ok_or_else(|| corrupt("fixture group range is invalid"))?;
        let group_footer = group_end
            .checked_sub(BLOCK_FOOTER_LEN)
            .ok_or_else(|| corrupt("fixture group footer is truncated"))?;
        put_u16(&mut bytes, offset + 10, LEGACY_MINOR);
        put_u32(&mut bytes, offset + 60, 0);
        let header_crc = cognivium_common::checksum::hash(&bytes[offset..offset + 56]);
        put_u32(&mut bytes, offset + 56, header_crc);
        let block_crc = cognivium_common::checksum::hash(&bytes[offset..group_footer]);
        put_u32(&mut bytes, group_footer + 48, block_crc);
        let footer_crc = cognivium_common::checksum::hash(&bytes[group_footer..group_footer + 52]);
        put_u32(&mut bytes, group_footer + 52, footer_crc);
        put_u32(&mut bytes, entry + 28, block_crc);
    }
    put_u16(&mut bytes, 10, LEGACY_MINOR);
    let header_crc = cognivium_common::checksum::hash(&bytes[..56]);
    put_u32(&mut bytes, 56, header_crc);
    let content_digest = blake3::hash(&bytes[..footer_offset]);
    bytes[footer_offset + 24..footer_offset + 56].copy_from_slice(content_digest.as_bytes());
    let footer_crc = cognivium_common::checksum::hash(&bytes[footer_offset..footer_offset + 56]);
    put_u32(&mut bytes, footer_offset + 56, footer_crc);
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use std::io::{Error, ErrorKind};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use cognivium_common::SharedMemoryBudget;
    use cognivium_types::ResourceId;

    use super::*;
    use crate::model::RowOperation;
    use crate::{
        ByteSource, ByteSourceUsage, ReadCachePool, SegmentReader, SortedSegmentEncoder,
        TypedColumnGroupState, TypedColumnProjector, TypedColumnSelection, TypedColumnValue,
        TypedField, TypedPredicate, TypedPredicateAlgorithmKey, TypedPredicateGroupState,
        TypedPredicateScanRequest, TypedProjectionSchema, TypedProjectionSource, TypedProjectorKey,
        TypedValueKind,
    };

    #[derive(Debug)]
    struct CountingTypedSource {
        bytes: Arc<[u8]>,
        calls: AtomicU64,
        read_bytes: AtomicU64,
    }

    impl CountingTypedSource {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                bytes: Arc::from(bytes),
                calls: AtomicU64::new(0),
                read_bytes: AtomicU64::new(0),
            }
        }
    }

    impl ByteSource for CountingTypedSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
            let start = usize::try_from(offset)
                .map_err(|_| Error::new(ErrorKind::InvalidInput, "offset overflow"))?;
            let end = start
                .checked_add(buffer.len())
                .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "range overflow"))?;
            let source = self
                .bytes
                .get(start..end)
                .ok_or_else(|| Error::new(ErrorKind::UnexpectedEof, "short source"))?;
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.read_bytes
                .fetch_add(buffer.len() as u64, Ordering::Relaxed);
            buffer.copy_from_slice(source);
            Ok(())
        }

        fn backend_name(&self) -> &'static str {
            "counting-typed-test"
        }

        fn usage(&self) -> ByteSourceUsage {
            ByteSourceUsage {
                read_calls: self.calls.load(Ordering::Relaxed),
                read_bytes: self.read_bytes.load(Ordering::Relaxed),
                ..ByteSourceUsage::default()
            }
        }
    }

    #[derive(Debug)]
    struct MutableTypedSource {
        bytes: Mutex<Vec<u8>>,
    }

    impl MutableTypedSource {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                bytes: Mutex::new(bytes),
            }
        }

        fn flip(&self, offset: usize) {
            self.bytes.lock().unwrap()[offset] ^= 1;
        }
    }

    impl ByteSource for MutableTypedSource {
        fn len(&self) -> u64 {
            self.bytes.lock().unwrap().len() as u64
        }

        fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
            let start = usize::try_from(offset)
                .map_err(|_| Error::new(ErrorKind::InvalidInput, "offset overflow"))?;
            let end = start
                .checked_add(buffer.len())
                .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "range overflow"))?;
            let bytes = self.bytes.lock().unwrap();
            let source = bytes
                .get(start..end)
                .ok_or_else(|| Error::new(ErrorKind::UnexpectedEof, "short source"))?;
            buffer.copy_from_slice(source);
            Ok(())
        }
    }

    #[derive(Debug)]
    struct TestTypedProjector;

    impl TypedColumnProjector for TestTypedProjector {
        fn key(&self) -> TypedProjectorKey {
            TypedProjectorKey::new(55, 1)
        }

        fn project(
            &self,
            source: TypedProjectionSource<'_>,
            _: &TypedProjectionSchema,
            output: &mut Vec<Option<TypedColumnValue>>,
        ) -> Result<()> {
            output.push(Some(TypedColumnValue::UnsignedInteger(
                source.payload.len() as u64,
            )));
            output.push(Some(TypedColumnValue::Utf8String(
                String::from_utf8(source.payload.to_vec()).unwrap(),
            )));
            Ok(())
        }
    }

    fn typed_codecs_with_field_limit(max_value_bytes: usize) -> Arc<ColumnCodecRegistry> {
        let mut codecs = ColumnCodecRegistry::with_builtins();
        codecs
            .typed_projections_mut()
            .register_projector(Arc::new(TestTypedProjector))
            .unwrap();
        codecs
            .typed_projections_mut()
            .register_schema(
                TypedProjectionSchema::new(
                    77,
                    1,
                    4,
                    TypedProjectorKey::new(55, 1),
                    "extension.test",
                    1,
                    1,
                    vec![
                        TypedField {
                            field_id: 1,
                            name: "payload_bytes".into(),
                            kind: TypedValueKind::UnsignedInteger,
                            nullable: false,
                            max_value_bytes,
                        },
                        TypedField {
                            field_id: 2,
                            name: "payload".into(),
                            kind: TypedValueKind::Utf8String,
                            nullable: false,
                            max_value_bytes: 64,
                        },
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        Arc::new(codecs)
    }

    fn typed_codecs() -> Arc<ColumnCodecRegistry> {
        typed_codecs_with_field_limit(8)
    }

    fn row() -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse("extension-row").unwrap(),
            commit_seq: CommitSeq(7),
            type_url: "extension.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![7; 32],
        }
    }

    fn typed_row(id: &str, payload_bytes: usize) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(payload_bytes as u64 + 1),
            type_url: "extension.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![b'a'; payload_bytes],
        }
    }

    #[test]
    fn typed_statistics_prune_disjoint_groups_and_candidate_limit_is_atomic() {
        let limits = ColumnarLimits {
            row_group_rows: 2,
            ..ColumnarLimits::default()
        };
        let codecs = typed_codecs();
        let mut encoder =
            SortedSegmentEncoder::new_with_codecs(limits.clone(), codecs.clone()).unwrap();
        for (index, payload_bytes) in [0, 1, 2, 3, 4, 5].into_iter().enumerate() {
            encoder
                .push(typed_row(&format!("row-{index}"), payload_bytes))
                .unwrap();
        }
        let (bytes, _) = encoder.finish().unwrap();
        let reader =
            SegmentReader::open_with_codec_registry(bytes, limits, codecs.clone()).unwrap();
        let selection =
            TypedColumnSelection::from_schema(codecs.typed_projections().schema(77, 1).unwrap(), 1)
                .unwrap();
        let predicate = TypedPredicate::compare(
            TypedPredicateAlgorithmKey::scalar_v1(),
            crate::TypedPredicateOperator::GreaterOrEqual,
            TypedColumnValue::UnsignedInteger(4),
        )
        .unwrap();
        let request =
            TypedPredicateScanRequest::new(selection.clone(), predicate.clone(), 2).unwrap();
        let result = reader.scan_typed_physical_predicate(&request).unwrap();
        assert_eq!(result.receipt.groups_considered, 3);
        assert_eq!(result.receipt.groups_pruned_by_statistics, 2);
        assert_eq!(result.receipt.groups_evaluated, 1);
        assert_eq!(result.receipt.rows_tested, 2);
        assert_eq!(result.receipt.rows_matched, 2);
        assert_eq!(result.receipt.statistics_read_calls, 3);
        assert_eq!(result.receipt.value.value_read_calls, 1);
        assert_eq!(
            result
                .groups
                .iter()
                .map(|group| group.state.clone())
                .collect::<Vec<_>>(),
            vec![
                TypedPredicateGroupState::PrunedByStatistics,
                TypedPredicateGroupState::PrunedByStatistics,
                TypedPredicateGroupState::MatchedOrdinals(vec![0, 1]),
            ]
        );
        drop(result);
        assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);

        let limited = TypedPredicateScanRequest::new(selection, predicate, 1).unwrap();
        assert_eq!(
            reader
                .scan_typed_physical_predicate(&limited)
                .unwrap_err()
                .code,
            "TYPED_PREDICATE_LIMIT"
        );
        assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
    }

    #[test]
    fn minor2_typed_pack_is_emitted_verified_and_optional_to_old_runtime() {
        let limits = ColumnarLimits::default();
        let codecs = typed_codecs();
        assert_eq!(
            validate_registered_typed_pack(
                &crate::typed::DecodedProjectionPack {
                    rows: 1,
                    schema_set_digest: [0; 32],
                    columns: Vec::new(),
                },
                &[row()],
                codecs.as_ref(),
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );
        let mut encoder =
            SortedSegmentEncoder::new_with_codecs(limits.clone(), codecs.clone()).unwrap();
        encoder.push(row()).unwrap();
        let (bytes, stats) = encoder.finish().unwrap();
        assert!(stats.typed_projection_encoded_bytes > 0);
        assert!(stats.maximum_typed_projection_scratch_bytes > 0);
        assert!(
            stats.maximum_scratch_admitted_bytes > stats.maximum_typed_projection_scratch_bytes
        );
        assert_eq!(read_u16_at(&bytes, 10).unwrap(), 2);
        assert_eq!(read_u16_at(&bytes, HEADER_LEN + 10).unwrap(), 2);

        let selection =
            TypedColumnSelection::from_schema(codecs.typed_projections().schema(77, 1).unwrap(), 1)
                .unwrap();
        let reader =
            SegmentReader::open_with_codec_registry(bytes.clone(), limits.clone(), codecs.clone())
                .unwrap();
        let projected = reader.read_typed_physical_column(&selection).unwrap();
        assert_eq!(projected.receipt.groups_considered, 1);
        assert_eq!(projected.receipt.groups_projected, 1);
        assert_eq!(projected.receipt.groups_requiring_fallback, 0);
        assert_eq!(projected.receipt.coalesced_pack_groups, 1);
        assert_eq!(projected.receipt.fragmented_pack_groups, 0);
        assert_eq!(projected.receipt.pack_read_calls, 1);
        assert_eq!(projected.receipt.directory_read_calls, 1);
        assert_eq!(projected.receipt.value_read_calls, 1);
        assert_eq!(projected.receipt.legacy_full_pack_groups, 0);
        assert!(projected.receipt.value_read_bytes > 0);
        assert!(projected.receipt.pack_read_bytes < stats.typed_projection_encoded_bytes as u64);
        assert!(projected.receipt.maximum_decode_admitted_bytes > 0);
        assert_eq!(projected.receipt.source.resident_calls, 1);
        assert_eq!(projected.receipt.source.source_calls, 0);
        assert_eq!(
            projected.groups[0].state,
            TypedColumnGroupState::Projected(vec![Some(TypedColumnValue::UnsignedInteger(32))])
        );
        let mut fragmented_limits = limits.clone();
        fragmented_limits.payload_page_bytes = 128;
        fragmented_limits.max_read_extent_bytes = 128;
        let fragmented_reader = SegmentReader::open_with_codec_registry(
            bytes.clone(),
            fragmented_limits,
            codecs.clone(),
        )
        .unwrap();
        let fragmented = fragmented_reader
            .read_typed_physical_column(&selection)
            .unwrap();
        assert_eq!(fragmented.groups, projected.groups);
        assert_eq!(fragmented.receipt.coalesced_pack_groups, 0);
        assert_eq!(fragmented.receipt.fragmented_pack_groups, 1);
        assert_eq!(fragmented.receipt.pack_read_calls, 3);
        assert_eq!(
            reader.cache_usage().unwrap().lazy_decode_memory.used as u64,
            projected.receipt.maximum_decode_admitted_bytes
        );
        drop(projected);
        assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
        let prune_request = TypedPredicateScanRequest::new(
            selection.clone(),
            TypedPredicate::equal(
                TypedPredicateAlgorithmKey::scalar_v1(),
                TypedColumnValue::UnsignedInteger(99),
            )
            .unwrap(),
            1,
        )
        .unwrap();
        let pruned = reader
            .scan_typed_physical_predicate(&prune_request)
            .unwrap();
        assert_eq!(pruned.receipt.groups_pruned_by_statistics, 1);
        assert_eq!(pruned.receipt.rows_tested, 0);
        assert_eq!(pruned.receipt.value.value_read_bytes, 0);
        assert!(pruned.receipt.statistics_read_bytes > 0);
        assert_eq!(
            pruned.groups[0].state,
            TypedPredicateGroupState::PrunedByStatistics
        );
        drop(pruned);
        assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);

        let match_request = TypedPredicateScanRequest::new(
            selection.clone(),
            TypedPredicate::equal(
                TypedPredicateAlgorithmKey::scalar_v1(),
                TypedColumnValue::UnsignedInteger(32),
            )
            .unwrap(),
            1,
        )
        .unwrap();
        let matched = reader
            .scan_typed_physical_predicate(&match_request)
            .unwrap();
        assert_eq!(matched.receipt.groups_evaluated, 1);
        assert_eq!(matched.receipt.rows_tested, 1);
        assert_eq!(matched.receipt.rows_matched, 1);
        assert!(matched.receipt.value.value_read_bytes > 0);
        assert_eq!(matched.receipt.retained_candidate_bytes, 4);
        assert_eq!(
            matched.groups[0].state,
            TypedPredicateGroupState::MatchedOrdinals(vec![0])
        );
        assert!(reader.cache_usage().unwrap().lazy_decode_memory.used > 0);
        drop(matched);
        assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
        assert_eq!(reader.all_rows().unwrap(), vec![row()]);
        assert!(bytes.windows(8).any(|window| window == b"CVTPPK01"));

        // A non-resident source proves that a small pack is fetched by one
        // governed backend read while retaining logical directory/value
        // accounting.
        let source = Arc::new(CountingTypedSource::new(bytes.clone()));
        let before = source.usage();
        let file_reader = SegmentReader::open_source_region_with_cache_and_codecs(
            source.clone(),
            0..bytes.len() as u64,
            limits.clone(),
            ReadCachePool::from_limits(&limits).unwrap(),
            codecs.clone(),
        )
        .unwrap();
        let after_open = source.usage();
        assert!(after_open.read_bytes > before.read_bytes);
        let file_projection = file_reader.read_typed_physical_column(&selection).unwrap();
        let after_projection = source.usage();
        assert_eq!(
            after_projection.read_calls - after_open.read_calls,
            file_projection.receipt.pack_read_calls
        );
        assert_eq!(
            after_projection.read_bytes - after_open.read_bytes,
            file_projection.receipt.pack_read_bytes
        );
        assert!(
            file_projection.receipt.pack_read_bytes < stats.typed_projection_encoded_bytes as u64
        );

        let pack_bytes = file_projection.receipt.pack_read_bytes as usize;
        let decode_bytes = file_projection.receipt.maximum_decode_admitted_bytes as usize;
        drop(file_projection);

        let rejection_source = Arc::new(CountingTypedSource::new(bytes.clone()));
        let parent_limit = crate::maximum_isolated_columnar_memory_bytes(&limits).unwrap();
        let parent = SharedMemoryBudget::new(parent_limit);
        let rejection_reader = SegmentReader::open_source_region_with_cache_and_codecs(
            rejection_source.clone(),
            0..bytes.len() as u64,
            limits.clone(),
            ReadCachePool::from_limits_with_memory(&limits, parent.clone()).unwrap(),
            codecs.clone(),
        )
        .unwrap();
        let after_rejection_open = rejection_source.usage();
        let available = pack_bytes + decode_bytes - 1;
        let competing = parent.reserve(parent_limit - available).unwrap();
        let error = rejection_reader
            .read_typed_physical_column(&selection)
            .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        let after_rejection = rejection_source.usage();
        assert_eq!(
            after_rejection.read_calls - after_rejection_open.read_calls,
            1
        );
        assert_eq!(
            after_rejection.read_bytes - after_rejection_open.read_bytes,
            pack_bytes as u64
        );
        drop(competing);
        assert_eq!(parent.usage().used, 0);

        // Mutating an unrequested extent does not force unrelated field I/O,
        // while the requested corrupt field and full-file verification fail.
        let pack_start = bytes
            .windows(8)
            .position(|window| window == b"CVTPPK01")
            .unwrap();
        let second_entry = pack_start + 64 + 96;
        let second_offset = read_u64_at(&bytes, second_entry + 56).unwrap() as usize;
        let mutable_source = Arc::new(MutableTypedSource::new(bytes.clone()));
        let mutable_reader = SegmentReader::open_source_region_with_cache_and_codecs(
            mutable_source.clone(),
            0..bytes.len() as u64,
            limits.clone(),
            ReadCachePool::from_limits(&limits).unwrap(),
            codecs.clone(),
        )
        .unwrap();
        mutable_source.flip(pack_start + second_offset + 8);
        assert!(
            mutable_reader
                .read_typed_physical_column(&selection)
                .is_ok()
        );
        assert_eq!(
            mutable_reader.verify().unwrap_err().code,
            "COLUMNAR_CORRUPT"
        );
        let payload_selection =
            TypedColumnSelection::from_schema(codecs.typed_projections().schema(77, 1).unwrap(), 2)
                .unwrap();
        assert_eq!(
            mutable_reader
                .read_typed_physical_column(&payload_selection)
                .unwrap_err()
                .code,
            "TYPED_COLUMN_CORRUPT"
        );

        // The projection is optional. A reader without its domain schema still
        // verifies every outer checksum and preserves canonical authority rows.
        let fallback = SegmentReader::open(bytes, limits).unwrap();
        assert_eq!(fallback.all_rows().unwrap(), vec![row()]);

        let mut legacy_encoder = SortedSegmentEncoder::new(ColumnarLimits::default()).unwrap();
        legacy_encoder.push(row()).unwrap();
        let (legacy_bytes, _) = legacy_encoder.finish().unwrap();
        let legacy_reader = SegmentReader::open_with_codec_registry(
            legacy_bytes,
            ColumnarLimits::default(),
            codecs,
        )
        .unwrap();
        let legacy = legacy_reader
            .read_typed_physical_column(&selection)
            .unwrap();
        assert_eq!(legacy.receipt.pack_read_calls, 0);
        assert_eq!(legacy.receipt.groups_requiring_fallback, 1);
        assert_eq!(
            legacy.groups[0].state,
            TypedColumnGroupState::FallbackRequired
        );
        let legacy_scan = legacy_reader
            .scan_typed_physical_predicate(&match_request)
            .unwrap();
        assert_eq!(legacy_scan.receipt.groups_requiring_fallback, 1);
        assert_eq!(legacy_scan.receipt.statistics_read_bytes, 0);
        assert_eq!(
            legacy_scan.groups[0].state,
            TypedPredicateGroupState::FallbackRequired
        );

        // A runtime claiming the persisted identity with a different schema
        // must fail closed instead of silently consuming stale projections.
        let mut encoder =
            SortedSegmentEncoder::new_with_codecs(ColumnarLimits::default(), typed_codecs())
                .unwrap();
        encoder.push(row()).unwrap();
        let (bytes, _) = encoder.finish().unwrap();
        assert!(
            SegmentReader::open_with_codec_registry(
                bytes,
                ColumnarLimits::default(),
                typed_codecs_with_field_limit(4),
            )
            .is_err()
        );
    }

    #[test]
    fn optional_extension_is_verified_and_skipped_but_required_is_rejected() {
        let limits = ColumnarLimits::default();
        let rows = vec![row()];
        let codecs = ColumnCodecRegistry::with_builtins();
        let mut columns = encoded_authority_columns(&rows, &limits, &codecs).unwrap();
        columns.push(EncodedColumn {
            column_id: 1_024,
            codec_id: u16::MAX,
            flags: 0,
            logical_values: 1,
            logical_bytes: 4,
            bytes: vec![1, 2, 3, 4],
            directory_crc_only: false,
        });
        let block = encode_group_columns(&rows, columns, &limits).unwrap();
        let parsed = parse_block(
            &block,
            &limits,
            &ColumnCodecRegistry::with_builtins(),
            0,
            0,
            None,
        )
        .unwrap();
        assert_eq!(parsed.rows, rows);
        assert_eq!(parsed.metadata.storage.v3_column_count(), Some(10));

        let mut columns = encoded_authority_columns(&rows, &limits, &codecs).unwrap();
        columns.push(EncodedColumn {
            column_id: 1_024,
            codec_id: u16::MAX,
            flags: REQUIRED_COLUMN_FLAG,
            logical_values: 1,
            logical_bytes: 4,
            bytes: vec![1, 2, 3, 4],
            directory_crc_only: false,
        });
        let block = encode_group_columns(&rows, columns, &limits).unwrap();
        assert_eq!(
            parse_block(
                &block,
                &limits,
                &ColumnCodecRegistry::with_builtins(),
                0,
                0,
                None,
            )
            .unwrap_err()
            .code,
            "INCOMPATIBLE_FORMAT"
        );
    }

    #[test]
    fn descriptor_limits_and_authority_codec_fail_closed() {
        let limits = ColumnarLimits::default();
        let rows = vec![row()];
        let codecs = ColumnCodecRegistry::with_builtins();
        let mut columns = encoded_authority_columns(&rows, &limits, &codecs).unwrap();
        columns[0].codec_id = CODEC_BITMAP;
        let block = encode_group_columns(&rows, columns, &limits).unwrap();
        assert_eq!(
            parse_block(
                &block,
                &limits,
                &ColumnCodecRegistry::with_builtins(),
                0,
                0,
                None,
            )
            .unwrap_err()
            .code,
            "INCOMPATIBLE_FORMAT"
        );

        let mut columns = encoded_authority_columns(&rows, &limits, &codecs).unwrap();
        columns.push(EncodedColumn {
            column_id: 1_024,
            codec_id: u16::MAX,
            flags: 0,
            logical_values: 1,
            logical_bytes: 1,
            bytes: vec![1],
            directory_crc_only: false,
        });
        let block = encode_group_columns(&rows, columns, &limits).unwrap();
        let mut restrictive = limits;
        restrictive.max_columns_per_group = AUTHORITY_COLUMN_COUNT;
        assert_eq!(
            parse_block(
                &block,
                &restrictive,
                &ColumnCodecRegistry::with_builtins(),
                0,
                0,
                None,
            )
            .unwrap_err()
            .code,
            "COLUMNAR_LIMIT"
        );
    }

    #[test]
    fn zstd_pages_round_trip_deterministically_and_keep_dual_checksums() {
        let limits = ColumnarLimits {
            payload_page_bytes: 4 * 1024,
            payload_compression: PayloadCompression::AdaptiveZstdLevel1,
            ..ColumnarLimits::default()
        };
        let mut payload = Vec::new();
        for ordinal in 0..16_384usize {
            payload.push(b'a' + (ordinal % 4) as u8);
        }
        let codecs = ColumnCodecRegistry::with_builtins();
        let first = encode_paged_payload(&payload, &limits, &codecs).unwrap();
        let second = encode_paged_payload(&payload, &limits, &codecs).unwrap();
        assert_eq!(first, second);
        assert_eq!(
            blake3::hash(&first).to_hex().as_str(),
            "a857471a4789098e25ed27aa172bb969b0dd948b834f3c447a37737e55220bf3"
        );
        assert!(first.len() < payload.len() / 4);
        let (pages, directory_len, decoded, usage) =
            parse_payload_pages(&first, 7_000, payload.len(), &limits, &codecs).unwrap();
        assert_eq!(decoded, payload);
        assert_eq!(pages.len(), 4);
        assert!(pages.iter().all(|page| page.codec_id == PAGE_CODEC_ZSTD));
        assert!(
            pages
                .iter()
                .all(|page| page.encoded_crc32 != page.decoded_crc32)
        );
        assert_eq!(directory_len, PAGE_HEADER_LEN + 4 * PAGE_ENTRY_LEN);
        assert_eq!(usage.compressed_pages, 4);
        assert_eq!(usage.decoded_crc_calls, 4);
        assert!(usage.invariants_hold());
    }

    #[test]
    fn lz4_pages_round_trip_deterministically_and_keep_dual_checksums() {
        let limits = ColumnarLimits {
            payload_page_bytes: 4 * 1024,
            payload_compression: PayloadCompression::AdaptiveLz4Fast,
            ..ColumnarLimits::default()
        };
        let payload: Vec<_> = (0..16_384usize)
            .map(|ordinal| b'a' + (ordinal % 4) as u8)
            .collect();
        let codecs = ColumnCodecRegistry::with_builtins();
        let first = encode_paged_payload(&payload, &limits, &codecs).unwrap();
        let second = encode_paged_payload(&payload, &limits, &codecs).unwrap();
        assert_eq!(first, second);
        assert_eq!(
            blake3::hash(&first).to_hex().as_str(),
            "1ec1529cae5bc1a106d473b22e5338162b1756c1702610fc9df382d43b5df547"
        );
        assert!(first.len() < payload.len() / 4);
        let (pages, directory_len, decoded, usage) =
            parse_payload_pages(&first, 7_000, payload.len(), &limits, &codecs).unwrap();
        assert_eq!(decoded, payload);
        assert_eq!(pages.len(), 4);
        assert!(pages.iter().all(|page| page.codec_id == PAGE_CODEC_LZ4));
        assert!(
            pages
                .iter()
                .all(|page| page.encoded_crc32 != page.decoded_crc32)
        );
        assert_eq!(directory_len, PAGE_HEADER_LEN + 4 * PAGE_ENTRY_LEN);
        assert_eq!(usage.compressed_pages, 4);
        assert_eq!(usage.decoded_crc_calls, 4);
        assert!(usage.invariants_hold());
    }

    #[test]
    fn adaptive_compression_keeps_incompressible_pages_raw() {
        let limits = ColumnarLimits {
            payload_page_bytes: 32 * 1024,
            payload_compression: PayloadCompression::AdaptiveZstdLevel1,
            ..ColumnarLimits::default()
        };
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut payload = vec![0u8; limits.payload_page_bytes];
        for chunk in payload.chunks_mut(8) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
        }
        let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
        let probe = codecs
            .compression_probes()
            .require(limits.payload_compression_probe)
            .unwrap();
        assert!(!probe.should_attempt(&payload));
        let mut encoders = PageCodecEncoderPool::with_runtime(codecs.page_codec_runtime().clone());
        let (encoded, codec) = encode_payload_page(&payload, &limits, &mut encoders).unwrap();
        assert_eq!(codec, PageCodecKey::raw());
        assert_eq!(encoded, payload);

        let repeated_alphabet = (0u8..=u8::MAX)
            .cycle()
            .take(limits.payload_page_bytes)
            .collect::<Vec<_>>();
        assert!(probe.should_attempt(&repeated_alphabet));
        assert_eq!(
            encode_payload_page(&repeated_alphabet, &limits, &mut encoders)
                .unwrap()
                .1,
            PageCodecKey::zstd_level1()
        );
    }

    #[test]
    fn sampled_probe_routes_periodic_and_partially_noisy_pages_to_both_codecs() {
        let page_bytes = 32 * 1024;
        let periodic251 = (0..page_bytes)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let mut state = 0xa4ce_18b7_53d9_206fu64;
        let mixed = (0..page_bytes)
            .map(|index| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                if index % 4 == 0 {
                    state as u8
                } else {
                    (index % 64) as u8
                }
            })
            .collect::<Vec<_>>();
        let codecs = ColumnCodecRegistry::with_builtins();
        for (compression, key) in [
            (
                PayloadCompression::AdaptiveZstdLevel1,
                PageCodecKey::zstd_level1(),
            ),
            (
                PayloadCompression::AdaptiveLz4Fast,
                PageCodecKey::lz4_fast(),
            ),
        ] {
            let limits = ColumnarLimits {
                payload_page_bytes: page_bytes,
                payload_compression: compression,
                ..ColumnarLimits::default()
            };
            let mut encoders =
                PageCodecEncoderPool::with_runtime(codecs.page_codec_runtime().clone());
            for page in [&periodic251, &mixed] {
                let (encoded, actual) = encode_payload_page(page, &limits, &mut encoders).unwrap();
                assert_eq!(actual, key);
                assert!(encoded.len() + page.len().div_ceil(8) <= page.len());
            }
        }
    }

    #[test]
    fn payload_codec_work_distinguishes_policy_prescreen_fallback_and_acceptance() {
        let codecs = ColumnCodecRegistry::with_builtins();
        let page_bytes = 32 * 1024;
        let repeated = vec![b'x'; page_bytes];
        let compressible: Vec<_> = (0..page_bytes).map(|index| (index % 64) as u8).collect();
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut random = Vec::with_capacity(page_bytes);
        let mut noisy_128 = Vec::with_capacity(page_bytes);
        for _ in 0..page_bytes {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            random.push(seed as u8);
            noisy_128.push(seed as u8 & 0x7f);
        }

        let raw_limits = ColumnarLimits {
            payload_page_bytes: page_bytes,
            payload_compression: PayloadCompression::Raw,
            ..ColumnarLimits::default()
        };
        let (_, raw) = encode_paged_payload_accounted(&repeated, &raw_limits, &codecs).unwrap();
        assert_eq!((raw.raw_pages, raw.compression_attempts), (1, 0));
        assert!(raw.invariants_hold());

        let adaptive = ColumnarLimits {
            payload_page_bytes: page_bytes,
            payload_compression: PayloadCompression::AdaptiveZstdLevel1,
            ..ColumnarLimits::default()
        };
        let (_, rejected) = encode_paged_payload_accounted(&random, &adaptive, &codecs).unwrap();
        assert_eq!(rejected.compression_prescreen_rejected_pages, 1);
        assert_eq!(rejected.compression_probe_calls, 1);
        assert_eq!(rejected.compression_probe_input_bytes, page_bytes as u64);
        assert_eq!(rejected.raw_pages, 1);
        assert_eq!(rejected.codec_encode.calls, 0);
        assert!(rejected.invariants_hold());

        let (_, fallback) = encode_paged_payload_accounted(&noisy_128, &adaptive, &codecs).unwrap();
        assert_eq!(fallback.compression_attempts, 1);
        assert_eq!(fallback.compression_probe_calls, 1);
        assert_eq!(fallback.compression_fallback_pages, 1);
        assert_eq!(fallback.raw_pages, 1);
        assert_eq!(fallback.codec_encode.calls, 1);
        assert!(fallback.invariants_hold());

        let (_, accepted) =
            encode_paged_payload_accounted(&compressible, &adaptive, &codecs).unwrap();
        assert_eq!(accepted.compression_attempts, 1);
        assert_eq!(accepted.compression_probe_calls, 1);
        assert_eq!(accepted.compression_accepted_pages, 1);
        assert_eq!(accepted.compressed_pages, 1);
        assert!(accepted.encoded_crc_bytes < accepted.decoded_crc_bytes);
        assert!(accepted.invariants_hold());
    }

    #[test]
    fn compressed_pages_reject_corruption_and_excessive_expansion_before_decode() {
        let limits = ColumnarLimits {
            payload_page_bytes: 8 * 1024,
            payload_compression: PayloadCompression::AdaptiveZstdLevel1,
            ..ColumnarLimits::default()
        };
        let payload = vec![0x5a; limits.payload_page_bytes];
        let codecs = ColumnCodecRegistry::with_builtins();
        let encoded = encode_paged_payload(&payload, &limits, &codecs).unwrap();

        let mut corrupt_encoded = encoded.clone();
        *corrupt_encoded.last_mut().unwrap() ^= 0x80;
        assert_eq!(
            parse_payload_pages(&corrupt_encoded, 0, payload.len(), &limits, &codecs)
                .unwrap_err()
                .code,
            "COLUMNAR_CORRUPT"
        );

        let mut corrupt_decoded_crc = encoded;
        corrupt_decoded_crc[PAGE_HEADER_LEN + 36..PAGE_HEADER_LEN + 40]
            .copy_from_slice(&0u32.to_le_bytes());
        assert_eq!(
            parse_payload_pages(&corrupt_decoded_crc, 0, payload.len(), &limits, &codecs,)
                .unwrap_err()
                .code,
            "COLUMNAR_CORRUPT"
        );

        let compressed = zstd::bulk::compress(&payload, 1).unwrap();
        let restrictive = ColumnarLimits {
            payload_page_bytes: limits.payload_page_bytes,
            max_page_expansion_ratio: 2,
            ..ColumnarLimits::default()
        };
        assert_eq!(
            decode_checked(
                &compressed,
                PageDescriptor {
                    decoded_len: payload.len(),
                    codec_id: PAGE_CODEC_ZSTD,
                    codec_version: PAGE_CODEC_VERSION,
                    encoded_crc32: cognivium_common::checksum::hash(&compressed),
                    decoded_crc32: cognivium_common::checksum::hash(&payload),
                },
                &restrictive,
                &mut PageCodecDecoderPool::with_runtime(codecs.page_codec_runtime().clone(),),
            )
            .unwrap_err()
            .code,
            "COLUMNAR_LIMIT"
        );
    }
}
