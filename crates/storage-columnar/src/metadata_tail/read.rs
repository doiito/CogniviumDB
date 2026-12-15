//! Native V4 parsing. No reader or cache registration exists before root acceptance.
use std::ops::Range;

use cognivium_common::{Digest, Result};

use super::stream::{MetadataStream, RecordSource};
use super::wire::{self, Record, RecordCoverage, corrupt};
use super::{
    ExpectedMetadataTailIntegrity, FOOTER_BYTES, HEADER_BYTES, METADATA_HEADER_BYTES,
    MetadataTailReadOptions, RECORD_HEADER_BYTES,
};
use crate::codec::ParsedSegment;
use crate::column_codec::{CODEC_MEMBERSHIP, ColumnCodecRegistry};
use crate::fence_directory::GroupDirectoryBuilder;
use crate::format_v3::DeferredParseUsage;
use crate::model::{ColumnarLimits, GroupStorage};
use crate::parse_memory::{ParseAdmission, ParsedGroupMetadata, PreviousKey};
use crate::read_memory::ReadMemoryPool;
use crate::source::{
    ByteSource, columnar_source_error, read_source_bytes_governed, validate_source_region,
};

#[allow(clippy::too_many_arguments)]
pub(crate) fn parse(
    source: &dyn ByteSource,
    region: Range<u64>,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    expected: Option<&ExpectedMetadataTailIntegrity>,
) -> Result<(ParsedSegment, DeferredParseUsage)> {
    parse_with_options(
        source,
        region,
        limits,
        codecs,
        memory,
        expected,
        MetadataTailReadOptions::default(),
    )
}

pub(crate) fn parse_with_options(
    source: &dyn ByteSource,
    region: Range<u64>,
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    expected: Option<&ExpectedMetadataTailIntegrity>,
    options: MetadataTailReadOptions,
) -> Result<(ParsedSegment, DeferredParseUsage)> {
    limits.validate()?;
    validate_source_region(source, &region).map_err(columnar_source_error)?;
    let length = usize::try_from(region.end - region.start)
        .map_err(|_| corrupt("metadata-tail region exceeds address space"))?;
    if length > limits.max_segment_bytes {
        return Err(super::limit(
            "metadata-tail segment exceeds configured maximum",
        ));
    }
    if length < HEADER_BYTES + METADATA_HEADER_BYTES + FOOTER_BYTES {
        return Err(corrupt("metadata-tail segment is truncated"));
    }
    let trusted = expected
        .map(|proof| {
            Ok::<_, cognivium_common::StableError>((
                wire::canonical_digest_bytes(&proof.segment.digest)?,
                wire::canonical_digest_bytes(&proof.metadata.root)?,
            ))
        })
        .transpose()?;
    let header_bytes: [u8; HEADER_BYTES] =
        read_source_bytes_governed(source, region.start, HEADER_BYTES, memory)
            .map_err(columnar_source_error)?
            .as_ref()
            .try_into()
            .expect("fixed header");
    let header = wire::header(&header_bytes, length, limits)?;
    let footer_at = region.end - FOOTER_BYTES as u64;
    let footer_bytes: [u8; FOOTER_BYTES] =
        read_source_bytes_governed(source, footer_at, FOOTER_BYTES, memory)
            .map_err(columnar_source_error)?
            .as_ref()
            .try_into()
            .expect("fixed footer");
    let footer = wire::footer(&footer_bytes, length, &header)?;
    if let Some(proof) = expected
        && (header.rows != proof.segment.row_count
            || footer.metadata_bytes as u64 != proof.metadata.metadata_bytes
            || trusted.expect("validated proof").1 != footer.metadata_root)
    {
        return Err(corrupt(
            "metadata-tail envelope does not match trusted proof",
        ));
    }
    let metadata_at = region
        .start
        .checked_add(header.metadata_offset as u64)
        .ok_or_else(|| corrupt("metadata-tail physical offset overflows"))?;
    let stream = MetadataStream::new(
        source,
        metadata_at..footer_at,
        &header_bytes,
        memory,
        options,
    )?;
    let mut metadata_header = [0; METADATA_HEADER_BYTES];
    stream
        .read_exact_at(metadata_at, &mut metadata_header)
        .map_err(io_error)?;
    wire::metadata_header(&metadata_header, &header, &footer)?;
    let mut coverage = RecordCoverage::new(&header, &footer)?;
    let mut groups = GroupDirectoryBuilder::new(header.groups, Some(memory))?;
    let mut previous = PreviousKey::default();
    let mut payload_bytes = 0usize;
    let mut decoded_estimated_bytes = 0usize;
    let mut usage = DeferredParseUsage::default();
    let mut payload_codecs = crate::PayloadCodecUsage::default();
    let mut content = blake3::Hasher::new();
    let mut file_crc = cognivium_common::checksum::Hasher::new();
    content.update(&header_bytes);
    file_crc.update(&header_bytes);
    let mut cursor = metadata_at + METADATA_HEADER_BYTES as u64;
    for index in 0..header.groups {
        let mut fixed = [0; RECORD_HEADER_BYTES];
        stream.read_exact_at(cursor, &mut fixed).map_err(io_error)?;
        let record = wire::record(&fixed, &header, limits)?;
        coverage.accept(&record)?;
        let (metadata, logical_payload) = if expected.is_some() {
            let alias = RecordSource::new(&stream, region.start, cursor, &record)?;
            let parsed = crate::format_v3::parse_tail_group(
                &alias,
                &region,
                &record,
                limits,
                codecs,
                memory,
                &mut ParseAdmission::source(memory, &mut groups),
            )?;
            if !parsed.coalesced_metadata
                || parsed.metadata_prefix_bytes != record.prefix_bytes as u64
            {
                return Err(corrupt(
                    "metadata-tail prefix does not match V3 group contract",
                ));
            }
            validate_membership(&parsed.metadata, &record)?;
            if !previous.precedes(parsed.metadata.min_id()?, parsed.first_commit) {
                return Err(corrupt("metadata-tail MVCC rows are not strictly ordered"));
            }
            if index + 1 < header.groups {
                previous.update(parsed.metadata.max_id()?, parsed.last_commit, memory)?;
            }
            usage.payload_pages = usage.payload_pages.saturating_add(parsed.payload_pages);
            usage.payload_bytes = usage.payload_bytes.saturating_add(parsed.payload_bytes);
            usage.coalesced_groups = usage.coalesced_groups.saturating_add(1);
            usage.metadata_bytes = usage
                .metadata_bytes
                .saturating_add(parsed.metadata_prefix_bytes);
            (parsed.metadata, parsed.payload_logical_bytes)
        } else {
            let block = read_source_bytes_governed(
                source,
                region.start + record.data_offset as u64,
                record.block_bytes,
                memory,
            )
            .map_err(columnar_source_error)?;
            let mut parsed = crate::format_v3::parse_tail_block(
                &block,
                limits,
                codecs,
                record.data_offset,
                record.first_row,
                ParseAdmission::source(memory, &mut groups),
            )?;
            if parsed.rows.len() != record.rows
                || u32::from_le_bytes(
                    block[block.len() - 8..block.len() - 4]
                        .try_into()
                        .expect("validated group"),
                ) != record.block_crc32
                || u32::from_le_bytes(block[60..64].try_into().expect("validated group")) as usize
                    != record.prefix_bytes
            {
                return Err(corrupt("metadata-tail record disagrees with Data group"));
            }
            let metadata = parsed.take_source_metadata()?;
            validate_membership(&metadata, &record)?;
            compare_copies(&stream, cursor, &record, &block)?;
            if let Some(first) = parsed.rows.first()
                && !previous.precedes(first.resource_id.as_str(), first.commit_seq)
            {
                return Err(corrupt("metadata-tail MVCC rows are not strictly ordered"));
            }
            if index + 1 < header.groups
                && let Some(last) = parsed.rows.last()
            {
                previous.update(last.resource_id.as_str(), last.commit_seq, memory)?;
            }
            let logical = parsed.rows.iter().try_fold(0usize, |total, row| {
                total
                    .checked_add(row.payload.len())
                    .ok_or_else(|| super::limit("metadata-tail payload byte count overflows"))
            })?;
            payload_codecs.saturating_merge(parsed.payload_codec_usage);
            content.update(&block);
            file_crc.update(&block);
            (metadata, logical)
        };
        payload_bytes = payload_bytes
            .checked_add(logical_payload)
            .filter(|bytes| *bytes <= limits.max_total_payload_bytes)
            .ok_or_else(|| super::limit("metadata-tail payload bytes exceed configured maximum"))?;
        decoded_estimated_bytes = decoded_estimated_bytes
            .checked_add(metadata.decoded_estimated_bytes())
            .ok_or_else(|| super::limit("metadata-tail decoded row estimate overflows"))?;
        groups.push_parsed(metadata)?;
        cursor = cursor
            .checked_add(record.record_bytes as u64)
            .ok_or_else(|| corrupt("metadata-tail record position overflows"))?;
    }
    coverage.finish(&header)?;
    if cursor != footer_at {
        return Err(corrupt("metadata-tail metadata has trailing bytes"));
    }
    let groups = groups.finish()?;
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
    if actual_min != header.min_commit || actual_max != header.max_commit {
        return Err(corrupt("metadata-tail commit range does not match groups"));
    }
    let (metadata_root, mut scan) = stream.finish()?;
    if metadata_root != footer.metadata_root
        || trusted.is_some_and(|(_, root)| root != metadata_root)
    {
        return Err(corrupt("metadata-tail root is invalid"));
    }
    let (identity, digest, crc32) = if let Some(expected) = expected {
        (
            trusted.expect("validated proof").0,
            expected.segment.digest.clone(),
            expected.segment.crc32,
        )
    } else {
        // Append the same physical metadata bytes after Data. Resident inputs
        // borrow their immutable backing; other inputs reuse the charged window.
        scan.visit(source, metadata_at..footer_at, |bytes| {
            content.update(bytes);
            file_crc.update(bytes);
        })?;
        if content.finalize().as_bytes() != &footer.content_digest {
            return Err(corrupt("metadata-tail physical content digest is invalid"));
        }
        content.update(&footer_bytes);
        file_crc.update(&footer_bytes);
        let identity = *content.finalize().as_bytes();
        (
            identity,
            Digest::from_blake3_bytes(identity),
            file_crc.finalize(),
        )
    };
    drop(scan);
    Ok((
        ParsedSegment {
            groups,
            row_count: header.rows,
            min_commit: header.min_commit,
            max_commit: header.max_commit,
            decoded_estimated_bytes,
            // Cache identity must be trusted/computed whole-artifact bytes.
            content_digest: identity,
            file_digest: digest,
            file_crc32: crc32,
            payload_codec_usage: payload_codecs,
        },
        usage,
    ))
}

fn validate_membership(metadata: &ParsedGroupMetadata, record: &Record) -> Result<()> {
    let GroupStorage::V3(layout) = metadata.storage() else {
        return Err(corrupt("metadata-tail group codec is unsupported"));
    };
    let membership = layout.columns.get(9).filter(|column| {
        column.column_id == crate::point_filter::COLUMN_ID && column.codec_id == CODEC_MEMBERSHIP
    });
    match membership {
        Some(column)
            if column.range.start.checked_sub(record.data_offset)
                == Some(record.membership_offset)
                && column.range.len() == record.membership_bytes =>
        {
            Ok(())
        }
        None if record.membership_offset == 0 && record.membership_bytes == 0 => Ok(()),
        _ => Err(corrupt(
            "metadata-tail membership copy does not match descriptor",
        )),
    }
}

fn compare_copies(
    stream: &MetadataStream<'_>,
    at: u64,
    record: &Record,
    block: &[u8],
) -> Result<()> {
    let prefix_at = at + RECORD_HEADER_BYTES as u64;
    stream
        .compare(prefix_at, &block[..record.prefix_bytes])
        .map_err(io_error)?;
    let membership_at = prefix_at + record.prefix_bytes as u64;
    stream
        .compare(
            membership_at,
            &block[record.membership_offset..record.membership_offset + record.membership_bytes],
        )
        .map_err(io_error)?;
    stream
        .compare(
            membership_at + record.membership_bytes as u64,
            &block[block.len() - 56..],
        )
        .map_err(io_error)
}

fn io_error(error: std::io::Error) -> cognivium_common::StableError {
    columnar_source_error(crate::source::source_io_error(error))
}
