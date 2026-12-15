use crate::{
    PackDescriptor, PackInspection, RecoveryPackCodecUsage, RecoveryPackConfig,
    RecoveryPackResources, files, format,
};
use cognivium_common::{Result, StableError, checksum, stream_io::DigestReader};
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecKey};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use std::{
    io::{BufReader, Read},
    path::Path,
};

pub fn verify(
    directory: &Path,
    descriptor: &PackDescriptor,
    config: &RecoveryPackConfig,
) -> Result<PackInspection> {
    verify_with_governor(
        directory,
        descriptor,
        config,
        &crate::default_governor()?,
        IoContext::commit_recovery(),
    )
}

pub fn verify_with_governor(
    directory: &Path,
    descriptor: &PackDescriptor,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<PackInspection> {
    let codecs = crate::default_codec_runtime();
    verify_with_resources(
        directory,
        descriptor,
        config,
        RecoveryPackResources::new(governor, context, &codecs),
    )
}

pub fn verify_with_resources(
    directory: &Path,
    descriptor: &PackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
) -> Result<PackInspection> {
    visit_with_resources(directory, descriptor, config, resources, |_, _| Ok(()))
}

pub fn visit(
    directory: &Path,
    descriptor: &PackDescriptor,
    config: &RecoveryPackConfig,
    visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<PackInspection> {
    visit_with_governor(
        directory,
        descriptor,
        config,
        &crate::default_governor()?,
        IoContext::commit_recovery(),
        visitor,
    )
}

pub fn visit_with_governor(
    directory: &Path,
    descriptor: &PackDescriptor,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<PackInspection> {
    let codecs = crate::default_codec_runtime();
    visit_with_resources(
        directory,
        descriptor,
        config,
        RecoveryPackResources::new(governor, context, &codecs),
        visitor,
    )
}

pub fn visit_with_resources(
    directory: &Path,
    descriptor: &PackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<PackInspection> {
    let io = resources.io();
    io.check_deadline()?;
    config.validate()?;
    validate_descriptor(descriptor, config)?;
    let decoders = prepare_decoders(descriptor, config, resources)?;
    crate::namespace::ensure_directory(directory, io)?;
    let path = files::descriptor_path(directory, &descriptor.file_name)?;
    let verified = crate::namespace::verified_open(&path, false, io)?;
    if verified.bytes != descriptor.bytes {
        return Err(format::corrupt(
            "recovery pack length differs from descriptor",
        ));
    }
    let governed = io.reader(verified.file);
    visit_stream(
        BufReader::with_capacity(64 * 1024, governed),
        descriptor,
        config,
        decoders,
        visitor,
    )
}

pub(crate) fn prepare_decoders(
    descriptor: &PackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
) -> Result<PageCodecDecoderPool> {
    let mut decoders = PageCodecDecoderPool::with_runtime(resources.page_codecs.clone());
    if let Some(key) = descriptor_codec(descriptor.compression)
        && descriptor.compressed_pages > 0
    {
        let maximum_decoded = config
            .max_record_bytes
            .checked_add(format::RECORD_HEADER_BYTES)
            .ok_or_else(|| format::limit("page limit overflow"))?
            .max(descriptor.page_decoded_bytes);
        decoders
            .prepare(key, maximum_decoded)
            .map_err(codec_error)?;
    }
    Ok(decoders)
}

/// Shared logical parser for plaintext files and authenticated encrypted views.
pub(crate) fn visit_stream<R: Read>(
    source: R,
    descriptor: &PackDescriptor,
    config: &RecoveryPackConfig,
    mut decoders: PageCodecDecoderPool,
    mut visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<PackInspection> {
    let mut reader = DigestReader::new(source);
    let mut header_bytes = [0; format::FILE_HEADER_BYTES];
    reader
        .read_exact(&mut header_bytes)
        .map_err(format::io_error)?;
    let header = format::parse_file(&header_bytes)?;
    if header.page_target as usize != descriptor.page_decoded_bytes
        || (header.first_seq, header.last_seq, header.records)
            != (
                descriptor.first_commit_seq,
                descriptor.last_commit_seq,
                descriptor.record_count,
            )
    {
        return Err(format::corrupt(
            "recovery pack header differs from descriptor",
        ));
    }
    let mut next_seq = 1_u64;
    let mut pages = 0_u64;
    let mut raw_pages = 0_u64;
    let mut compressed_pages = 0_u64;
    let mut decoded_total = 0_u64;
    let mut max_decoded = 0_usize;
    let mut max_encoded = 0_usize;
    let mut codec_usage = RecoveryPackCodecUsage::default();
    while pages < descriptor.page_count {
        let mut bytes = [0; format::PAGE_HEADER_BYTES];
        reader.read_exact(&mut bytes).map_err(format::io_error)?;
        let page = format::parse_page(&bytes)?;
        validate_page(&page, descriptor, config, next_seq)?;
        let encoded_len = page.encoded_bytes as usize;
        let decoded_len = page.decoded_bytes as usize;
        let mut encoded = Vec::new();
        encoded
            .try_reserve_exact(encoded_len)
            .map_err(|_| format::limit("encoded page allocation failed"))?;
        encoded.resize(encoded_len, 0);
        reader.read_exact(&mut encoded).map_err(format::io_error)?;
        if page.codec == format::CODEC_RAW {
            raw_pages += 1;
            codec_usage.raw_pages = codec_usage.raw_pages.saturating_add(1);
        } else {
            compressed_pages += 1;
            codec_usage.compressed_pages = codec_usage.compressed_pages.saturating_add(1);
        }
        codec_usage.encoded_crc_calls = codec_usage.encoded_crc_calls.saturating_add(1);
        codec_usage.encoded_crc_bytes = codec_usage
            .encoded_crc_bytes
            .saturating_add(to_u64(encoded.len()));
        if checksum::hash(&encoded) != page.encoded_crc32 {
            return Err(format::corrupt("encoded recovery page CRC mismatch"));
        }
        let decoded = if page.codec == format::CODEC_RAW {
            if encoded_len != decoded_len || page.encoded_crc32 != page.decoded_crc32 {
                return Err(format::corrupt("raw recovery page declarations disagree"));
            }
            encoded
        } else {
            let expansion_ratio = config
                .max_expansion_ratio
                .max(descriptor.page_decoded_bytes.div_ceil(encoded_len.max(1)));
            let before = decoders.usage();
            let key = page_codec(page.codec)?;
            let decoded = decoders
                .decode(
                    key,
                    &encoded,
                    decoded_len,
                    config
                        .max_record_bytes
                        .saturating_add(format::RECORD_HEADER_BYTES)
                        .max(descriptor.page_decoded_bytes),
                    expansion_ratio,
                )
                .map_err(codec_error);
            codec_usage
                .codec
                .saturating_merge(decoders.usage().saturating_difference(before));
            let decoded = decoded?;
            codec_usage.decoded_crc_calls = codec_usage.decoded_crc_calls.saturating_add(1);
            codec_usage.decoded_crc_bytes = codec_usage
                .decoded_crc_bytes
                .saturating_add(to_u64(decoded.len()));
            decoded
        };
        if decoded.len() != decoded_len
            || (page.codec != format::CODEC_RAW && checksum::hash(&decoded) != page.decoded_crc32)
        {
            return Err(format::corrupt(
                "decoded recovery page CRC or length mismatch",
            ));
        }
        parse_records(
            &decoded,
            &page,
            &mut next_seq,
            &mut visitor,
            &mut codec_usage,
        )?;
        pages += 1;
        decoded_total = decoded_total
            .checked_add(decoded_len as u64)
            .ok_or_else(|| format::limit("decoded byte count overflow"))?;
        max_decoded = max_decoded.max(decoded_len);
        max_encoded = max_encoded.max(encoded_len);
    }
    if next_seq - 1 != descriptor.last_commit_seq
        || raw_pages != descriptor.raw_pages
        || compressed_pages != descriptor.compressed_pages
    {
        return Err(format::corrupt(
            "recovery pack coverage or codec counts disagree",
        ));
    }
    let mut extra = [0; 1];
    if reader.read(&mut extra).map_err(format::io_error)? != 0 {
        return Err(format::corrupt("trailing recovery pack bytes"));
    }
    let (_, digest, bytes) = reader.finish();
    if bytes != descriptor.bytes || digest != descriptor.digest {
        return Err(format::corrupt("recovery pack file digest mismatch"));
    }
    debug_assert!(codec_usage.invariants_hold());
    Ok(PackInspection {
        descriptor: descriptor.clone(),
        decoded_bytes: decoded_total,
        maximum_decoded_page_bytes: max_decoded,
        maximum_encoded_page_bytes: max_encoded,
        codec_usage,
    })
}

pub(crate) fn validate_descriptor(d: &PackDescriptor, config: &RecoveryPackConfig) -> Result<()> {
    let empty = d.record_count == 0;
    if d.format_version != format::FORMAT_VERSION
        || files::parse_pack_name(&d.file_name).is_none()
        || d.bytes < format::FILE_HEADER_BYTES as u64
        || d.bytes > config.max_file_bytes
        || d.record_count > config.max_records
        || d.page_decoded_bytes < 4096
        || d.page_decoded_bytes > 1024 * 1024
        || d.raw_pages.checked_add(d.compressed_pages) != Some(d.page_count)
        || (d.compression == crate::PackCompression::Raw && d.compressed_pages != 0)
        || d.digest.algorithm != "blake3"
        || d.digest.value.len() != 64
        || !d
            .digest
            .value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || if empty {
            d.first_commit_seq != 0 || d.last_commit_seq != 0 || d.page_count != 0
        } else {
            d.first_commit_seq != 1 || d.last_commit_seq != d.record_count || d.page_count == 0
        }
    {
        return Err(format::corrupt("recovery pack descriptor is invalid"));
    }
    Ok(())
}

fn validate_page(
    page: &format::PageHeader,
    descriptor: &PackDescriptor,
    config: &RecoveryPackConfig,
    next_seq: u64,
) -> Result<()> {
    let encoded = page.encoded_bytes as usize;
    let decoded = page.decoded_bytes as usize;
    let dedicated_limit = config
        .max_record_bytes
        .checked_add(format::RECORD_HEADER_BYTES)
        .ok_or_else(|| format::limit("page limit overflow"))?;
    if page.records == 0
        || page.first_seq != next_seq
        || page.last_seq < page.first_seq
        || page.last_seq - page.first_seq + 1 != page.records as u64
        || decoded == 0
        || decoded > dedicated_limit
        || encoded == 0
        || encoded > decoded
        || (decoded > descriptor.page_decoded_bytes && page.records != 1)
        || (page.codec != format::CODEC_RAW
            && Some(page.codec) != descriptor_codec_id(descriptor.compression))
        || (page.codec != format::CODEC_RAW
            && decoded
                > encoded
                    .saturating_mul(config.max_expansion_ratio)
                    .max(descriptor.page_decoded_bytes))
    {
        return Err(format::corrupt(format!(
            "recovery pack page limits or coverage are invalid: codec={} encoded={} decoded={} records={} range={}..={} expected={next_seq} target={} dedicated_limit={dedicated_limit}",
            page.codec,
            encoded,
            decoded,
            page.records,
            page.first_seq,
            page.last_seq,
            descriptor.page_decoded_bytes
        )));
    }
    Ok(())
}

fn descriptor_codec(compression: crate::PackCompression) -> Option<PageCodecKey> {
    match compression {
        crate::PackCompression::Raw => None,
        crate::PackCompression::AdaptiveZstdLevel1 => Some(PageCodecKey::zstd_level1()),
        crate::PackCompression::AdaptiveLz4Fast => Some(PageCodecKey::lz4_fast()),
    }
}

fn descriptor_codec_id(compression: crate::PackCompression) -> Option<u16> {
    match compression {
        crate::PackCompression::Raw => None,
        crate::PackCompression::AdaptiveZstdLevel1 => Some(format::CODEC_ZSTD_LEVEL1),
        crate::PackCompression::AdaptiveLz4Fast => Some(format::CODEC_LZ4_FAST),
    }
}

fn page_codec(codec: u16) -> Result<PageCodecKey> {
    match codec {
        format::CODEC_ZSTD_LEVEL1 => Ok(PageCodecKey::zstd_level1()),
        format::CODEC_LZ4_FAST => Ok(PageCodecKey::lz4_fast()),
        _ => Err(format::corrupt("compressed recovery page codec is invalid")),
    }
}

fn parse_records(
    decoded: &[u8],
    page: &format::PageHeader,
    next_seq: &mut u64,
    visitor: &mut impl FnMut(u64, &[u8]) -> Result<()>,
    codec_usage: &mut RecoveryPackCodecUsage,
) -> Result<()> {
    let mut offset = 0usize;
    let mut records = 0u32;
    while offset < decoded.len() {
        let (seq, length, crc32) = format::record_header(&decoded[offset..])?;
        offset = offset
            .checked_add(format::RECORD_HEADER_BYTES)
            .ok_or_else(|| format::limit("record offset overflow"))?;
        let end = offset
            .checked_add(length)
            .ok_or_else(|| format::limit("record length overflow"))?;
        let payload = decoded
            .get(offset..end)
            .ok_or_else(|| format::corrupt("truncated recovery record payload"))?;
        codec_usage.record_crc_calls = codec_usage.record_crc_calls.saturating_add(1);
        codec_usage.record_crc_bytes = codec_usage
            .record_crc_bytes
            .saturating_add(to_u64(payload.len()));
        if seq != *next_seq || checksum::hash(payload) != crc32 {
            return Err(format::corrupt("recovery record sequence or CRC mismatch"));
        }
        visitor(seq, payload)?;
        *next_seq = next_seq
            .checked_add(1)
            .ok_or_else(|| format::limit("commit sequence exhausted"))?;
        records = records
            .checked_add(1)
            .ok_or_else(|| format::limit("record count overflow"))?;
        offset = end;
    }
    if records != page.records || next_seq.checked_sub(1) != Some(page.last_seq) {
        return Err(format::corrupt("recovery page record coverage mismatch"));
    }
    Ok(())
}

fn codec_error(error: StableError) -> StableError {
    if error.code == "PAGE_CODEC_MEMORY_LIMIT" {
        StableError {
            code: "RECOVERY_PACK_CODEC_MEMORY".into(),
            message: error.message,
            retryable: error.retryable,
        }
    } else {
        StableError::new("RECOVERY_PACK_CODEC", error.to_string())
    }
}

fn to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}
