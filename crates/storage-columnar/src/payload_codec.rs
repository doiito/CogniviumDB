//! Shared page validation for eager and deferred materialization.
use std::borrow::Cow;

use cognivium_common::{Result, StableError, checksum};
use cognivium_page_codec::{BUILTIN_CODEC_VERSION, CODEC_RAW, PageCodecDecoderPool, PageCodecKey};
#[cfg(test)]
use cognivium_page_codec::{CODEC_LZ4_FAST, CODEC_ZSTD_LEVEL1};

use crate::ColumnarLimits;
use crate::codec_usage::{PayloadCodecUsage, to_u64 as usage_u64};

pub(crate) const PAGE_CODEC_RAW: u16 = CODEC_RAW;
#[cfg(test)]
pub(crate) const PAGE_CODEC_ZSTD: u16 = CODEC_ZSTD_LEVEL1;
#[cfg(test)]
pub(crate) const PAGE_CODEC_LZ4: u16 = CODEC_LZ4_FAST;
pub(crate) const PAGE_CODEC_VERSION: u16 = BUILTIN_CODEC_VERSION;

#[derive(Debug, Clone, Copy)]
pub(crate) struct PageDescriptor {
    pub decoded_len: usize,
    pub codec_id: u16,
    pub codec_version: u16,
    pub encoded_crc32: u32,
    pub decoded_crc32: u32,
}

/// Raw pages can be appended directly from the validated source. The returned
/// slice cannot outlive that source. Decompressed pages own their output.
pub(crate) fn decode_checked_accounted<'a>(
    encoded: &'a [u8],
    page: PageDescriptor,
    limits: &ColumnarLimits,
    decoders: &mut PageCodecDecoderPool,
    usage: &mut PayloadCodecUsage,
) -> Result<Cow<'a, [u8]>> {
    if page.codec_id == PAGE_CODEC_RAW {
        usage.raw_pages = usage.raw_pages.saturating_add(1);
    } else {
        usage.compressed_pages = usage.compressed_pages.saturating_add(1);
    }
    usage.encoded_crc_calls = usage.encoded_crc_calls.saturating_add(1);
    usage.encoded_crc_bytes = usage
        .encoded_crc_bytes
        .saturating_add(usage_u64(encoded.len()));
    if checksum::hash(encoded) != page.encoded_crc32 {
        return recorded_error(
            usage,
            corrupt("v3 encoded payload page checksum is invalid"),
        );
    }
    // Raw decoding preserves every byte. Both declarations must still agree.
    if page.codec_id == PAGE_CODEC_RAW && page.encoded_crc32 != page.decoded_crc32 {
        return recorded_error(
            usage,
            corrupt("v3 decoded payload page checksum is invalid"),
        );
    }
    let before = decoders.usage();
    let decoded = decode_payload_page(
        encoded,
        page.decoded_len,
        page.codec_id,
        page.codec_version,
        limits,
        decoders,
    );
    usage
        .codec_decode
        .saturating_merge(decoders.usage().saturating_difference(before));
    let decoded = match decoded {
        Ok(decoded) => decoded,
        Err(error) => return recorded_error(usage, error),
    };
    if page.codec_id != PAGE_CODEC_RAW {
        usage.decoded_crc_calls = usage.decoded_crc_calls.saturating_add(1);
        usage.decoded_crc_bytes = usage
            .decoded_crc_bytes
            .saturating_add(usage_u64(decoded.len()));
        if checksum::hash(&decoded) != page.decoded_crc32 {
            return recorded_error(
                usage,
                corrupt("v3 decoded payload page checksum is invalid"),
            );
        }
    }
    debug_assert!(usage.invariants_hold());
    Ok(decoded)
}

#[cfg(test)]
pub(crate) fn decode_checked(
    encoded: &[u8],
    page: PageDescriptor,
    limits: &ColumnarLimits,
    decoders: &mut PageCodecDecoderPool,
) -> Result<Vec<u8>> {
    decode_checked_accounted(
        encoded,
        page,
        limits,
        decoders,
        &mut PayloadCodecUsage::default(),
    )
    .map(Cow::into_owned)
}

// Storage callers use decode_checked_accounted for checksum validation.
fn decode_payload_page<'a>(
    encoded: &'a [u8],
    decoded_len: usize,
    codec_id: u16,
    codec_version: u16,
    limits: &ColumnarLimits,
    decoders: &mut PageCodecDecoderPool,
) -> Result<Cow<'a, [u8]>> {
    if codec_id == PAGE_CODEC_RAW && codec_version != PAGE_CODEC_VERSION {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "v3 payload page codec version is unsupported",
        ));
    }
    if decoded_len == 0
        || decoded_len > limits.payload_page_bytes
        || decoded_len
            > encoded
                .len()
                .saturating_mul(limits.max_page_expansion_ratio)
    {
        return Err(limit("v3 payload page expansion exceeds configured limits"));
    }
    let decoded = match codec_id {
        PAGE_CODEC_RAW if encoded.len() == decoded_len => Cow::Borrowed(encoded),
        PAGE_CODEC_RAW => return Err(corrupt("v3 raw payload page length is invalid")),
        _ => Cow::Owned(
            decoders
                .decode(
                    PageCodecKey::new(codec_id, codec_version),
                    encoded,
                    decoded_len,
                    limits.payload_page_bytes,
                    limits.max_page_expansion_ratio,
                )
                .map_err(codec_error)?,
        ),
    };
    if decoded.len() != decoded_len {
        return Err(corrupt("v3 decoded payload page length is invalid"));
    }
    Ok(decoded)
}

fn corrupt(message: &str) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}

fn limit(message: &str) -> StableError {
    StableError::new("COLUMNAR_LIMIT", message)
}

fn codec_error(error: StableError) -> StableError {
    match error.code.as_str() {
        "PAGE_CODEC_UNAVAILABLE" => StableError::new("INCOMPATIBLE_FORMAT", error.message),
        "PAGE_CODEC_LIMIT" => limit(&error.message),
        "PAGE_CODEC_MEMORY_LIMIT" => StableError {
            code: "COLUMNAR_CODEC_MEMORY".into(),
            message: error.message,
            retryable: error.retryable,
        },
        "PAGE_CODEC_MEMORY_CONTRACT" => StableError::new("COLUMNAR_CODEC_CONTRACT", error.message),
        _ => corrupt(&error.message),
    }
}

fn recorded_error<T>(usage: &mut PayloadCodecUsage, error: StableError) -> Result<T> {
    usage.errors = usage.errors.saturating_add(1);
    Err(error)
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;
