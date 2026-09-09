//! Shared page validation for eager and deferred materialization.
use cognivium_common::{Result, StableError, checksum};

use crate::ColumnarLimits;

pub(crate) const PAGE_CODEC_RAW: u16 = 1;
pub(crate) const PAGE_CODEC_ZSTD: u16 = 2;
pub(crate) const PAGE_CODEC_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy)]
pub(crate) struct PageDescriptor {
    pub decoded_len: usize,
    pub codec_id: u16,
    pub codec_version: u16,
    pub encoded_crc32: u32,
    pub decoded_crc32: u32,
}

pub(crate) fn decode_checked(
    encoded: &[u8],
    page: PageDescriptor,
    limits: &ColumnarLimits,
    decompressor: &mut Option<zstd::bulk::Decompressor<'static>>,
) -> Result<Vec<u8>> {
    if checksum::hash(encoded) != page.encoded_crc32 {
        return Err(corrupt("v3 encoded payload page checksum is invalid"));
    }
    // Raw decoding preserves every byte. Both declarations must still agree.
    if page.codec_id == PAGE_CODEC_RAW && page.encoded_crc32 != page.decoded_crc32 {
        return Err(corrupt("v3 decoded payload page checksum is invalid"));
    }
    let decoded = decode_payload_page(
        encoded,
        page.decoded_len,
        page.codec_id,
        page.codec_version,
        limits,
        decompressor,
    )?;
    if page.codec_id != PAGE_CODEC_RAW && checksum::hash(&decoded) != page.decoded_crc32 {
        return Err(corrupt("v3 decoded payload page checksum is invalid"));
    }
    Ok(decoded)
}

// Byte decoding only. Callers reading storage use decode_checked, not this helper.
fn decode_payload_page(
    encoded: &[u8],
    decoded_len: usize,
    codec_id: u16,
    codec_version: u16,
    limits: &ColumnarLimits,
    decompressor: &mut Option<zstd::bulk::Decompressor<'static>>,
) -> Result<Vec<u8>> {
    if codec_version != PAGE_CODEC_VERSION {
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
        PAGE_CODEC_RAW if encoded.len() == decoded_len => encoded.to_vec(),
        PAGE_CODEC_RAW => return Err(corrupt("v3 raw payload page length is invalid")),
        PAGE_CODEC_ZSTD => {
            if decompressor.is_none() {
                *decompressor = Some(zstd::bulk::Decompressor::new().map_err(codec_error)?);
            }
            decompressor
                .as_mut()
                .expect("decompressor initialized above")
                .decompress(encoded, decoded_len)
                .map_err(codec_error)?
        }
        _ => {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "v3 payload page codec is unsupported",
            ));
        }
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

fn codec_error(error: std::io::Error) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", error.to_string())
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;
