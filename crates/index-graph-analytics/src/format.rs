use std::collections::BTreeMap;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_page_codec::{
    PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRegistry,
};
use serde::{Serialize, de::DeserializeOwned};

const MAGIC: &[u8; 8] = b"CGAPAGE1";
const VERSION: u16 = 1;
const FIXED_HEADER_BYTES: usize = 32;
const PAGE_HEADER_BYTES: usize = 16;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub(crate) struct FileChecksum {
    pub bytes: u64,
    pub crc32_iso_hdlc: u32,
    pub digest: Digest,
}

pub(crate) fn encode<T: Serialize>(
    value: &T,
    key: PageCodecKey,
    page_bytes: u32,
) -> Result<Vec<u8>> {
    let decoded = serde_json::to_vec(value).map_err(format_error)?;
    encode_bytes(&decoded, key, page_bytes)
}

pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8], maximum_bytes: u64) -> Result<T> {
    let decoded = decode_bytes(bytes, maximum_bytes)?;
    serde_json::from_slice(&decoded).map_err(format_error)
}

pub(crate) fn decoded_bytes(bytes: &[u8]) -> Result<u64> {
    if bytes.len() < FIXED_HEADER_BYTES || &bytes[..8] != MAGIC {
        return Err(corrupt("paged file header is invalid"));
    }
    let version = read_u16(bytes, 8)?;
    if version != VERSION {
        return Err(corrupt("paged file version is unsupported"));
    }
    read_u64(bytes, 24)
}

pub(crate) fn page_count(bytes: &[u8]) -> Result<u32> {
    decoded_bytes(bytes)?;
    read_u32(bytes, 20)
}

fn encode_bytes(decoded: &[u8], key: PageCodecKey, page_bytes: u32) -> Result<Vec<u8>> {
    let page_bytes = usize::try_from(page_bytes).map_err(|_| limit("page size overflow"))?;
    let page_count = decoded.len().div_ceil(page_bytes);
    let registry = Arc::new(PageCodecRegistry::with_builtins());
    let codec = registry.codec(key).cloned().ok_or_else(|| {
        StableError::new("GRAPH_ANALYTICS_CODEC", "configured codec is unavailable")
    })?;
    let mut pool = PageCodecEncoderPool::new(registry);
    let mut encoded_pages = Vec::with_capacity(page_count);
    let mut output_bytes = FIXED_HEADER_BYTES;
    for page in decoded.chunks(page_bytes) {
        let bound = codec.maximum_encoded_bytes(page.len())?;
        let encoded = pool.encode(key, page, page_bytes, bound)?;
        output_bytes = output_bytes
            .checked_add(PAGE_HEADER_BYTES)
            .and_then(|value| value.checked_add(encoded.len()))
            .ok_or_else(|| limit("paged output size overflow"))?;
        encoded_pages.push((page, encoded));
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(output_bytes)
        .map_err(|_| limit("paged output allocation failed"))?;
    output.extend_from_slice(MAGIC);
    output.extend_from_slice(&VERSION.to_le_bytes());
    output.extend_from_slice(&key.id.to_le_bytes());
    output.extend_from_slice(&key.version.to_le_bytes());
    output.extend_from_slice(&0_u16.to_le_bytes());
    output.extend_from_slice(&(page_bytes as u32).to_le_bytes());
    output.extend_from_slice(
        &u32::try_from(page_count)
            .map_err(|_| limit("page count exceeds u32"))?
            .to_le_bytes(),
    );
    output.extend_from_slice(
        &u64::try_from(decoded.len())
            .map_err(|_| limit("decoded byte count exceeds u64"))?
            .to_le_bytes(),
    );
    for (decoded_page, encoded_page) in encoded_pages {
        output.extend_from_slice(
            &u32::try_from(decoded_page.len())
                .map_err(|_| limit("decoded page exceeds u32"))?
                .to_le_bytes(),
        );
        output.extend_from_slice(
            &u32::try_from(encoded_page.len())
                .map_err(|_| limit("encoded page exceeds u32"))?
                .to_le_bytes(),
        );
        output.extend_from_slice(&checksum::hash(decoded_page).to_le_bytes());
        output.extend_from_slice(&checksum::hash(&encoded_page).to_le_bytes());
        output.extend_from_slice(&encoded_page);
    }
    Ok(output)
}

fn decode_bytes(bytes: &[u8], maximum_bytes: u64) -> Result<Vec<u8>> {
    let total = decoded_bytes(bytes)?;
    if total > maximum_bytes {
        return Err(limit("decoded file exceeds configured limit"));
    }
    let key = PageCodecKey::new(read_u16(bytes, 10)?, read_u16(bytes, 12)?);
    let page_bytes =
        usize::try_from(read_u32(bytes, 16)?).map_err(|_| corrupt("page size overflow"))?;
    let page_count =
        usize::try_from(read_u32(bytes, 20)?).map_err(|_| corrupt("page count overflow"))?;
    if !(16 * 1024..=1024 * 1024).contains(&page_bytes)
        || page_count
            != usize::try_from(total)
                .unwrap_or(usize::MAX)
                .div_ceil(page_bytes)
    {
        return Err(corrupt("paged file shape is invalid"));
    }
    let registry = Arc::new(PageCodecRegistry::with_builtins());
    let mut pool = PageCodecDecoderPool::new(registry);
    let total_usize = usize::try_from(total).map_err(|_| limit("decoded size overflow"))?;
    let mut decoded = Vec::new();
    decoded
        .try_reserve_exact(total_usize)
        .map_err(|_| limit("decoded allocation failed"))?;
    let mut cursor = FIXED_HEADER_BYTES;
    for _ in 0..page_count {
        let decoded_len = usize::try_from(read_u32(bytes, cursor)?)
            .map_err(|_| corrupt("decoded page size overflow"))?;
        let encoded_len = usize::try_from(read_u32(bytes, cursor + 4)?)
            .map_err(|_| corrupt("encoded page size overflow"))?;
        let decoded_crc = read_u32(bytes, cursor + 8)?;
        let encoded_crc = read_u32(bytes, cursor + 12)?;
        cursor = cursor
            .checked_add(PAGE_HEADER_BYTES)
            .ok_or_else(|| corrupt("page cursor overflow"))?;
        let end = cursor
            .checked_add(encoded_len)
            .ok_or_else(|| corrupt("page cursor overflow"))?;
        let encoded = bytes
            .get(cursor..end)
            .ok_or_else(|| corrupt("encoded page is truncated"))?;
        if decoded_len > page_bytes || checksum::hash(encoded) != encoded_crc {
            return Err(corrupt("encoded page checksum or size is invalid"));
        }
        let page = pool.decode(key, encoded, decoded_len, page_bytes, 1_024)?;
        if checksum::hash(&page) != decoded_crc {
            return Err(corrupt("decoded page checksum is invalid"));
        }
        decoded.extend_from_slice(&page);
        cursor = end;
    }
    if cursor != bytes.len() || decoded.len() != total_usize {
        return Err(corrupt("paged file length is invalid"));
    }
    Ok(decoded)
}

pub(crate) fn checksums<'a>(
    files: impl IntoIterator<Item = (&'a str, &'a Vec<u8>)>,
) -> Result<BTreeMap<String, FileChecksum>> {
    files
        .into_iter()
        .map(|(name, bytes)| {
            Ok((
                name.to_owned(),
                FileChecksum {
                    bytes: u64::try_from(bytes.len()).map_err(|_| limit("file size overflow"))?,
                    crc32_iso_hdlc: checksum::hash(bytes),
                    digest: Digest::blake3(bytes),
                },
            ))
        })
        .collect()
}

pub(crate) fn verify_checksums(
    files: &BTreeMap<String, Vec<u8>>,
    expected: &BTreeMap<String, FileChecksum>,
) -> Result<()> {
    for (name, checksum) in expected {
        let bytes = files
            .get(name)
            .ok_or_else(|| corrupt("checksum inventory references a missing file"))?;
        if checksum.bytes != u64::try_from(bytes.len()).unwrap_or(u64::MAX)
            || checksum.crc32_iso_hdlc != checksum::hash(bytes)
            || checksum.digest != Digest::blake3(bytes)
        {
            return Err(corrupt("artifact file checksum differs"));
        }
    }
    Ok(())
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    let value = bytes
        .get(offset..offset.saturating_add(2))
        .ok_or_else(|| corrupt("paged file is truncated"))?;
    Ok(u16::from_le_bytes([value[0], value[1]]))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    let value = bytes
        .get(offset..offset.saturating_add(4))
        .ok_or_else(|| corrupt("paged file is truncated"))?;
    Ok(u32::from_le_bytes([value[0], value[1], value[2], value[3]]))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    let value = bytes
        .get(offset..offset.saturating_add(8))
        .ok_or_else(|| corrupt("paged file is truncated"))?;
    Ok(u64::from_le_bytes([
        value[0], value[1], value[2], value[3], value[4], value[5], value[6], value[7],
    ]))
}

fn corrupt(message: &str) -> StableError {
    StableError::new("GRAPH_ANALYTICS_ARTIFACT_CORRUPT", message)
}

fn limit(message: &str) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

fn format_error(error: serde_json::Error) -> StableError {
    StableError::new("GRAPH_ANALYTICS_FORMAT", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_codecs_round_trip_multiple_pages_and_detect_damage() {
        let value = vec!["repeatable graph data"; 4_000];
        for key in [
            PageCodecKey::raw(),
            PageCodecKey::lz4_fast(),
            PageCodecKey::zstd_level1(),
        ] {
            let encoded = encode(&value, key, 16 * 1024).unwrap();
            let decoded: Vec<String> = decode(&encoded, 1_000_000).unwrap();
            assert_eq!(decoded, value);
            let mut damaged = encoded;
            let last = damaged.len() - 1;
            damaged[last] ^= 1;
            assert_eq!(
                decode::<Vec<String>>(&damaged, 1_000_000).unwrap_err().code,
                "GRAPH_ANALYTICS_ARTIFACT_CORRUPT"
            );
        }
    }
}
