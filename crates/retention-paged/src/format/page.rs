use cognivium_common::{Result, checksum};
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey};
use serde::{Deserialize, Serialize};

use super::bytes::{Reader, overwrite_u32, put_u16, put_u32, put_u64};
use super::{RetentionRecord, RetentionTable, corrupt, limit};

const HEADER_MAGIC: &[u8; 8] = b"CGRTPG01";
const FOOTER_MAGIC: &[u8; 8] = b"CGRTPGF1";
const PAGE_MAJOR: u16 = 1;
const PAGE_MINOR: u16 = 0;
const HEADER_BYTES: usize = 96;
const FOOTER_BYTES: usize = 64;
const HEADER_CRC_OFFSET: usize = 64;
const HEADER_RESERVED_BYTES: usize = 28;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageLimits {
    pub maximum_records: usize,
    pub maximum_decoded_bytes: usize,
    pub maximum_encoded_bytes: usize,
    pub maximum_expansion_ratio: usize,
}

impl Default for PageLimits {
    fn default() -> Self {
        Self {
            maximum_records: 8_192,
            maximum_decoded_bytes: 128 * 1_024,
            maximum_encoded_bytes: 256 * 1_024,
            maximum_expansion_ratio: 256,
        }
    }
}

impl PageLimits {
    pub(super) fn maximum_wire_bytes(self) -> u64 {
        (HEADER_BYTES + FOOTER_BYTES) as u64 + self.maximum_encoded_bytes as u64
    }

    pub(crate) fn validate(self) -> Result<()> {
        if self.maximum_records == 0
            || self.maximum_decoded_bytes == 0
            || self.maximum_encoded_bytes == 0
            || self.maximum_expansion_ratio == 0
            || self.maximum_decoded_bytes > u32::MAX as usize
            || self.maximum_encoded_bytes > u32::MAX as usize
        {
            return Err(limit("retention page limits are invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedPage {
    pub table: RetentionTable,
    pub ordinal: u64,
    pub codec: PageCodecKey,
    pub records: Vec<RetentionRecord>,
}

pub fn encode_page(
    table: RetentionTable,
    ordinal: u64,
    records: &[RetentionRecord],
    codec: PageCodecKey,
    limits: PageLimits,
    codecs: &mut PageCodecEncoderPool,
) -> Result<Vec<u8>> {
    limits.validate()?;
    if ordinal == 0 || records.is_empty() || records.len() > limits.maximum_records {
        return Err(limit("retention page ordinal or record count is invalid"));
    }
    let mut decoded = Vec::new();
    let mut previous_key: Option<Vec<u8>> = None;
    let mut first_key = (0_u32, 0_u32);
    let mut last_key = (0_u32, 0_u32);
    for (index, record) in records.iter().enumerate() {
        if record.table() != table {
            return Err(corrupt("retention page mixes table kinds"));
        }
        let key = record.encode_key()?;
        if previous_key.as_ref().is_some_and(|value| key <= *value) {
            return Err(corrupt(
                "retention page keys are duplicated or out of order",
            ));
        }
        let value = record.encode_value()?;
        let record_bytes = 8_usize
            .checked_add(key.len())
            .and_then(|bytes| bytes.checked_add(value.len()))
            .ok_or_else(|| limit("retention page record length overflow"))?;
        let next = decoded
            .len()
            .checked_add(record_bytes)
            .ok_or_else(|| limit("retention decoded page length overflow"))?;
        if next > limits.maximum_decoded_bytes {
            return Err(limit("retention decoded page exceeds its hard limit"));
        }
        put_u32(&mut decoded, to_u32(key.len(), "key length")?);
        put_u32(&mut decoded, to_u32(value.len(), "value length")?);
        let key_offset = to_u32(decoded.len(), "key offset")?;
        decoded.extend_from_slice(&key);
        decoded.extend_from_slice(&value);
        let locator = (key_offset, to_u32(key.len(), "key length")?);
        if index == 0 {
            first_key = locator;
        }
        last_key = locator;
        previous_key = Some(key);
    }

    let encoded = codecs.encode(
        codec,
        &decoded,
        limits.maximum_decoded_bytes,
        limits.maximum_encoded_bytes,
    )?;
    if encoded.is_empty() || encoded.len() > limits.maximum_encoded_bytes {
        return Err(limit("retention encoded page length is invalid"));
    }
    let mut header = Vec::with_capacity(HEADER_BYTES);
    header.extend_from_slice(HEADER_MAGIC);
    put_u16(&mut header, PAGE_MAJOR);
    put_u16(&mut header, PAGE_MINOR);
    header.push(table as u8);
    header.extend_from_slice(&[0; 3]);
    put_u64(&mut header, ordinal);
    put_u32(&mut header, to_u32(records.len(), "record count")?);
    put_u16(&mut header, codec.id);
    put_u16(&mut header, codec.version);
    put_u32(&mut header, to_u32(decoded.len(), "decoded length")?);
    put_u32(&mut header, to_u32(encoded.len(), "encoded length")?);
    put_u32(&mut header, first_key.0);
    put_u32(&mut header, first_key.1);
    put_u32(&mut header, last_key.0);
    put_u32(&mut header, last_key.1);
    put_u32(&mut header, checksum::hash(&decoded));
    put_u32(&mut header, checksum::hash(&encoded));
    put_u32(&mut header, 0);
    header.extend_from_slice(&[0; HEADER_RESERVED_BYTES]);
    if header.len() != HEADER_BYTES {
        return Err(corrupt("retention page header width is inconsistent"));
    }
    let header_crc = checksum::hash(&header);
    overwrite_u32(&mut header, HEADER_CRC_OFFSET, header_crc)?;

    let total_bytes = HEADER_BYTES
        .checked_add(encoded.len())
        .and_then(|bytes| bytes.checked_add(FOOTER_BYTES))
        .ok_or_else(|| limit("retention page total length overflow"))?;
    let mut digest_input = header.clone();
    overwrite_u32(&mut digest_input, HEADER_CRC_OFFSET, 0)?;
    digest_input.extend_from_slice(&encoded);
    let digest = blake3::hash(&digest_input);
    let mut output = Vec::new();
    output
        .try_reserve_exact(total_bytes)
        .map_err(|_| limit("retention encoded page allocation failed"))?;
    output.extend_from_slice(&header);
    output.extend_from_slice(&encoded);
    output.extend_from_slice(FOOTER_MAGIC);
    put_u64(&mut output, ordinal);
    put_u64(&mut output, to_u64(total_bytes, "page total bytes")?);
    output.extend_from_slice(digest.as_bytes());
    output.extend_from_slice(&[0; 8]);
    if output.len() != total_bytes {
        return Err(corrupt("retention page width disagrees with its plan"));
    }
    Ok(output)
}

pub(crate) fn record_wire_bytes(record: &RetentionRecord) -> Result<usize> {
    let key = record.encode_key()?;
    let value = record.encode_value()?;
    8_usize
        .checked_add(key.len())
        .and_then(|bytes| bytes.checked_add(value.len()))
        .ok_or_else(|| limit("retention page record length overflow"))
}

pub fn decode_page(
    bytes: &[u8],
    expected_table: RetentionTable,
    expected_ordinal: u64,
    limits: PageLimits,
    codecs: &mut PageCodecDecoderPool,
) -> Result<DecodedPage> {
    limits.validate()?;
    if bytes.len() < HEADER_BYTES + FOOTER_BYTES {
        return Err(corrupt("retention page is truncated"));
    }
    let header = &bytes[..HEADER_BYTES];
    let mut reader = Reader::new(header);
    if reader.take(8)? != HEADER_MAGIC || reader.u16()? != PAGE_MAJOR || reader.u16()? != PAGE_MINOR
    {
        return Err(corrupt("retention page header identity is invalid"));
    }
    let table = RetentionTable::decode(reader.u8()?)?;
    if reader.take(3)? != [0; 3] {
        return Err(corrupt("retention page header flags are non-zero"));
    }
    let ordinal = reader.u64()?;
    let record_count = usize::try_from(reader.u32()?)
        .map_err(|_| corrupt("record count does not fit the platform"))?;
    let codec = PageCodecKey::new(reader.u16()?, reader.u16()?);
    let decoded_bytes = usize::try_from(reader.u32()?)
        .map_err(|_| corrupt("decoded length does not fit the platform"))?;
    let encoded_bytes = usize::try_from(reader.u32()?)
        .map_err(|_| corrupt("encoded length does not fit the platform"))?;
    let first_key = (reader.u32()?, reader.u32()?);
    let last_key = (reader.u32()?, reader.u32()?);
    let decoded_crc = reader.u32()?;
    let encoded_crc = reader.u32()?;
    let header_crc = reader.u32()?;
    if reader.take(HEADER_RESERVED_BYTES)? != [0; HEADER_RESERVED_BYTES] {
        return Err(corrupt("retention page header reserved bytes are non-zero"));
    }
    reader.finish()?;
    if table != expected_table
        || ordinal == 0
        || ordinal != expected_ordinal
        || record_count == 0
        || record_count > limits.maximum_records
        || decoded_bytes == 0
        || decoded_bytes > limits.maximum_decoded_bytes
        || encoded_bytes == 0
        || encoded_bytes > limits.maximum_encoded_bytes
    {
        return Err(corrupt("retention page header contract is invalid"));
    }
    let total = HEADER_BYTES
        .checked_add(encoded_bytes)
        .and_then(|value| value.checked_add(FOOTER_BYTES))
        .ok_or_else(|| corrupt("retention page total length overflow"))?;
    if total != bytes.len() {
        return Err(corrupt("retention page physical length is inconsistent"));
    }
    let mut canonical_header = header.to_vec();
    overwrite_u32(&mut canonical_header, HEADER_CRC_OFFSET, 0)?;
    if checksum::hash(&canonical_header) != header_crc {
        return Err(corrupt("retention page header CRC mismatch"));
    }
    let encoded = &bytes[HEADER_BYTES..HEADER_BYTES + encoded_bytes];
    if checksum::hash(encoded) != encoded_crc {
        return Err(corrupt("retention page encoded CRC mismatch"));
    }
    let footer = &bytes[HEADER_BYTES + encoded_bytes..];
    let mut footer_reader = Reader::new(footer);
    if footer_reader.take(8)? != FOOTER_MAGIC
        || footer_reader.u64()? != ordinal
        || footer_reader.u64()? != to_u64(total, "page total bytes")?
    {
        return Err(corrupt("retention page footer identity is invalid"));
    }
    let stored_digest = footer_reader.take(32)?;
    if footer_reader.take(8)? != [0; 8] {
        return Err(corrupt("retention page footer reserved bytes are non-zero"));
    }
    footer_reader.finish()?;
    let mut digest_input = canonical_header;
    digest_input.extend_from_slice(encoded);
    if blake3::hash(&digest_input).as_bytes() != stored_digest {
        return Err(corrupt("retention page digest mismatch"));
    }

    let decoded = codecs.decode(
        codec,
        encoded,
        decoded_bytes,
        limits.maximum_decoded_bytes,
        limits.maximum_expansion_ratio,
    )?;
    if checksum::hash(&decoded) != decoded_crc {
        return Err(corrupt("retention page decoded CRC mismatch"));
    }
    let records = decode_records(table, &decoded, record_count)?;
    let first = records
        .first()
        .ok_or_else(|| corrupt("retention page has no first record"))?
        .encode_key()?;
    let last = records
        .last()
        .ok_or_else(|| corrupt("retention page has no last record"))?
        .encode_key()?;
    verify_key_locator(&decoded, first_key, &first)?;
    verify_key_locator(&decoded, last_key, &last)?;
    Ok(DecodedPage {
        table,
        ordinal,
        codec,
        records,
    })
}

fn decode_records(
    table: RetentionTable,
    decoded: &[u8],
    record_count: usize,
) -> Result<Vec<RetentionRecord>> {
    let mut reader = Reader::new(decoded);
    let mut records = Vec::new();
    records
        .try_reserve_exact(record_count)
        .map_err(|_| limit("retention record directory allocation failed"))?;
    let mut previous: Option<Vec<u8>> = None;
    for _ in 0..record_count {
        let key_bytes = usize::try_from(reader.u32()?)
            .map_err(|_| corrupt("key length does not fit the platform"))?;
        let value_bytes = usize::try_from(reader.u32()?)
            .map_err(|_| corrupt("value length does not fit the platform"))?;
        let key = reader.take(key_bytes)?;
        let value = reader.take(value_bytes)?;
        if previous.as_ref().is_some_and(|item| key <= item) {
            return Err(corrupt(
                "retention decoded keys are duplicated or out of order",
            ));
        }
        records.push(RetentionRecord::decode(table, key, value)?);
        previous = Some(key.to_vec());
    }
    reader.finish()?;
    Ok(records)
}

fn verify_key_locator(decoded: &[u8], locator: (u32, u32), expected: &[u8]) -> Result<()> {
    let start = usize::try_from(locator.0).map_err(|_| corrupt("key offset overflow"))?;
    let length = usize::try_from(locator.1).map_err(|_| corrupt("key length overflow"))?;
    let end = start
        .checked_add(length)
        .ok_or_else(|| corrupt("key locator overflow"))?;
    if decoded.get(start..end) != Some(expected) {
        return Err(corrupt("retention page key locator mismatch"));
    }
    Ok(())
}

fn to_u32(value: usize, field: &'static str) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit(format!("retention {field} exceeds u32")))
}

fn to_u64(value: usize, field: &'static str) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit(format!("retention {field} exceeds u64")))
}
