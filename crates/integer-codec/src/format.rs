use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
use serde::Serialize;

use crate::portable::{bit_width, decoded_crc, pack, required_bytes, unpack};
use crate::registry::{IntegerCodec, IntegerCodecKey};

const MAGIC: &[u8; 8] = b"CVIBPC01";
const FOOTER_MAGIC: &[u8; 8] = b"CVIBPF01";
const VERSION: u16 = 1;
const HEADER_BYTES: usize = 80;
const ENTRY_BYTES: usize = 40;
const FOOTER_BYTES: usize = 44;
const BLOCK_VALUES: usize = 128;
const BLOCK_RAW: u8 = 0;
const BLOCK_FOR: u8 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntegerCodecLimits {
    pub max_values: usize,
    pub max_blocks: usize,
    pub max_encoded_bytes: usize,
}

impl Default for IntegerCodecLimits {
    fn default() -> Self {
        Self {
            max_values: 65_536,
            max_blocks: 512,
            max_encoded_bytes: 2 * 1024 * 1024,
        }
    }
}

impl IntegerCodecLimits {
    fn validate(&self) -> Result<()> {
        if self.max_values == 0
            || self.max_blocks == 0
            || self.max_encoded_bytes < HEADER_BYTES + FOOTER_BYTES
        {
            return Err(limit("integer codec limits are invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct IntegerCodecReceipt {
    pub values: u64,
    pub raw_bytes: u64,
    pub encoded_bytes: u64,
    pub raw_blocks: u64,
    pub for_blocks: u64,
    pub requested_blocks: u64,
    pub decoded_blocks: u64,
    pub encoded_crc_calls: u64,
    pub encoded_crc_bytes: u64,
    pub decoded_crc_calls: u64,
    pub decoded_crc_bytes: u64,
    pub bit_width_histogram: Vec<u64>,
}

impl IntegerCodecReceipt {
    fn new(values: usize, encoded_bytes: usize) -> Result<Self> {
        Ok(Self {
            values: to_u64(values)?,
            raw_bytes: to_u64(
                values
                    .checked_mul(8)
                    .ok_or_else(|| limit("integer raw byte count overflow"))?,
            )?,
            encoded_bytes: to_u64(encoded_bytes)?,
            bit_width_histogram: vec![0; 65],
            ..Self::default()
        })
    }

    fn record_block(&mut self, entry: BlockEntry, decoded: bool) {
        match entry.encoding {
            BLOCK_RAW => self.raw_blocks = self.raw_blocks.saturating_add(1),
            BLOCK_FOR => self.for_blocks = self.for_blocks.saturating_add(1),
            _ => {}
        }
        if let Some(slot) = self.bit_width_histogram.get_mut(entry.width as usize) {
            *slot = slot.saturating_add(1);
        }
        if decoded {
            self.requested_blocks = self.requested_blocks.saturating_add(1);
            self.decoded_blocks = self.decoded_blocks.saturating_add(1);
            self.encoded_crc_calls = self.encoded_crc_calls.saturating_add(1);
            self.encoded_crc_bytes = self.encoded_crc_bytes.saturating_add(entry.length as u64);
            self.decoded_crc_calls = self.decoded_crc_calls.saturating_add(1);
            self.decoded_crc_bytes = self
                .decoded_crc_bytes
                .saturating_add(u64::from(entry.count) * 8);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedIntegerColumn {
    pub bytes: Vec<u8>,
    pub receipt: IntegerCodecReceipt,
}

#[derive(Debug, Clone, Copy)]
struct BlockEntry {
    count: u16,
    width: u8,
    encoding: u8,
    base: u64,
    offset: u64,
    length: u32,
    encoded_crc: u32,
    decoded_crc: u32,
}

#[derive(Debug)]
struct Parsed<'a> {
    values: usize,
    entries: Vec<BlockEntry>,
    data: &'a [u8],
}

#[derive(Debug)]
pub(crate) struct ForBitpackCodec;

impl IntegerCodec for ForBitpackCodec {
    fn key(&self) -> IntegerCodecKey {
        IntegerCodecKey::for_bitpack()
    }

    fn name(&self) -> &'static str {
        "for_bitpack"
    }

    fn maximum_encoded_bytes(&self, values: usize) -> Result<usize> {
        let blocks = values.div_ceil(BLOCK_VALUES);
        HEADER_BYTES
            .checked_add(
                blocks
                    .checked_mul(ENTRY_BYTES)
                    .ok_or_else(|| limit("integer directory bound overflow"))?,
            )
            .and_then(|size| size.checked_add(values.checked_mul(8)?))
            .and_then(|size| size.checked_add(FOOTER_BYTES))
            .ok_or_else(|| limit("integer encoded bound overflow"))
    }

    fn encode(&self, values: &[u64], limits: &IntegerCodecLimits) -> Result<EncodedIntegerColumn> {
        encode_integer_column(values, limits)
    }

    fn decode(
        &self,
        bytes: &[u8],
        limits: &IntegerCodecLimits,
    ) -> Result<(Vec<u64>, IntegerCodecReceipt)> {
        decode_integer_column(bytes, limits)
    }
}

pub fn encode_integer_column(
    values: &[u64],
    limits: &IntegerCodecLimits,
) -> Result<EncodedIntegerColumn> {
    limits.validate()?;
    let blocks = values.len().div_ceil(BLOCK_VALUES);
    if values.len() > limits.max_values || blocks > limits.max_blocks {
        return Err(limit("integer value or block count exceeds its hard limit"));
    }
    let directory_bytes = blocks
        .checked_mul(ENTRY_BYTES)
        .ok_or_else(|| limit("integer directory length overflow"))?;
    let bound = ForBitpackCodec.maximum_encoded_bytes(values.len())?;
    if bound > limits.max_encoded_bytes {
        return Err(limit(
            "integer maximum encoded bytes exceed their hard limit",
        ));
    }
    let mut data = Vec::new();
    data.try_reserve_exact(values.len().saturating_mul(8))
        .map_err(|_| limit("integer data allocation failed"))?;
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(blocks)
        .map_err(|_| limit("integer directory allocation failed"))?;
    for chunk in values.chunks(BLOCK_VALUES) {
        let base = chunk.iter().copied().min().unwrap_or(0);
        let residuals = chunk.iter().map(|value| value - base).collect::<Vec<_>>();
        let width = bit_width(residuals.iter().copied().max().unwrap_or(0));
        let packed_bytes = required_bytes(chunk.len(), width)?;
        let raw_bytes = chunk
            .len()
            .checked_mul(8)
            .ok_or_else(|| limit("integer raw block length overflow"))?;
        let offset = to_u64(data.len())?;
        let (encoding, stored_width, stored_base) = if packed_bytes < raw_bytes {
            pack(&residuals, width, &mut data)?;
            (BLOCK_FOR, width, base)
        } else {
            for value in chunk {
                data.extend_from_slice(&value.to_le_bytes());
            }
            (BLOCK_RAW, 64, 0)
        };
        let payload = &data[to_usize(offset)?..];
        entries.push(BlockEntry {
            count: u16::try_from(chunk.len())
                .map_err(|_| limit("integer block value count exceeds u16"))?,
            width: stored_width,
            encoding,
            base: stored_base,
            offset,
            length: u32::try_from(payload.len())
                .map_err(|_| limit("integer block payload exceeds u32"))?,
            encoded_crc: cognivium_common::checksum::hash(payload),
            decoded_crc: decoded_crc(chunk),
        });
    }
    let body_end = HEADER_BYTES
        .checked_add(directory_bytes)
        .and_then(|size| size.checked_add(data.len()))
        .ok_or_else(|| limit("integer body length overflow"))?;
    let total = body_end
        .checked_add(FOOTER_BYTES)
        .filter(|size| *size <= limits.max_encoded_bytes)
        .ok_or_else(|| limit("integer encoded bytes exceed their hard limit"))?;
    let mut bytes = vec![0_u8; HEADER_BYTES];
    bytes
        .try_reserve_exact(total - HEADER_BYTES)
        .map_err(|_| limit("integer container allocation failed"))?;
    bytes[..8].copy_from_slice(MAGIC);
    put_u16(&mut bytes, 8, VERSION);
    put_u16(&mut bytes, 12, IntegerCodecKey::for_bitpack().id);
    put_u16(&mut bytes, 14, IntegerCodecKey::for_bitpack().version);
    put_u64(&mut bytes, 16, to_u64(values.len())?);
    put_u32(&mut bytes, 24, to_u32(blocks)?);
    put_u16(&mut bytes, 28, ENTRY_BYTES as u16);
    put_u64(&mut bytes, 32, to_u64(directory_bytes)?);
    put_u64(&mut bytes, 40, to_u64(data.len())?);
    put_u64(&mut bytes, 48, to_u64(values.len().saturating_mul(8))?);
    let header_crc = cognivium_common::checksum::hash(&bytes[..56]);
    put_u32(&mut bytes, 56, header_crc);
    for entry in &entries {
        let mut encoded = [0_u8; ENTRY_BYTES];
        put_u16(&mut encoded, 0, entry.count);
        encoded[2] = entry.width;
        encoded[3] = entry.encoding;
        put_u64(&mut encoded, 4, entry.base);
        put_u64(&mut encoded, 12, entry.offset);
        put_u32(&mut encoded, 20, entry.length);
        put_u32(&mut encoded, 24, entry.encoded_crc);
        put_u32(&mut encoded, 28, entry.decoded_crc);
        bytes.extend_from_slice(&encoded);
    }
    bytes.extend_from_slice(&data);
    let digest = blake3::hash(&bytes);
    bytes.extend_from_slice(FOOTER_MAGIC);
    bytes.extend_from_slice(digest.as_bytes());
    let footer_crc = cognivium_common::checksum::hash(&bytes[body_end..body_end + 40]);
    bytes.extend_from_slice(&footer_crc.to_le_bytes());
    let mut receipt = IntegerCodecReceipt::new(values.len(), bytes.len())?;
    for entry in entries {
        receipt.record_block(entry, true);
    }
    Ok(EncodedIntegerColumn { bytes, receipt })
}

pub fn decode_integer_column(
    bytes: &[u8],
    limits: &IntegerCodecLimits,
) -> Result<(Vec<u64>, IntegerCodecReceipt)> {
    let parsed = parse(bytes, limits, true)?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(parsed.values)
        .map_err(|_| limit("integer decoded output allocation failed"))?;
    let mut receipt = IntegerCodecReceipt::new(parsed.values, bytes.len())?;
    for entry in parsed.entries {
        let decoded = decode_block(parsed.data, entry)?;
        output.extend_from_slice(&decoded);
        receipt.record_block(entry, true);
    }
    if output.len() != parsed.values {
        return Err(corrupt(
            "integer blocks do not cover the declared value count",
        ));
    }
    Ok((output, receipt))
}

pub fn decode_integer_selection(
    bytes: &[u8],
    ordinals: &[usize],
    limits: &IntegerCodecLimits,
) -> Result<(Vec<u64>, IntegerCodecReceipt)> {
    let parsed = parse(bytes, limits, false)?;
    if ordinals.len() > limits.max_values || ordinals.iter().any(|value| *value >= parsed.values) {
        return Err(limit("integer selection exceeds its bound or value domain"));
    }
    let mut blocks = BTreeMap::<usize, Vec<u64>>::new();
    for ordinal in ordinals {
        let block = ordinal / BLOCK_VALUES;
        if let std::collections::btree_map::Entry::Vacant(entry) = blocks.entry(block) {
            entry.insert(decode_block(parsed.data, parsed.entries[block])?);
        }
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(ordinals.len())
        .map_err(|_| limit("integer selection allocation failed"))?;
    for ordinal in ordinals {
        output.push(blocks[&(ordinal / BLOCK_VALUES)][ordinal % BLOCK_VALUES]);
    }
    let mut receipt = IntegerCodecReceipt::new(parsed.values, bytes.len())?;
    for (index, entry) in parsed.entries.iter().copied().enumerate() {
        receipt.record_block(entry, blocks.contains_key(&index));
    }
    Ok((output, receipt))
}

pub fn verify_integer_column(
    bytes: &[u8],
    limits: &IntegerCodecLimits,
) -> Result<IntegerCodecReceipt> {
    decode_integer_column(bytes, limits).map(|(_, receipt)| receipt)
}

fn parse<'a>(
    bytes: &'a [u8],
    limits: &IntegerCodecLimits,
    full_digest: bool,
) -> Result<Parsed<'a>> {
    limits.validate()?;
    if bytes.len() < HEADER_BYTES + FOOTER_BYTES || bytes.len() > limits.max_encoded_bytes {
        return Err(corrupt("integer container length is invalid"));
    }
    let header = &bytes[..HEADER_BYTES];
    if &header[..8] != MAGIC
        || read_u16(header, 8)? != VERSION
        || read_u16(header, 10)? != 0
        || read_u16(header, 12)? != IntegerCodecKey::for_bitpack().id
        || read_u16(header, 14)? != IntegerCodecKey::for_bitpack().version
        || read_u16(header, 28)? as usize != ENTRY_BYTES
        || read_u16(header, 30)? != 0
        || read_u32(header, 56)? != cognivium_common::checksum::hash(&header[..56])
        || header[60..].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("integer container header is invalid"));
    }
    let values = to_usize(read_u64(header, 16)?)?;
    let blocks = to_usize(read_u32(header, 24)?.into())?;
    let directory_bytes = to_usize(read_u64(header, 32)?)?;
    let data_bytes = to_usize(read_u64(header, 40)?)?;
    if values > limits.max_values
        || blocks > limits.max_blocks
        || blocks != values.div_ceil(BLOCK_VALUES)
        || directory_bytes != blocks.saturating_mul(ENTRY_BYTES)
        || read_u64(header, 48)? != to_u64(values.saturating_mul(8))?
    {
        return Err(corrupt("integer container declared shape is invalid"));
    }
    let data_start = HEADER_BYTES
        .checked_add(directory_bytes)
        .ok_or_else(|| corrupt("integer directory range overflow"))?;
    let body_end = data_start
        .checked_add(data_bytes)
        .filter(|end| end.checked_add(FOOTER_BYTES) == Some(bytes.len()))
        .ok_or_else(|| corrupt("integer sections do not cover the container"))?;
    let footer = &bytes[body_end..];
    if &footer[..8] != FOOTER_MAGIC
        || cognivium_common::checksum::hash(&footer[..40]) != read_u32(footer, 40)?
        || full_digest && blake3::hash(&bytes[..body_end]).as_bytes() != &footer[8..40]
    {
        return Err(corrupt("integer container footer or digest is invalid"));
    }
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(blocks)
        .map_err(|_| limit("integer directory allocation failed"))?;
    let mut next_offset = 0_u64;
    let mut covered_values = 0usize;
    for index in 0..blocks {
        let raw =
            &bytes[HEADER_BYTES + index * ENTRY_BYTES..HEADER_BYTES + (index + 1) * ENTRY_BYTES];
        let entry = BlockEntry {
            count: read_u16(raw, 0)?,
            width: raw[2],
            encoding: raw[3],
            base: read_u64(raw, 4)?,
            offset: read_u64(raw, 12)?,
            length: read_u32(raw, 20)?,
            encoded_crc: read_u32(raw, 24)?,
            decoded_crc: read_u32(raw, 28)?,
        };
        if raw[32..].iter().any(|byte| *byte != 0)
            || entry.count == 0
            || usize::from(entry.count) > BLOCK_VALUES
            || (index + 1 != blocks && usize::from(entry.count) != BLOCK_VALUES)
            || entry.offset != next_offset
        {
            return Err(corrupt("integer block directory is non-canonical"));
        }
        validate_entry(entry)?;
        next_offset = next_offset
            .checked_add(u64::from(entry.length))
            .ok_or_else(|| corrupt("integer block extent overflow"))?;
        covered_values = covered_values
            .checked_add(usize::from(entry.count))
            .ok_or_else(|| corrupt("integer block value count overflow"))?;
        entries.push(entry);
    }
    if to_usize(next_offset)? != data_bytes || covered_values != values {
        return Err(corrupt("integer blocks do not cover declared data"));
    }
    Ok(Parsed {
        values,
        entries,
        data: &bytes[data_start..body_end],
    })
}

fn validate_entry(entry: BlockEntry) -> Result<()> {
    let count = usize::from(entry.count);
    let expected = match entry.encoding {
        BLOCK_RAW if entry.width == 64 && entry.base == 0 => count.saturating_mul(8),
        BLOCK_FOR if entry.width <= 64 => {
            let packed = required_bytes(count, entry.width)?;
            if packed >= count.saturating_mul(8) {
                return Err(corrupt("FOR block is not the canonical smaller encoding"));
            }
            packed
        }
        _ => return Err(corrupt("integer block encoding parameters are invalid")),
    };
    if usize::try_from(entry.length).ok() != Some(expected) {
        return Err(corrupt("integer block length disagrees with encoding"));
    }
    Ok(())
}

fn decode_block(data: &[u8], entry: BlockEntry) -> Result<Vec<u64>> {
    let start = to_usize(entry.offset)?;
    let end = start
        .checked_add(entry.length as usize)
        .filter(|end| *end <= data.len())
        .ok_or_else(|| corrupt("integer block extent is outside data"))?;
    let payload = &data[start..end];
    if cognivium_common::checksum::hash(payload) != entry.encoded_crc {
        return Err(corrupt("integer block encoded checksum is invalid"));
    }
    let values = match entry.encoding {
        BLOCK_RAW => payload
            .as_chunks::<8>()
            .0
            .iter()
            .map(|raw| u64::from_le_bytes(*raw))
            .collect(),
        BLOCK_FOR => unpack(payload, usize::from(entry.count), entry.width)?
            .into_iter()
            .map(|residual| {
                entry
                    .base
                    .checked_add(residual)
                    .ok_or_else(|| corrupt("integer FOR reconstruction overflow"))
            })
            .collect::<Result<Vec<_>>>()?,
        _ => return Err(corrupt("integer block encoding is unavailable")),
    };
    if decoded_crc(&values) != entry.decoded_crc {
        return Err(corrupt("integer block decoded checksum is invalid"));
    }
    Ok(values)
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

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    bytes
        .get(offset..offset + 2)
        .map(|raw| u16::from_le_bytes(raw.try_into().unwrap()))
        .ok_or_else(|| corrupt("integer u16 is truncated"))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    bytes
        .get(offset..offset + 4)
        .map(|raw| u32::from_le_bytes(raw.try_into().unwrap()))
        .ok_or_else(|| corrupt("integer u32 is truncated"))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    bytes
        .get(offset..offset + 8)
        .map(|raw| u64::from_le_bytes(raw.try_into().unwrap()))
        .ok_or_else(|| corrupt("integer u64 is truncated"))
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("integer exceeds u32"))
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("integer exceeds u64"))
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| corrupt("integer exceeds address space"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("CORRUPT_INTEGER_CODEC", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("INTEGER_CODEC_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn values(count: usize, range: u64) -> Vec<u64> {
        (0..count)
            .map(|index| 7 + (index as u64).wrapping_mul(17) % range.max(1))
            .collect()
    }

    #[test]
    fn boundary_shapes_round_trip_canonically() {
        for count in [0, 1, 127, 128, 129, 4096] {
            for range in [1, 2, 255, 65_536, u32::MAX as u64, u64::MAX] {
                let input = values(count, range);
                let encoded = encode_integer_column(&input, &Default::default()).unwrap();
                let (decoded, receipt) =
                    decode_integer_column(&encoded.bytes, &Default::default()).unwrap();
                assert_eq!(decoded, input);
                assert_eq!(receipt.values, count as u64);
                assert_eq!(receipt.decoded_blocks, count.div_ceil(BLOCK_VALUES) as u64);
            }
        }
    }

    #[test]
    fn selection_decodes_only_distinct_requested_blocks() {
        let input = values(300, 32);
        let encoded = encode_integer_column(&input, &Default::default()).unwrap();
        let ordinals = [255, 1, 129, 255];
        let (selected, receipt) =
            decode_integer_selection(&encoded.bytes, &ordinals, &Default::default()).unwrap();
        assert_eq!(selected, ordinals.map(|ordinal| input[ordinal]));
        assert_eq!(receipt.decoded_blocks, 2);
    }

    #[test]
    fn full_verify_finds_unrequested_damage_but_selection_isolated_to_requested_block() {
        let input = values(256, 16);
        let mut encoded = encode_integer_column(&input, &Default::default())
            .unwrap()
            .bytes;
        let data_start = HEADER_BYTES + 2 * ENTRY_BYTES;
        let second_offset = read_u64(&encoded[HEADER_BYTES + ENTRY_BYTES..], 12).unwrap() as usize;
        encoded[data_start + second_offset] ^= 1;
        let (first, receipt) =
            decode_integer_selection(&encoded, &[0, 127], &Default::default()).unwrap();
        assert_eq!(first, vec![input[0], input[127]]);
        assert_eq!(receipt.decoded_blocks, 1);
        assert_eq!(
            verify_integer_column(&encoded, &Default::default())
                .unwrap_err()
                .code,
            "CORRUPT_INTEGER_CODEC"
        );
    }

    #[test]
    fn field_mutations_fail_closed() {
        let input = values(129, 8);
        let original = encode_integer_column(&input, &Default::default())
            .unwrap()
            .bytes;
        for offset in [0, 8, 12, 16, 24, 28, 32, 40, 48, 56, 60, HEADER_BYTES + 2] {
            let mut damaged = original.clone();
            damaged[offset] ^= 1;
            assert!(decode_integer_column(&damaged, &Default::default()).is_err());
        }
        for shortened in [0, 1, HEADER_BYTES, original.len() - 1] {
            assert!(decode_integer_column(&original[..shortened], &Default::default()).is_err());
        }
    }
}
