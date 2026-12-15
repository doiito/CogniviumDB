use cognivium_common::{Result, StableError, checksum};
use serde::{Deserialize, Serialize};

use crate::format::DataPageLocator;
use crate::format::{DataPlan, MAX_KEY_BYTES, RetentionTable};

pub(super) const FILE_HEADER_BYTES: usize = 128;
pub(super) const BLOCK_HEADER_BYTES: usize = 64;
pub(super) const FILE_FOOTER_BYTES: usize = 128;
pub(super) const ENTRY_FIXED_BYTES: usize = 40;
const FILE_MAGIC: &[u8; 8] = b"CGRLSC01";
const BLOCK_MAGIC: &[u8; 8] = b"CGRLSB01";
const FOOTER_MAGIC: &[u8; 8] = b"CGRLSF01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocatorScratchConfig {
    pub table: RetentionTable,
    pub generation: u64,
    pub base_seq: u64,
    pub delta_seq: u64,
    pub target_block_bytes: usize,
    pub maximum_block_bytes: usize,
    pub maximum_locators_per_block: u32,
    pub maximum_file_bytes: u64,
}

impl LocatorScratchConfig {
    pub fn validate(self) -> Result<()> {
        if self.generation == 0
            || self.base_seq > self.delta_seq
            || self.target_block_bytes < BLOCK_HEADER_BYTES + ENTRY_FIXED_BYTES + 2
            || self.target_block_bytes > self.maximum_block_bytes
            || self.maximum_block_bytes > u32::MAX as usize
            || self.maximum_locators_per_block == 0
            || self.maximum_file_bytes < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64
        {
            return Err(limit("retention locator scratch configuration is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocatorScratchPlan {
    pub maximum_file_bytes: u64,
    pub cursor_memory_bytes: usize,
}

pub fn plan_locator_scratch(
    data: &DataPlan,
    config: LocatorScratchConfig,
) -> Result<LocatorScratchPlan> {
    config.validate()?;
    if (data.page_count == 0) != (data.record_count == 0)
        || data.file_bytes < FILE_HEADER_BYTES as u64
    {
        return Err(corrupt(
            "retention data plan is invalid for locator scratch",
        ));
    }
    locator_scratch_for_page_count(data.page_count, config)
}

pub(super) fn locator_scratch_for_page_count(
    pages: u64,
    config: LocatorScratchConfig,
) -> Result<LocatorScratchPlan> {
    let maximum_entry = ENTRY_FIXED_BYTES
        .checked_add(
            MAX_KEY_BYTES
                .checked_mul(2)
                .ok_or_else(|| limit("retention locator scratch maximum key bytes overflow"))?,
        )
        .ok_or_else(|| limit("retention locator scratch entry bound overflow"))?;
    let per_locator = BLOCK_HEADER_BYTES
        .checked_add(maximum_entry)
        .ok_or_else(|| limit("retention locator scratch per-page bound overflow"))?;
    let payload = pages
        .checked_mul(
            u64::try_from(per_locator)
                .map_err(|_| limit("retention locator scratch bound exceeds u64"))?,
        )
        .ok_or_else(|| limit("retention locator scratch file bound overflow"))?;
    let maximum_file_bytes = (FILE_HEADER_BYTES as u64)
        .checked_add(payload)
        .and_then(|bytes| bytes.checked_add(FILE_FOOTER_BYTES as u64))
        .ok_or_else(|| limit("retention locator scratch file bound overflow"))?;
    if maximum_file_bytes > config.maximum_file_bytes {
        return Err(limit(
            "retention locator scratch exceeds its configured file limit",
        ));
    }
    let cursor_memory_bytes = config
        .maximum_block_bytes
        .checked_add(MAX_KEY_BYTES)
        .ok_or_else(|| limit("retention locator scratch cursor memory overflow"))?;
    Ok(LocatorScratchPlan {
        maximum_file_bytes,
        cursor_memory_bytes,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ScratchHeader {
    pub config: LocatorScratchConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BlockHeader {
    pub table: RetentionTable,
    pub ordinal: u64,
    pub first_page_ordinal: u64,
    pub entry_count: u32,
    pub payload_bytes: u32,
    pub block_bytes: u32,
    pub payload_crc: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ScratchFooter {
    pub block_count: u64,
    pub page_count: u64,
    pub record_count: u64,
    pub data_file_bytes: u64,
    pub scratch_file_bytes: u64,
    pub data_payload_digest: [u8; 32],
    pub locator_digest: [u8; 32],
}

pub(super) fn encode_header(config: LocatorScratchConfig) -> Result<[u8; FILE_HEADER_BYTES]> {
    config.validate()?;
    let mut out = Vec::with_capacity(FILE_HEADER_BYTES);
    out.extend_from_slice(FILE_MAGIC);
    put_u16(&mut out, MAJOR);
    put_u16(&mut out, MINOR);
    out.push(config.table as u8);
    out.extend_from_slice(&[0; 3]);
    put_u64(&mut out, config.generation);
    put_u64(&mut out, config.base_seq);
    put_u64(&mut out, config.delta_seq);
    put_u32(&mut out, to_u32(config.target_block_bytes)?);
    put_u32(&mut out, to_u32(config.maximum_block_bytes)?);
    put_u32(&mut out, config.maximum_locators_per_block);
    put_u64(&mut out, config.maximum_file_bytes);
    out.resize(FILE_HEADER_BYTES - 4, 0);
    let crc = checksum::hash(&out_with_zero_crc(&out, FILE_HEADER_BYTES)?);
    put_u32(&mut out, crc);
    array(out)
}

pub(super) fn decode_header(bytes: &[u8]) -> Result<ScratchHeader> {
    verify_crc(bytes, FILE_HEADER_BYTES)?;
    let mut read = Reader::new(&bytes[..FILE_HEADER_BYTES - 4]);
    if read.take(8)? != FILE_MAGIC || read.u16()? != MAJOR || read.u16()? != MINOR {
        return Err(corrupt(
            "retention locator scratch header identity is invalid",
        ));
    }
    let table = RetentionTable::decode(read.u8()?)?;
    if read.take(3)? != [0; 3] {
        return Err(corrupt(
            "retention locator scratch header flags are non-zero",
        ));
    }
    let config = LocatorScratchConfig {
        table,
        generation: read.u64()?,
        base_seq: read.u64()?,
        delta_seq: read.u64()?,
        target_block_bytes: read.usize_u32()?,
        maximum_block_bytes: read.usize_u32()?,
        maximum_locators_per_block: read.u32()?,
        maximum_file_bytes: read.u64()?,
    };
    if read.remaining_nonzero() {
        return Err(corrupt(
            "retention locator scratch header reserved bytes are non-zero",
        ));
    }
    config.validate()?;
    Ok(ScratchHeader { config })
}

pub(super) fn encode_block_header(header: BlockHeader) -> Result<[u8; BLOCK_HEADER_BYTES]> {
    if header.ordinal == 0
        || header.first_page_ordinal == 0
        || header.entry_count == 0
        || header.payload_bytes == 0
        || header.block_bytes != header.payload_bytes + BLOCK_HEADER_BYTES as u32
    {
        return Err(corrupt("retention locator scratch block shape is invalid"));
    }
    let mut out = Vec::with_capacity(BLOCK_HEADER_BYTES);
    out.extend_from_slice(BLOCK_MAGIC);
    put_u16(&mut out, MAJOR);
    put_u16(&mut out, MINOR);
    out.push(header.table as u8);
    out.extend_from_slice(&[0; 3]);
    put_u64(&mut out, header.ordinal);
    put_u64(&mut out, header.first_page_ordinal);
    put_u32(&mut out, header.entry_count);
    put_u32(&mut out, header.payload_bytes);
    put_u32(&mut out, header.block_bytes);
    put_u32(&mut out, header.payload_crc);
    out.resize(BLOCK_HEADER_BYTES - 4, 0);
    let crc = checksum::hash(&out_with_zero_crc(&out, BLOCK_HEADER_BYTES)?);
    put_u32(&mut out, crc);
    array(out)
}

pub(super) fn decode_block_header(bytes: &[u8]) -> Result<BlockHeader> {
    verify_crc(bytes, BLOCK_HEADER_BYTES)?;
    let mut read = Reader::new(&bytes[..BLOCK_HEADER_BYTES - 4]);
    if read.take(8)? != BLOCK_MAGIC || read.u16()? != MAJOR || read.u16()? != MINOR {
        return Err(corrupt(
            "retention locator scratch block identity is invalid",
        ));
    }
    let table = RetentionTable::decode(read.u8()?)?;
    if read.take(3)? != [0; 3] {
        return Err(corrupt(
            "retention locator scratch block flags are non-zero",
        ));
    }
    let header = BlockHeader {
        table,
        ordinal: read.u64()?,
        first_page_ordinal: read.u64()?,
        entry_count: read.u32()?,
        payload_bytes: read.u32()?,
        block_bytes: read.u32()?,
        payload_crc: read.u32()?,
    };
    if read.remaining_nonzero() {
        return Err(corrupt(
            "retention locator scratch block reserved bytes are non-zero",
        ));
    }
    if header.ordinal == 0
        || header.first_page_ordinal == 0
        || header.entry_count == 0
        || header.payload_bytes == 0
        || header.block_bytes != header.payload_bytes + BLOCK_HEADER_BYTES as u32
    {
        return Err(corrupt("retention locator scratch block shape is invalid"));
    }
    Ok(header)
}

pub(super) fn encode_footer(footer: ScratchFooter) -> Result<[u8; FILE_FOOTER_BYTES]> {
    if (footer.page_count == 0) != (footer.record_count == 0)
        || footer.data_file_bytes < FILE_HEADER_BYTES as u64
        || footer.scratch_file_bytes < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64
    {
        return Err(corrupt("retention locator scratch footer shape is invalid"));
    }
    let mut out = Vec::with_capacity(FILE_FOOTER_BYTES);
    out.extend_from_slice(FOOTER_MAGIC);
    put_u16(&mut out, MAJOR);
    put_u16(&mut out, MINOR);
    put_u32(&mut out, 0);
    put_u64(&mut out, footer.block_count);
    put_u64(&mut out, footer.page_count);
    put_u64(&mut out, footer.record_count);
    put_u64(&mut out, footer.data_file_bytes);
    put_u64(&mut out, footer.scratch_file_bytes);
    out.extend_from_slice(&footer.data_payload_digest);
    out.extend_from_slice(&footer.locator_digest);
    put_u32(&mut out, 0);
    let crc = checksum::hash(&out_with_zero_crc(&out, FILE_FOOTER_BYTES)?);
    put_u32(&mut out, crc);
    array(out)
}

pub(super) fn decode_footer(bytes: &[u8]) -> Result<ScratchFooter> {
    verify_crc(bytes, FILE_FOOTER_BYTES)?;
    let mut read = Reader::new(&bytes[..FILE_FOOTER_BYTES - 4]);
    if read.take(8)? != FOOTER_MAGIC || read.u16()? != MAJOR || read.u16()? != MINOR {
        return Err(corrupt(
            "retention locator scratch footer identity is invalid",
        ));
    }
    if read.u32()? != 0 {
        return Err(corrupt(
            "retention locator scratch footer flags are non-zero",
        ));
    }
    let footer = ScratchFooter {
        block_count: read.u64()?,
        page_count: read.u64()?,
        record_count: read.u64()?,
        data_file_bytes: read.u64()?,
        scratch_file_bytes: read.u64()?,
        data_payload_digest: read.array32()?,
        locator_digest: read.array32()?,
    };
    if read.u32()? != 0 || read.remaining_nonzero() {
        return Err(corrupt(
            "retention locator scratch footer reserved bytes are non-zero",
        ));
    }
    if (footer.page_count == 0) != (footer.record_count == 0)
        || footer.data_file_bytes < FILE_HEADER_BYTES as u64
        || footer.scratch_file_bytes < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64
    {
        return Err(corrupt("retention locator scratch footer shape is invalid"));
    }
    Ok(footer)
}

pub(super) fn encode_locator(locator: &DataPageLocator) -> Result<Vec<u8>> {
    if locator.first_key.is_empty()
        || locator.first_key.len() > MAX_KEY_BYTES
        || locator.last_key.is_empty()
        || locator.last_key.len() > MAX_KEY_BYTES
        || locator.first_key > locator.last_key
        || locator.offset < FILE_HEADER_BYTES as u64
        || locator.bytes == 0
        || locator.ordinal == 0
        || locator.record_count == 0
    {
        return Err(corrupt("retention locator scratch entry is invalid"));
    }
    let capacity = ENTRY_FIXED_BYTES
        .checked_add(locator.first_key.len())
        .and_then(|bytes| bytes.checked_add(locator.last_key.len()))
        .ok_or_else(|| limit("retention locator scratch entry size overflow"))?;
    let mut out = Vec::new();
    out.try_reserve_exact(capacity)
        .map_err(|_| limit("retention locator scratch entry allocation failed"))?;
    put_u32(&mut out, to_u32(locator.first_key.len())?);
    put_u32(&mut out, to_u32(locator.last_key.len())?);
    put_u64(&mut out, locator.offset);
    put_u32(&mut out, locator.bytes);
    put_u64(&mut out, locator.ordinal);
    put_u32(&mut out, locator.record_count);
    put_u32(&mut out, locator.page_crc);
    put_u32(&mut out, 0);
    out.extend_from_slice(&locator.first_key);
    out.extend_from_slice(&locator.last_key);
    if out.len() != capacity {
        return Err(corrupt("retention locator scratch entry width mismatch"));
    }
    Ok(out)
}

pub(super) fn decode_locator(bytes: &[u8], offset: usize) -> Result<(DataPageLocator, usize)> {
    let tail = bytes
        .get(offset..)
        .ok_or_else(|| corrupt("retention locator scratch entry offset is invalid"))?;
    let mut read = Reader::new(tail);
    let first_bytes = read.usize_u32()?;
    let last_bytes = read.usize_u32()?;
    let data_offset = read.u64()?;
    let page_bytes = read.u32()?;
    let ordinal = read.u64()?;
    let record_count = read.u32()?;
    let page_crc = read.u32()?;
    if read.u32()? != 0
        || first_bytes == 0
        || first_bytes > MAX_KEY_BYTES
        || last_bytes == 0
        || last_bytes > MAX_KEY_BYTES
    {
        return Err(corrupt("retention locator scratch entry header is invalid"));
    }
    let first_key = read.take(first_bytes)?.to_vec();
    let last_key = read.take(last_bytes)?.to_vec();
    let consumed = read.position();
    let locator = DataPageLocator {
        first_key,
        last_key,
        offset: data_offset,
        bytes: page_bytes,
        ordinal,
        record_count,
        page_crc,
    };
    encode_locator(&locator)?;
    let next = offset
        .checked_add(consumed)
        .ok_or_else(|| corrupt("retention locator scratch entry end overflow"))?;
    Ok((locator, next))
}

fn verify_crc(bytes: &[u8], expected: usize) -> Result<()> {
    if bytes.len() != expected {
        return Err(corrupt(
            "retention locator scratch structure width is invalid",
        ));
    }
    let stored = u32::from_be_bytes(
        bytes[expected - 4..]
            .try_into()
            .map_err(|_| corrupt("CRC width"))?,
    );
    let mut canonical = bytes.to_vec();
    canonical[expected - 4..].fill(0);
    if checksum::hash(&canonical) != stored {
        return Err(corrupt("retention locator scratch CRC mismatch"));
    }
    Ok(())
}

fn out_with_zero_crc(prefix: &[u8], width: usize) -> Result<Vec<u8>> {
    if prefix.len() != width - 4 {
        return Err(corrupt(
            "retention locator scratch CRC prefix width is invalid",
        ));
    }
    let mut out = prefix.to_vec();
    out.extend_from_slice(&[0; 4]);
    Ok(out)
}

fn array<const N: usize>(value: Vec<u8>) -> Result<[u8; N]> {
    value
        .try_into()
        .map_err(|_| corrupt("retention locator scratch width mismatch"))
}

fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
}
fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}
fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}
fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("locator scratch value exceeds u32"))
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}
impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(n)
            .ok_or_else(|| corrupt("scratch offset overflow"))?;
        let out = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| corrupt("scratch structure is truncated"))?;
        self.at = end;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(
            self.take(2)?.try_into().map_err(|_| corrupt("u16 width"))?,
        ))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().map_err(|_| corrupt("u32 width"))?,
        ))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().map_err(|_| corrupt("u64 width"))?,
        ))
    }
    fn usize_u32(&mut self) -> Result<usize> {
        usize::try_from(self.u32()?).map_err(|_| corrupt("scratch value does not fit platform"))
    }
    fn array32(&mut self) -> Result<[u8; 32]> {
        self.take(32)?
            .try_into()
            .map_err(|_| corrupt("digest width"))
    }
    fn remaining_nonzero(&self) -> bool {
        self.bytes[self.at..].iter().any(|byte| *byte != 0)
    }
    fn position(&self) -> usize {
        self.at
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_SCRATCH_CORRUPT", message)
}
fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_SCRATCH_LIMIT", message)
}
