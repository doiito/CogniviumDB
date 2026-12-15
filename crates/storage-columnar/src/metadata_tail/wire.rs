//! Native V4 envelope and canonical record validation.
use cognivium_common::{Digest, Result, StableError};
use cognivium_types::CommitSeq;

use super::{FOOTER_BYTES, HEADER_BYTES, METADATA_HEADER_BYTES, RECORD_HEADER_BYTES};
use crate::ColumnarLimits;

const GROUP_HEADER_BYTES: usize = 64;
const GROUP_FOOTER_BYTES: usize = 56;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Header {
    pub groups: usize,
    pub rows: usize,
    pub min_commit: CommitSeq,
    pub max_commit: CommitSeq,
    pub metadata_offset: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Footer {
    pub metadata_bytes: usize,
    pub content_digest: [u8; 32],
    pub metadata_root: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Record {
    pub data_offset: usize,
    pub block_bytes: usize,
    pub first_row: usize,
    pub rows: usize,
    pub block_crc32: u32,
    pub prefix_bytes: usize,
    pub membership_offset: usize,
    pub membership_bytes: usize,
    pub record_bytes: usize,
}

/// No per-record allocation or address table is retained by this cursor.
pub(super) struct RecordCoverage {
    data_end: usize,
    row_end: usize,
    metadata_remaining: usize,
    remaining_records: usize,
}

impl RecordCoverage {
    pub fn new(header: &Header, footer: &Footer) -> Result<Self> {
        Ok(Self {
            data_end: HEADER_BYTES,
            row_end: 0,
            metadata_remaining: footer
                .metadata_bytes
                .checked_sub(METADATA_HEADER_BYTES)
                .ok_or_else(|| corrupt("metadata-tail metadata length is invalid"))?,
            remaining_records: header.groups,
        })
    }

    pub fn accept(&mut self, record: &Record) -> Result<()> {
        if self.remaining_records == 0
            || record.data_offset != self.data_end
            || record.first_row != self.row_end
            || record.record_bytes > self.metadata_remaining
        {
            return Err(corrupt("metadata-tail records are not canonical"));
        }
        let data_end = self
            .data_end
            .checked_add(record.block_bytes)
            .ok_or_else(|| corrupt("metadata-tail Data coverage overflows"))?;
        let row_end = self
            .row_end
            .checked_add(record.rows)
            .ok_or_else(|| corrupt("metadata-tail row coverage overflows"))?;
        self.data_end = data_end;
        self.row_end = row_end;
        self.metadata_remaining -= record.record_bytes;
        self.remaining_records -= 1;
        Ok(())
    }

    pub fn finish(self, header: &Header) -> Result<()> {
        if self.remaining_records != 0
            || self.metadata_remaining != 0
            || self.data_end != header.metadata_offset
            || self.row_end != header.rows
        {
            return Err(corrupt(
                "metadata-tail records do not exactly cover the segment",
            ));
        }
        Ok(())
    }
}

pub(super) fn header(bytes: &[u8], length: usize, limits: &ColumnarLimits) -> Result<Header> {
    limits.validate()?;
    if length > limits.max_segment_bytes {
        return Err(super::limit(
            "metadata-tail segment exceeds configured maximum",
        ));
    }
    if length < HEADER_BYTES + METADATA_HEADER_BYTES + FOOTER_BYTES || bytes.len() != HEADER_BYTES {
        return Err(corrupt("metadata-tail header or segment is truncated"));
    }
    version(bytes, b"CVCLSG04")?;
    if u64_at(bytes, 12)? != 1 {
        return Err(incompatible(
            "metadata-tail required features are unsupported",
        ));
    }
    if u32_at(bytes, 56)? != cognivium_common::checksum::hash(&bytes[..56])
        || u32_at(bytes, 60)? != 0
    {
        return Err(corrupt(
            "metadata-tail header checksum or reserved bytes are invalid",
        ));
    }
    let value = Header {
        groups: u32_at(bytes, 20)? as usize,
        rows: usize_at(bytes, 24)?,
        min_commit: CommitSeq(u64_at(bytes, 32)?),
        max_commit: CommitSeq(u64_at(bytes, 40)?),
        metadata_offset: usize_at(bytes, 48)?,
    };
    if value.groups > limits.max_row_groups || value.rows > limits.max_rows {
        return Err(super::limit(
            "metadata-tail declared counts exceed configured maximum",
        ));
    }
    if (value.groups == 0) != (value.rows == 0)
        || value.groups > value.rows
        || value.min_commit > value.max_commit
        || (value.rows == 0 && (value.min_commit.0 != 0 || value.max_commit.0 != 0))
    {
        return Err(corrupt(
            "metadata-tail counts or commit range are inconsistent",
        ));
    }
    let metadata_end = length - FOOTER_BYTES;
    if value.metadata_offset < HEADER_BYTES
        || value.metadata_offset > metadata_end - METADATA_HEADER_BYTES
        || (value.groups == 0 && value.metadata_offset != HEADER_BYTES)
    {
        return Err(corrupt("metadata-tail metadata offset is invalid"));
    }
    Ok(value)
}

pub(super) fn footer(bytes: &[u8], length: usize, header: &Header) -> Result<Footer> {
    if bytes.len() != FOOTER_BYTES || bytes.get(..8) != Some(b"CVCLFT04") {
        return Err(corrupt("metadata-tail footer is invalid"));
    }
    let mut checksum = cognivium_common::checksum::Hasher::new();
    checksum.update(&bytes[..120]);
    checksum.update(&bytes[124..]);
    if u32_at(bytes, 120)? != checksum.finalize()
        || bytes[96..120]
            .iter()
            .chain(&bytes[124..])
            .any(|byte| *byte != 0)
        || usize_at(bytes, 8)? != header.metadata_offset
        || usize_at(bytes, 24)? != length
    {
        return Err(corrupt(
            "metadata-tail footer checksum or fields are invalid",
        ));
    }
    let metadata_bytes = usize_at(bytes, 16)?;
    if metadata_bytes < METADATA_HEADER_BYTES
        || header
            .metadata_offset
            .checked_add(metadata_bytes)
            .and_then(|end| end.checked_add(FOOTER_BYTES))
            != Some(length)
    {
        return Err(corrupt("metadata-tail footer length is invalid"));
    }
    Ok(Footer {
        metadata_bytes,
        content_digest: bytes[32..64].try_into().expect("fixed footer"),
        metadata_root: bytes[64..96].try_into().expect("fixed footer"),
    })
}

pub(super) fn metadata_header(bytes: &[u8], header: &Header, footer: &Footer) -> Result<()> {
    if bytes.len() != METADATA_HEADER_BYTES {
        return Err(corrupt("metadata-tail metadata header is truncated"));
    }
    version(bytes, b"CVCLMD04")?;
    if u32_at(bytes, 12)? as usize != header.groups
        || usize_at(bytes, 16)?.checked_add(METADATA_HEADER_BYTES) != Some(footer.metadata_bytes)
        || u32_at(bytes, 24)? != 0
        || u32_at(bytes, 28)? != cognivium_common::checksum::hash(&bytes[..28])
    {
        return Err(corrupt("metadata-tail metadata header is inconsistent"));
    }
    let records_bytes = footer.metadata_bytes - METADATA_HEADER_BYTES;
    let minimum_record = RECORD_HEADER_BYTES + GROUP_HEADER_BYTES + GROUP_FOOTER_BYTES;
    if header
        .groups
        .checked_mul(minimum_record)
        .is_none_or(|minimum| minimum > records_bytes)
        || (header.groups == 0 && records_bytes != 0)
    {
        return Err(corrupt(
            "metadata-tail metadata records are truncated or trailing",
        ));
    }
    Ok(())
}

pub(super) fn record(bytes: &[u8], header: &Header, limits: &ColumnarLimits) -> Result<Record> {
    if bytes.len() != RECORD_HEADER_BYTES {
        return Err(corrupt("metadata-tail record header is truncated"));
    }
    let value = Record {
        data_offset: usize_at(bytes, 0)?,
        block_bytes: usize_at(bytes, 8)?,
        first_row: usize_at(bytes, 16)?,
        rows: u32_at(bytes, 24)? as usize,
        block_crc32: u32_at(bytes, 28)?,
        prefix_bytes: u32_at(bytes, 32)? as usize,
        membership_offset: usize_at(bytes, 40)?,
        membership_bytes: usize_at(bytes, 48)?,
        record_bytes: usize_at(bytes, 56)?,
    };
    let flags = u32_at(bytes, 36)?;
    if flags > 1
        || (flags == 1) != (value.membership_bytes != 0)
        || (flags == 0 && value.membership_offset != 0)
    {
        return Err(corrupt("metadata-tail membership flags are invalid"));
    }
    if value.rows == 0
        || value.rows > limits.row_group_rows
        || value.block_bytes > limits.max_row_group_bytes
        || value.block_bytes < GROUP_HEADER_BYTES + GROUP_FOOTER_BYTES
        || value.data_offset < HEADER_BYTES
        || value
            .data_offset
            .checked_add(value.block_bytes)
            .is_none_or(|end| end > header.metadata_offset)
        || value
            .first_row
            .checked_add(value.rows)
            .is_none_or(|end| end > header.rows)
    {
        return Err(corrupt("metadata-tail Data group range is invalid"));
    }
    let footer_offset = value.block_bytes - GROUP_FOOTER_BYTES;
    if value.prefix_bytes < GROUP_HEADER_BYTES
        || value.prefix_bytes > footer_offset
        || (flags == 1
            && (value.membership_offset < value.prefix_bytes
                || value
                    .membership_offset
                    .checked_add(value.membership_bytes)
                    .is_none_or(|end| end > footer_offset)))
        || RECORD_HEADER_BYTES
            .checked_add(value.prefix_bytes)
            .and_then(|size| size.checked_add(value.membership_bytes))
            .and_then(|size| size.checked_add(GROUP_FOOTER_BYTES))
            != Some(value.record_bytes)
    {
        return Err(corrupt("metadata-tail copied fragments are invalid"));
    }
    Ok(value)
}

pub(super) fn canonical_digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(corrupt("metadata-tail proof is not canonical blake3"));
    }
    fn nibble(byte: u8) -> Result<u8> {
        match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            _ => Err(corrupt("metadata-tail proof is not lowercase hexadecimal")),
        }
    }
    let mut result = [0; 32];
    let (pairs, _) = digest.value.as_bytes().as_chunks::<2>();
    for (output, pair) in result.iter_mut().zip(pairs) {
        *output = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Ok(result)
}

fn version(bytes: &[u8], magic: &[u8; 8]) -> Result<()> {
    if bytes.get(..8) != Some(magic.as_slice()) || u16_at(bytes, 8)? != 4 || u16_at(bytes, 10)? != 0
    {
        return Err(incompatible("metadata-tail format version is unsupported"));
    }
    Ok(())
}

fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(field(bytes, offset)?))
}
fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(field(bytes, offset)?))
}
fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(field(bytes, offset)?))
}
fn usize_at(bytes: &[u8], offset: usize) -> Result<usize> {
    usize::try_from(u64_at(bytes, offset)?)
        .map_err(|_| corrupt("metadata-tail size exceeds address space"))
}
fn field<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    let end = offset
        .checked_add(N)
        .ok_or_else(|| corrupt("metadata-tail field overflows"))?;
    bytes
        .get(offset..end)
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| corrupt("metadata-tail field is truncated"))
}
pub(super) fn corrupt(message: &str) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}
fn incompatible(message: &str) -> StableError {
    StableError::new("INCOMPATIBLE_FORMAT", message)
}
