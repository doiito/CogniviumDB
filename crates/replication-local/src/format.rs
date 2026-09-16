use cognivium_common::{Result, StableError, checksum};
use cognivium_replication_api::{
    MAX_REPLICATION_PAGE_BYTES, MAX_REPLICATION_RECORD_BYTES, ReplicationCodec, ReplicationPage,
};

use crate::corrupt;

const RECORD_MAGIC: [u8; 4] = *b"CGR1";
pub(crate) const RECORD_HEADER_BYTES: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationRecord {
    pub commit_seq: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedRawPage {
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub bytes: Vec<u8>,
    pub decoded_crc32: u32,
}

impl EncodedRawPage {
    pub fn descriptor(&self, ordinal: u32, encoded_offset: u64) -> Result<ReplicationPage> {
        let descriptor = raw_page_descriptor(
            ordinal,
            encoded_offset,
            self.first_commit_seq,
            self.last_commit_seq,
            &self.bytes,
        )?;
        debug_assert_eq!(descriptor.decoded_crc32, self.decoded_crc32);
        Ok(descriptor)
    }
}

pub fn encode_raw_page(records: &[ReplicationRecord]) -> Result<EncodedRawPage> {
    let first = records
        .first()
        .ok_or_else(|| limit("replication page requires at least one record"))?
        .commit_seq;
    let last = records.last().expect("nonempty records").commit_seq;
    let mut expected = first;
    let mut length = 0usize;
    for record in records {
        if record.commit_seq != expected {
            return Err(limit(
                "replication records are not a contiguous commit range",
            ));
        }
        expected = expected
            .checked_add(1)
            .ok_or_else(|| limit("replication record sequence overflows"))?;
        raw_record_length(record.payload.len())?;
        length = length
            .checked_add(RECORD_HEADER_BYTES)
            .and_then(|value| value.checked_add(record.payload.len()))
            .ok_or_else(|| limit("replication page byte count overflows"))?;
        if length > MAX_REPLICATION_PAGE_BYTES as usize {
            return Err(limit(
                "replication page exceeds the configured format limit",
            ));
        }
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit("replication page allocation failed"))?;
    for record in records {
        append_raw_record(&mut bytes, record.commit_seq, &record.payload)?;
    }
    Ok(EncodedRawPage {
        first_commit_seq: first,
        last_commit_seq: last,
        decoded_crc32: checksum::hash(&bytes),
        bytes,
    })
}

pub(crate) fn raw_record_length(payload_length: usize) -> Result<usize> {
    let payload_length = u32::try_from(payload_length)
        .map_err(|_| limit("replication record payload exceeds u32"))?;
    if payload_length > MAX_REPLICATION_RECORD_BYTES {
        return Err(limit(
            "replication record exceeds the WAL-compatible payload limit",
        ));
    }
    RECORD_HEADER_BYTES
        .checked_add(payload_length as usize)
        .ok_or_else(|| limit("replication record byte count overflows"))
}

pub(crate) fn append_raw_record(
    output: &mut Vec<u8>,
    commit_seq: u64,
    payload: &[u8],
) -> Result<()> {
    let length = raw_record_length(payload.len())?;
    output
        .try_reserve_exact(length)
        .map_err(|_| limit("replication page allocation failed"))?;
    output.extend_from_slice(&RECORD_MAGIC);
    output.extend_from_slice(&commit_seq.to_be_bytes());
    output.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    output.extend_from_slice(payload);
    Ok(())
}

pub(crate) fn raw_page_descriptor(
    ordinal: u32,
    encoded_offset: u64,
    first_commit_seq: u64,
    last_commit_seq: u64,
    bytes: &[u8],
) -> Result<ReplicationPage> {
    let length = u32::try_from(bytes.len())
        .ok()
        .filter(|length| *length != 0 && *length <= MAX_REPLICATION_PAGE_BYTES)
        .ok_or_else(|| limit("replication page exceeds the format limit"))?;
    Ok(ReplicationPage {
        ordinal,
        first_commit_seq,
        last_commit_seq,
        encoded_offset,
        encoded_bytes: length,
        decoded_bytes: length,
        codec: ReplicationCodec::Raw,
        decoded_crc32: checksum::hash(bytes),
    })
}

pub fn validate_raw_page(page: &ReplicationPage, encoded: &[u8]) -> Result<()> {
    visit_raw_page(page, encoded, |_, _| Ok(()))
}

pub fn visit_raw_page(
    page: &ReplicationPage,
    encoded: &[u8],
    mut visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<()> {
    if page.codec != ReplicationCodec::Raw {
        return Err(StableError::new(
            "REPLICATION_CODEC_UNAVAILABLE",
            "local replication format currently accepts raw pages only",
        ));
    }
    if encoded.len() != page.encoded_bytes as usize
        || page.encoded_bytes != page.decoded_bytes
        || encoded.is_empty()
        || encoded.len() > MAX_REPLICATION_PAGE_BYTES as usize
    {
        return Err(corrupt(
            "raw replication page length disagrees with its descriptor",
        ));
    }
    if checksum::hash(encoded) != page.decoded_crc32 {
        return Err(corrupt("raw replication page CRC32 mismatch"));
    }
    let mut cursor = 0usize;
    let mut expected = page.first_commit_seq;
    while cursor < encoded.len() {
        let header_end = cursor
            .checked_add(RECORD_HEADER_BYTES)
            .filter(|end| *end <= encoded.len())
            .ok_or_else(|| corrupt("replication record header is truncated"))?;
        if encoded[cursor..cursor + 4] != RECORD_MAGIC {
            return Err(corrupt("replication record magic is invalid"));
        }
        let commit_seq = u64::from_be_bytes(
            encoded[cursor + 4..cursor + 12]
                .try_into()
                .expect("fixed commit field"),
        );
        let payload_length = u32::from_be_bytes(
            encoded[cursor + 12..header_end]
                .try_into()
                .expect("fixed length field"),
        ) as usize;
        let payload_end = header_end
            .checked_add(payload_length)
            .filter(|end| *end <= encoded.len())
            .ok_or_else(|| corrupt("replication record payload is truncated"))?;
        if commit_seq != expected {
            return Err(corrupt("replication record sequence is not contiguous"));
        }
        visitor(commit_seq, &encoded[header_end..payload_end])?;
        expected = expected
            .checked_add(1)
            .ok_or_else(|| corrupt("replication record sequence overflows"))?;
        cursor = payload_end;
    }
    let expected_end = page
        .last_commit_seq
        .checked_add(1)
        .ok_or_else(|| corrupt("replication page range overflows"))?;
    if expected != expected_end {
        return Err(corrupt(
            "replication record count disagrees with page range",
        ));
    }
    Ok(())
}

fn limit(message: &str) -> StableError {
    StableError::new("REPLICATION_FORMAT_LIMIT", message)
}
