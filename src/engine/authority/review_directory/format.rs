//! Allocation-free wire codec. The authority adapter supplies trusted digest
//! bindings, resource admission and storage-envelope data; this is not a grant.
#![forbid(unsafe_code)]

use cognivium_common::checksum;
use std::fmt;

#[path = "range.rs"]
pub mod range;

pub const TYPE_URL: &str = "cognivium.observation.review-locator.v1";
pub const SCHEMA_VERSION: u32 = 1;
pub const HEADER_BYTES: usize = 96;
pub const FIXED_BYTES: usize = HEADER_BYTES + 4;
const MAGIC: &[u8; 8] = b"CGORVW01";
pub(super) const KEY_PREFIX: &str = "system:observation-review:1:";
const PREFIX: &[u8] = KEY_PREFIX.as_bytes();
pub const KEY_BYTES: usize = PREFIX.len() + 64 + 1 + 2 + 1 + 16 + 1 + 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Status {
    Committed = 0,
    ReviewRequired = 1,
    Rejected = 2,
    Expired = 3,
}
impl Status {
    pub(super) fn decode(value: u8) -> Result<Self, FormatError> {
        match value {
            0 => Ok(Self::Committed),
            1 => Ok(Self::ReviewRequired),
            2 => Ok(Self::Rejected),
            3 => Ok(Self::Expired),
            _ => Err(FormatError::Status),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Bindings {
    pub tenant: [u8; 32],
    pub identity: [u8; 32],
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Stamp {
    pub bindings: Bindings,
    pub status: Status,
    pub commit_seq: u64,
    pub created_at: i64,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key([u8; KEY_BYTES]);
impl Key {
    /// Only for a key already checked by this codec's KeyRange validator.
    pub(super) fn from_validated_range_key(key: &str) -> Self {
        Self(
            key.as_bytes()
                .try_into()
                .expect("validated fixed-size range key"),
        )
    }

    pub fn for_entry(bindings: Bindings, status: Status, created_at: i64) -> Self {
        let mut bytes = [b'0'; KEY_BYTES];
        bytes[..PREFIX.len()].copy_from_slice(PREFIX);
        let mut offset = PREFIX.len();
        hex(&mut bytes[offset..offset + 64], &bindings.tenant);
        offset += 64;
        bytes[offset] = b':';
        bytes[offset + 1] = b'0';
        bytes[offset + 2] = b'0' + status as u8;
        bytes[offset + 3] = b':';
        offset += 4;
        let ordered = ((created_at as u64) ^ (1_u64 << 63)).to_be_bytes();
        hex(&mut bytes[offset..offset + 16], &ordered);
        offset += 16;
        bytes[offset] = b':';
        hex(&mut bytes[offset + 1..], &bindings.identity);
        Self(bytes)
    }
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).expect("codec key contains only fixed ASCII")
    }
}
impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReviewLocatorKey([REDACTED])")
    }
}
fn hex(output: &mut [u8], input: &[u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for (pair, byte) in output.as_chunks_mut::<2>().0.iter_mut().zip(input) {
        pair[0] = DIGITS[usize::from(byte >> 4)];
        pair[1] = DIGITS[usize::from(byte & 15)];
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FormatError {
    Length,
    Limit,
    Envelope,
    Version,
    Reserved,
    Status,
    Commit,
    Checksum,
    Utf8,
    Binding,
    Key,
    Range,
    Cursor,
}
impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid review locator ({self:?})")
    }
}
impl std::error::Error for FormatError {}

pub fn payload_bytes(id_bytes: usize) -> Result<usize, FormatError> {
    if id_bytes == 0 || u32::try_from(id_bytes).is_err() {
        return Err(FormatError::Length);
    }
    FIXED_BYTES.checked_add(id_bytes).ok_or(FormatError::Length)
}

/// The caller admits and owns the exact output slice before calling this codec.
pub fn encode(stamp: Stamp, id: &str, output: &mut [u8]) -> Result<(), FormatError> {
    if output.len() != payload_bytes(id.len())? {
        return Err(FormatError::Length);
    }
    if stamp.commit_seq == 0 {
        return Err(FormatError::Commit);
    }
    output[..8].copy_from_slice(MAGIC);
    output[8..10].copy_from_slice(&1_u16.to_le_bytes());
    output[10] = stamp.status as u8;
    output[11] = 0;
    output[12..20].copy_from_slice(&stamp.commit_seq.to_le_bytes());
    output[20..28].copy_from_slice(&stamp.created_at.to_le_bytes());
    output[28..60].copy_from_slice(&stamp.bindings.tenant);
    output[60..92].copy_from_slice(&stamp.bindings.identity);
    output[92..96].copy_from_slice(&(id.len() as u32).to_le_bytes());
    let crc_offset = output.len() - 4;
    output[HEADER_BYTES..crc_offset].copy_from_slice(id.as_bytes());
    let crc = checksum::hash(&output[..crc_offset]);
    output[crc_offset..].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

pub struct Row<'a> {
    pub key: &'a str,
    pub type_url: &'a str,
    pub schema_version: u32,
    pub commit_seq: u64,
    pub payload: &'a [u8],
}
pub struct DecodeScope {
    pub tenant: [u8; 32],
    pub head: u64,
    pub maximum_payload_bytes: usize,
}
pub struct Decoded<'a> {
    pub id: &'a str,
    pub stamp: Stamp,
}
impl fmt::Debug for Decoded<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReviewLocator([REDACTED])")
    }
}

/// `identity` recomputes the canonical Observation identity from the requested
/// tenant and borrowed ID. Neither stored digests nor CRC authenticate the row.
pub fn decode<'a>(
    row: Row<'a>,
    scope: DecodeScope,
    identity: impl FnOnce(&str) -> Option<[u8; 32]>,
) -> Result<Decoded<'a>, FormatError> {
    let bytes = row.payload;
    if bytes.len() > scope.maximum_payload_bytes {
        return Err(FormatError::Limit);
    }
    if row.type_url != TYPE_URL || row.schema_version != SCHEMA_VERSION {
        return Err(FormatError::Envelope);
    }
    if bytes.len() < FIXED_BYTES {
        return Err(FormatError::Length);
    }
    if &bytes[..8] != MAGIC || bytes[8..10] != 1_u16.to_le_bytes() {
        return Err(FormatError::Version);
    }
    if bytes[11] != 0 {
        return Err(FormatError::Reserved);
    }
    let status = Status::decode(bytes[10])?;
    let id_length = u32::from_le_bytes(bytes[92..96].try_into().expect("fixed header")) as usize;
    if payload_bytes(id_length)? != bytes.len() {
        return Err(FormatError::Length);
    }
    let crc_offset = bytes.len() - 4;
    let crc = u32::from_le_bytes(bytes[crc_offset..].try_into().expect("fixed CRC"));
    if checksum::hash(&bytes[..crc_offset]) != crc {
        return Err(FormatError::Checksum);
    }
    let commit_seq = u64::from_le_bytes(bytes[12..20].try_into().expect("fixed commit"));
    if commit_seq == 0 || commit_seq != row.commit_seq || commit_seq > scope.head {
        return Err(FormatError::Commit);
    }
    let id =
        std::str::from_utf8(&bytes[HEADER_BYTES..crc_offset]).map_err(|_| FormatError::Utf8)?;
    let tenant: [u8; 32] = bytes[28..60].try_into().expect("fixed tenant digest");
    let stored_identity: [u8; 32] = bytes[60..92].try_into().expect("fixed identity digest");
    if tenant != scope.tenant || identity(id) != Some(stored_identity) {
        return Err(FormatError::Binding);
    }
    let created_at = i64::from_le_bytes(bytes[20..28].try_into().expect("fixed timestamp"));
    let bindings = Bindings {
        tenant,
        identity: stored_identity,
    };
    if row.key != Key::for_entry(bindings, status, created_at).as_str() {
        return Err(FormatError::Key);
    }
    Ok(Decoded {
        id,
        stamp: Stamp {
            bindings,
            status,
            commit_seq,
            created_at,
        },
    })
}

#[cfg(test)]
#[path = "format_tests.rs"]
mod tests;
