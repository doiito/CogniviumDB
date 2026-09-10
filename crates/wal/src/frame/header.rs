use crate::model::corrupt;
use cognivium_common::{Result, StableError, checksum};

pub(super) const LEGACY_HEADER_LEN: usize = 20;
pub(crate) const HEADER_LEN: usize = 32;
pub(crate) const MAX_FRAME_BYTES: u64 = 64 * 1024 * 1024;
const MAGIC: [u8; 4] = *b"CGWL";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub(crate) enum FrameVersion {
    Legacy = 1,
    Checksummed = 2,
}

impl FrameVersion {
    pub(crate) fn from_number(value: u16) -> Result<Self> {
        match value {
            1 => Ok(Self::Legacy),
            2 => Ok(Self::Checksummed),
            _ => Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "unsupported WAL frame version",
            )),
        }
    }

    pub(crate) const fn header_len(self) -> usize {
        match self {
            Self::Legacy => LEGACY_HEADER_LEN,
            Self::Checksummed => HEADER_LEN,
        }
    }
}

pub(crate) fn header(commit_seq: u64, payload: &[u8]) -> Result<[u8; HEADER_LEN]> {
    if payload.len() as u64 > MAX_FRAME_BYTES {
        return Err(StableError::new(
            "FRAME_TOO_LARGE",
            "WAL frame exceeds 64 MiB",
        ));
    }
    if commit_seq == 0 {
        return Err(StableError::new(
            "COMMIT_SEQUENCE_GAP",
            "zero WAL commit sequence",
        ));
    }
    let mut bytes = [0; HEADER_LEN];
    bytes[..4].copy_from_slice(&MAGIC);
    bytes[4..6].copy_from_slice(&(FrameVersion::Checksummed as u16).to_le_bytes());
    bytes[8..16].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes[16..20].copy_from_slice(&checksum::hash(payload).to_le_bytes());
    bytes[20..28].copy_from_slice(&commit_seq.to_le_bytes());
    let crc = checksum::hash(&bytes[..28]);
    bytes[28..32].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

pub(super) fn validate_prefix(bytes: &[u8], version: FrameVersion) -> Result<()> {
    if bytes[..4] != MAGIC || bytes[4..6] != (version as u16).to_le_bytes() || bytes[6..8] != [0; 2]
    {
        return Err(corrupt(
            "invalid WAL magic, declared version or reserved flags",
        ));
    }
    Ok(())
}

pub(super) struct DecodedHeader {
    pub length: u64,
    pub payload_crc: u32,
}

pub(super) fn decode(
    bytes: &[u8],
    version: FrameVersion,
    expected_seq: u64,
) -> Result<DecodedHeader> {
    if version == FrameVersion::Checksummed {
        let crc = u32::from_le_bytes(bytes[28..32].try_into().expect("fixed slice"));
        // Never trust length or classify an incomplete payload before checking its header.
        if checksum::hash(&bytes[..28]) != crc {
            return Err(corrupt("WAL header checksum mismatch"));
        }
        let sequence = u64::from_le_bytes(bytes[20..28].try_into().expect("fixed slice"));
        if sequence == 0 || sequence != expected_seq {
            return Err(corrupt(
                "WAL header sequence differs from Manifest coverage",
            ));
        }
    }
    validate_prefix(bytes, version)?;
    let length = u64::from_le_bytes(bytes[8..16].try_into().expect("fixed slice"));
    if length > MAX_FRAME_BYTES {
        return Err(corrupt("WAL frame exceeds limit"));
    }
    Ok(DecodedHeader {
        length,
        payload_crc: u32::from_le_bytes(bytes[16..20].try_into().expect("fixed slice")),
    })
}
