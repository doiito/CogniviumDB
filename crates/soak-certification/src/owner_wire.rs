use cognivium_common::Result;

use crate::error::corrupt;
use crate::formats::OWNER;

pub(crate) const OWNER_BYTES: usize = OWNER.fixed_bytes();
const OWNER_MAGIC: [u8; 8] = *b"CVSOAKO1";

pub(crate) fn encode_owner(run_id: [u8; 16], plan_digest: [u8; 32]) -> [u8; OWNER_BYTES] {
    let mut output = [0_u8; OWNER_BYTES];
    output[..8].copy_from_slice(&OWNER_MAGIC);
    output[8..10].copy_from_slice(&OWNER.major().to_le_bytes());
    output[10..12].copy_from_slice(&(OWNER_BYTES as u16).to_le_bytes());
    output[12..28].copy_from_slice(&run_id);
    output[28..60].copy_from_slice(&plan_digest);
    let crc = crc32fast::hash(&output[..60]);
    output[60..64].copy_from_slice(&crc.to_le_bytes());
    output
}

pub(crate) fn decode_owner(
    bytes: &[u8; OWNER_BYTES],
    run_id: [u8; 16],
    plan_digest: [u8; 32],
) -> Result<()> {
    let version = u16::from_le_bytes([bytes[8], bytes[9]]);
    let length = u16::from_le_bytes([bytes[10], bytes[11]]);
    let crc = u32::from_le_bytes(bytes[60..64].try_into().expect("fixed owner CRC"));
    if bytes[..8] != OWNER_MAGIC
        || version != OWNER.major()
        || length != OWNER_BYTES as u16
        || bytes[12..28] != run_id
        || bytes[28..60] != plan_digest
        || crc != crc32fast::hash(&bytes[..60])
    {
        return Err(corrupt("soak ownership marker is invalid"));
    }
    Ok(())
}
