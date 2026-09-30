use std::ops::Range;

use cognivium_common::Result;

use crate::error::corrupt;

pub(crate) struct IntegrityLayout {
    pub(crate) header_bytes: usize,
    pub(crate) payload_digest: Range<usize>,
    pub(crate) payload_crc: usize,
    pub(crate) file_digest: Range<usize>,
    pub(crate) header_crc: usize,
    pub(crate) domain: &'static [u8],
}

pub(crate) fn seal(bytes: &mut [u8], layout: &IntegrityLayout) -> Result<()> {
    validate_layout(bytes, layout)?;
    let payload_digest = blake3::hash(&bytes[layout.header_bytes..]);
    bytes[layout.payload_digest.clone()].copy_from_slice(payload_digest.as_bytes());
    let payload_crc = crc32fast::hash(&bytes[layout.header_bytes..]);
    put_u32(bytes, layout.payload_crc, payload_crc);
    let digest = canonical_digest(bytes, layout)?;
    bytes[layout.file_digest.clone()].copy_from_slice(&digest);
    let header_crc = header_crc(bytes, layout)?;
    put_u32(bytes, layout.header_crc, header_crc);
    Ok(())
}

pub(crate) fn verify(bytes: &[u8], layout: &IntegrityLayout) -> Result<()> {
    validate_layout(bytes, layout)?;
    if read_u32(bytes, layout.header_crc)? != header_crc(bytes, layout)? {
        return Err(corrupt("fixed wire header CRC is invalid"));
    }
    let payload = &bytes[layout.header_bytes..];
    if read_u32(bytes, layout.payload_crc)? != crc32fast::hash(payload)
        || bytes[layout.payload_digest.clone()] != *blake3::hash(payload).as_bytes()
    {
        return Err(corrupt("fixed wire payload integrity is invalid"));
    }
    if bytes[layout.file_digest.clone()] != canonical_digest(bytes, layout)? {
        return Err(corrupt("fixed wire file digest is invalid"));
    }
    Ok(())
}

fn validate_layout(bytes: &[u8], layout: &IntegrityLayout) -> Result<()> {
    if layout.header_bytes > bytes.len()
        || layout.payload_digest.end > layout.header_bytes
        || layout.payload_digest.len() != 32
        || layout
            .payload_crc
            .checked_add(4)
            .is_none_or(|end| end > layout.header_bytes)
        || layout.file_digest.end > layout.header_bytes
        || layout.file_digest.len() != 32
        || layout
            .header_crc
            .checked_add(4)
            .is_none_or(|end| end > layout.header_bytes)
    {
        return Err(corrupt("fixed wire integrity layout is invalid"));
    }
    Ok(())
}

fn canonical_digest(bytes: &[u8], layout: &IntegrityLayout) -> Result<[u8; 32]> {
    if layout.file_digest.end > bytes.len() || layout.header_crc + 4 > bytes.len() {
        return Err(corrupt("fixed wire digest region is out of bounds"));
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(layout.domain);
    hasher.update(&bytes[..layout.file_digest.start]);
    hasher.update(&[0_u8; 32]);
    hasher.update(&bytes[layout.file_digest.end..layout.header_crc]);
    hasher.update(&[0_u8; 4]);
    hasher.update(&bytes[layout.header_crc + 4..]);
    Ok(*hasher.finalize().as_bytes())
}

fn header_crc(bytes: &[u8], layout: &IntegrityLayout) -> Result<u32> {
    let header = bytes
        .get(..layout.header_bytes)
        .ok_or_else(|| corrupt("fixed wire header is truncated"))?;
    if layout.header_crc + 4 > header.len() {
        return Err(corrupt("fixed wire header CRC offset is invalid"));
    }
    let mut canonical = header.to_vec();
    canonical[layout.header_crc..layout.header_crc + 4].fill(0);
    Ok(crc32fast::hash(&canonical))
}

pub(crate) fn put_array_u64<const N: usize>(output: &mut [u8], offset: usize, values: [u64; N]) {
    for (index, value) in values.into_iter().enumerate() {
        put_u64(output, offset + index * 8, value);
    }
}

pub(crate) fn put_array_u32<const N: usize>(output: &mut [u8], offset: usize, values: [u32; N]) {
    for (index, value) in values.into_iter().enumerate() {
        put_u32(output, offset + index * 4, value);
    }
}

pub(crate) fn read_array_u64<const N: usize>(input: &[u8], offset: usize) -> Result<[u64; N]> {
    let mut values = [0_u64; N];
    for (index, value) in values.iter_mut().enumerate() {
        *value = read_u64(input, offset + index * 8)?;
    }
    Ok(values)
}

pub(crate) fn read_array_u32<const N: usize>(input: &[u8], offset: usize) -> Result<[u32; N]> {
    let mut values = [0_u32; N];
    for (index, value) in values.iter_mut().enumerate() {
        *value = read_u32(input, offset + index * 4)?;
    }
    Ok(values)
}

pub(crate) fn array<const N: usize>(input: &[u8], offset: usize) -> Result<[u8; N]> {
    input
        .get(offset..offset + N)
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| corrupt("fixed wire field is truncated"))
}

pub(crate) fn put_u16(output: &mut [u8], offset: usize, value: u16) {
    output[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_u32(output: &mut [u8], offset: usize, value: u32) {
    output[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_u64(output: &mut [u8], offset: usize, value: u64) {
    output[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_i32(output: &mut [u8], offset: usize, value: i32) {
    output[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

pub(crate) fn read_u16(input: &[u8], offset: usize) -> Result<u16> {
    input
        .get(offset..offset + 2)
        .and_then(|value| value.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| corrupt("fixed wire u16 field is truncated"))
}

pub(crate) fn read_u32(input: &[u8], offset: usize) -> Result<u32> {
    input
        .get(offset..offset + 4)
        .and_then(|value| value.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("fixed wire u32 field is truncated"))
}

pub(crate) fn read_u64(input: &[u8], offset: usize) -> Result<u64> {
    input
        .get(offset..offset + 8)
        .and_then(|value| value.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| corrupt("fixed wire u64 field is truncated"))
}

pub(crate) fn read_i32(input: &[u8], offset: usize) -> Result<i32> {
    input
        .get(offset..offset + 4)
        .and_then(|value| value.try_into().ok())
        .map(i32::from_le_bytes)
        .ok_or_else(|| corrupt("fixed wire i32 field is truncated"))
}
