use std::io;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;

use super::{corrupt, limit};

pub(crate) fn put_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn overwrite_u32(output: &mut [u8], offset: usize, value: u32) -> Result<()> {
    let value_at = output
        .get_mut(offset..offset.saturating_add(4))
        .ok_or_else(|| corrupt("u32 patch is outside its buffer"))?;
    value_at.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

pub(crate) fn read_source<const N: usize>(
    source: &dyn ArtifactByteSource,
    offset: u64,
) -> Result<[u8; N]> {
    let end = offset
        .checked_add(N as u64)
        .ok_or_else(|| corrupt("artifact range overflow"))?;
    if end > source.len() {
        return Err(corrupt("artifact source is truncated"));
    }
    let mut output = [0_u8; N];
    source
        .read_exact_at(offset, &mut output)
        .map_err(source_error)?;
    Ok(output)
}

pub(crate) fn read_source_vec(
    source: &dyn ArtifactByteSource,
    offset: u64,
    length: usize,
) -> Result<Vec<u8>> {
    let end = offset
        .checked_add(u64::try_from(length).map_err(|_| limit("range length overflow"))?)
        .ok_or_else(|| corrupt("artifact range overflow"))?;
    if end > source.len() {
        return Err(corrupt("artifact source is truncated"));
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(length)
        .map_err(|_| limit("artifact range allocation failed"))?;
    output.resize(length, 0);
    source
        .read_exact_at(offset, &mut output)
        .map_err(source_error)?;
    Ok(output)
}

pub(crate) fn source_error(value: io::Error) -> StableError {
    if let Some(stable) = value
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        stable.clone()
    } else {
        StableError::new("PAGED_FULLTEXT_IO", value.to_string())
    }
}

pub(crate) struct SliceReader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> SliceReader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    pub(crate) fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| corrupt("format range overflow"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("format is truncated"))?;
        self.position = end;
        Ok(value)
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?
                .try_into()
                .map_err(|_| corrupt("invalid u16"))?,
        ))
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| corrupt("invalid u32"))?,
        ))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| corrupt("invalid u64"))?,
        ))
    }

    pub(crate) fn finish(self) -> Result<()> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt("format has trailing bytes"))
        }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.position)
    }
}

pub(crate) fn key_digest(kind: u8, tenant: &str, value: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&[kind]);
    hasher.update(&(tenant.len() as u64).to_le_bytes());
    hasher.update(tenant.as_bytes());
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value.as_bytes());
    *hasher.finalize().as_bytes()
}

pub(crate) fn put_var_u32(output: &mut Vec<u8>, mut value: u32) {
    while value >= 0x80 {
        output.push((value as u8) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

pub(crate) fn read_var_u32(reader: &mut SliceReader<'_>) -> Result<u32> {
    let mut value = 0_u32;
    for shift in (0..35).step_by(7) {
        let byte = reader.u8()?;
        if shift == 28 && byte > 0x0f {
            return Err(corrupt("varint overflows u32"));
        }
        value |= u32::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(corrupt("varint is unterminated"))
}
