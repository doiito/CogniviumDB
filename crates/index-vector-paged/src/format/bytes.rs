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
    let target = output
        .get_mut(offset..offset + 4)
        .ok_or_else(|| corrupt("format u32 patch is outside its buffer"))?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

pub(crate) fn read_source<const N: usize>(
    source: &dyn ArtifactByteSource,
    offset: u64,
) -> Result<[u8; N]> {
    let end = offset
        .checked_add(N as u64)
        .ok_or_else(|| corrupt("artifact source range overflow"))?;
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
        .checked_add(u64::try_from(length).map_err(|_| limit("source length overflow"))?)
        .ok_or_else(|| corrupt("artifact source range overflow"))?;
    if end > source.len() {
        return Err(corrupt("artifact source is truncated"));
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(length)
        .map_err(|_| limit("artifact source allocation failed"))?;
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
        return stable.clone();
    }
    StableError::new("PAGED_VECTOR_IO", value.to_string())
}

pub(crate) fn tenant_digest(tenant: &str) -> [u8; 32] {
    *blake3::hash(tenant.as_bytes()).as_bytes()
}

pub(crate) fn resource_digest(resource: &str) -> [u8; 32] {
    *blake3::hash(resource.as_bytes()).as_bytes()
}

pub(crate) struct SliceReader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> SliceReader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.position)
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
}
