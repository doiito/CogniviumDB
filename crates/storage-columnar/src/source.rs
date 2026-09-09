use std::fmt::Debug;
use std::io::{Error, ErrorKind};
use std::ops::{Deref, Range};
use std::sync::Arc;

use cognivium_common::{Result, StableError};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ByteSourceUsage {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub read_errors: u64,
}

pub trait ByteSource: Debug + Send + Sync {
    fn len(&self) -> u64;

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()>;

    fn resident_slice(&self, _offset: u64, _length: usize) -> Option<&[u8]> {
        None
    }

    fn backend_name(&self) -> &'static str {
        "custom"
    }

    fn usage(&self) -> ByteSourceUsage {
        ByteSourceUsage::default()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Debug, Clone)]
pub struct MemoryByteSource {
    bytes: Arc<[u8]>,
}

impl MemoryByteSource {
    pub fn new(bytes: Arc<[u8]>) -> Self {
        Self { bytes }
    }

    pub fn from_vec(bytes: Vec<u8>) -> Self {
        Self::new(Arc::from(bytes))
    }

    pub fn shared_bytes(&self) -> &Arc<[u8]> {
        &self.bytes
    }
}

impl ByteSource for MemoryByteSource {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        let start = usize::try_from(offset)
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "byte source offset overflow"))?;
        let end = start
            .checked_add(buffer.len())
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "byte source range overflow"))?;
        let source = self
            .bytes
            .get(start..end)
            .ok_or_else(|| Error::new(ErrorKind::UnexpectedEof, "byte source is truncated"))?;
        buffer.copy_from_slice(source);
        Ok(())
    }

    fn resident_slice(&self, offset: u64, length: usize) -> Option<&[u8]> {
        let start = usize::try_from(offset).ok()?;
        let end = start.checked_add(length)?;
        self.bytes.get(start..end)
    }

    fn backend_name(&self) -> &'static str {
        "memory"
    }
}

#[derive(Debug)]
pub enum SourceBytes<'a> {
    Borrowed(&'a [u8]),
    Owned(Vec<u8>),
}

impl SourceBytes<'_> {
    pub fn into_owned(self) -> Vec<u8> {
        match self {
            Self::Borrowed(bytes) => bytes.to_vec(),
            Self::Owned(bytes) => bytes,
        }
    }
}

impl Deref for SourceBytes<'_> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Owned(bytes) => bytes,
        }
    }
}

pub fn read_source_bytes(
    source: &dyn ByteSource,
    offset: u64,
    length: usize,
) -> Result<SourceBytes<'_>> {
    validate_source_range(source, offset, length)?;
    if let Some(bytes) = source.resident_slice(offset, length) {
        if bytes.len() != length {
            return Err(corrupt("byte source returned an invalid resident slice"));
        }
        return Ok(SourceBytes::Borrowed(bytes));
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit("byte source allocation exceeds the address space"))?;
    bytes.resize(length, 0);
    source
        .read_exact_at(offset, &mut bytes)
        .map_err(source_io_error)?;
    Ok(SourceBytes::Owned(bytes))
}

pub fn validate_source_region(source: &dyn ByteSource, region: &Range<u64>) -> Result<()> {
    if region.start > region.end || region.end > source.len() {
        return Err(corrupt("byte source region is outside its source"));
    }
    Ok(())
}

fn validate_source_range(source: &dyn ByteSource, offset: u64, length: usize) -> Result<()> {
    let length = u64::try_from(length).map_err(|_| limit("byte source length overflow"))?;
    let end = offset
        .checked_add(length)
        .ok_or_else(|| corrupt("byte source range overflow"))?;
    if end > source.len() {
        return Err(corrupt("byte source is truncated"));
    }
    Ok(())
}

fn source_io_error(error: std::io::Error) -> StableError {
    StableError::new("BYTE_SOURCE_IO", error.to_string())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("BYTE_SOURCE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("BYTE_SOURCE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_source_checks_eof_and_offset_overflow_before_access() {
        let source = MemoryByteSource::from_vec(vec![1, 2, 3, 4]);
        assert_eq!(&*read_source_bytes(&source, 1, 2).unwrap(), &[2, 3]);
        assert_eq!(
            read_source_bytes(&source, 3, 2).unwrap_err().code,
            "BYTE_SOURCE_CORRUPT"
        );
        assert_eq!(
            read_source_bytes(&source, u64::MAX, 2).unwrap_err().code,
            "BYTE_SOURCE_CORRUPT"
        );
        let reversed = Range { start: 3, end: 2 };
        assert_eq!(
            validate_source_region(&source, &reversed).unwrap_err().code,
            "BYTE_SOURCE_CORRUPT"
        );
    }
}
