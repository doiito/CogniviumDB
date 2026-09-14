use std::fmt::Debug;
use std::io::{Error, ErrorKind};
use std::ops::{Deref, Range};
use std::sync::Arc;

use cognivium_common::positioned_io::PositionedReadReceipt;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_common::{MemoryReservation, Result, StableError};

use crate::read_memory::ReadMemoryPool;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ByteSourceUsage {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub read_errors: u64,
    pub backend_calls: u64,
    pub backend_interrupts: u64,
    pub backend_short_progress: u64,
}

pub trait ByteSource: Debug + Send + Sync {
    fn len(&self) -> u64;

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()>;

    fn read_exact_at_observed(
        &self,
        offset: u64,
        buffer: &mut [u8],
        observer: &ReadOperationObserver,
    ) -> std::io::Result<()> {
        let requested = buffer.len();
        let result = self.read_exact_at(offset, buffer);
        observer.record_source(
            requested,
            if result.is_ok() {
                u64::try_from(requested).unwrap_or(u64::MAX)
            } else {
                0
            },
            result.is_err(),
            None,
        );
        result
    }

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

    fn read_exact_at_observed(
        &self,
        offset: u64,
        buffer: &mut [u8],
        observer: &ReadOperationObserver,
    ) -> std::io::Result<()> {
        let requested = buffer.len();
        let result = self.read_exact_at(offset, buffer);
        observer.record_source(
            requested,
            if result.is_ok() {
                u64::try_from(requested).unwrap_or(u64::MAX)
            } else {
                0
            },
            result.is_err(),
            Some(PositionedReadReceipt::default()),
        );
        result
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

#[derive(Debug)]
pub(crate) struct GovernedSourceBytes<'a> {
    bytes: SourceBytes<'a>,
    _reservation: Option<MemoryReservation>,
}

impl Deref for GovernedSourceBytes<'_> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.bytes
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

pub(crate) fn read_source_bytes_governed<'a>(
    source: &'a dyn ByteSource,
    offset: u64,
    length: usize,
    memory: &ReadMemoryPool,
) -> Result<GovernedSourceBytes<'a>> {
    validate_source_range(source, offset, length)?;
    if let Some(bytes) = source.resident_slice(offset, length) {
        if bytes.len() != length {
            return Err(corrupt("byte source returned an invalid resident slice"));
        }
        return Ok(GovernedSourceBytes {
            bytes: SourceBytes::Borrowed(bytes),
            _reservation: None,
        });
    }
    let reservation = memory.reserve_source(length)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit("byte source allocation exceeds the address space"))?;
    bytes.resize(length, 0);
    source
        .read_exact_at(offset, &mut bytes)
        .map_err(source_io_error)?;
    Ok(GovernedSourceBytes {
        bytes: SourceBytes::Owned(bytes),
        _reservation: Some(reservation),
    })
}

pub(crate) fn read_source_bytes_governed_observed<'a>(
    source: &'a dyn ByteSource,
    offset: u64,
    length: usize,
    memory: &ReadMemoryPool,
    observer: &ReadOperationObserver,
) -> Result<GovernedSourceBytes<'a>> {
    validate_source_range(source, offset, length)?;
    if let Some(bytes) = source.resident_slice(offset, length) {
        if bytes.len() != length {
            return Err(corrupt("byte source returned an invalid resident slice"));
        }
        observer.record_resident(length);
        return Ok(GovernedSourceBytes {
            bytes: SourceBytes::Borrowed(bytes),
            _reservation: None,
        });
    }
    let reservation = memory.reserve_source(length)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit("byte source allocation exceeds the address space"))?;
    bytes.resize(length, 0);
    source
        .read_exact_at_observed(offset, &mut bytes, observer)
        .map_err(source_io_error)?;
    Ok(GovernedSourceBytes {
        bytes: SourceBytes::Owned(bytes),
        _reservation: Some(reservation),
    })
}

/// Builds one governed contiguous buffer when a validated prefix was already read.
///
/// File-backed callers avoid reading the prefix twice. Resident sources still lend
/// the complete immutable slice so their ownership and accounting remain unchanged.
pub(crate) fn read_source_bytes_governed_with_prefix<'a>(
    source: &'a dyn ByteSource,
    offset: u64,
    length: usize,
    prefix: &[u8],
    memory: &ReadMemoryPool,
) -> Result<GovernedSourceBytes<'a>> {
    validate_source_range(source, offset, length)?;
    if prefix.len() > length {
        return Err(corrupt("byte source prefix exceeds requested range"));
    }
    if let Some(bytes) = source.resident_slice(offset, length) {
        if bytes.len() != length || !bytes.starts_with(prefix) {
            return Err(corrupt(
                "byte source returned an inconsistent resident prefix",
            ));
        }
        return Ok(GovernedSourceBytes {
            bytes: SourceBytes::Borrowed(bytes),
            _reservation: None,
        });
    }
    let reservation = memory.reserve_source(length)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit("byte source allocation exceeds the address space"))?;
    bytes.resize(length, 0);
    bytes[..prefix.len()].copy_from_slice(prefix);
    let tail_offset = offset
        .checked_add(u64::try_from(prefix.len()).map_err(|_| limit("byte source prefix overflow"))?)
        .ok_or_else(|| corrupt("byte source prefix offset overflow"))?;
    source
        .read_exact_at(tail_offset, &mut bytes[prefix.len()..])
        .map_err(source_io_error)?;
    Ok(GovernedSourceBytes {
        bytes: SourceBytes::Owned(bytes),
        _reservation: Some(reservation),
    })
}

/// Observed variant of a governed prefix read. Only the unread tail is
/// reported as new source work, including for resident sources.
pub(crate) fn read_source_bytes_governed_with_prefix_observed<'a>(
    source: &'a dyn ByteSource,
    offset: u64,
    length: usize,
    prefix: &[u8],
    memory: &ReadMemoryPool,
    observer: &ReadOperationObserver,
) -> Result<GovernedSourceBytes<'a>> {
    validate_source_range(source, offset, length)?;
    if prefix.len() > length {
        return Err(corrupt("byte source prefix exceeds requested range"));
    }
    if let Some(bytes) = source.resident_slice(offset, length) {
        if bytes.len() != length || !bytes.starts_with(prefix) {
            return Err(corrupt(
                "byte source returned an inconsistent resident prefix",
            ));
        }
        observer.record_resident(length - prefix.len());
        return Ok(GovernedSourceBytes {
            bytes: SourceBytes::Borrowed(bytes),
            _reservation: None,
        });
    }
    let reservation = memory.reserve_source(length)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit("byte source allocation exceeds the address space"))?;
    bytes.resize(length, 0);
    bytes[..prefix.len()].copy_from_slice(prefix);
    let tail_offset = offset
        .checked_add(u64::try_from(prefix.len()).map_err(|_| limit("byte source prefix overflow"))?)
        .ok_or_else(|| corrupt("byte source prefix offset overflow"))?;
    source
        .read_exact_at_observed(tail_offset, &mut bytes[prefix.len()..], observer)
        .map_err(source_io_error)?;
    Ok(GovernedSourceBytes {
        bytes: SourceBytes::Owned(bytes),
        _reservation: Some(reservation),
    })
}

pub(crate) fn columnar_source_error(error: StableError) -> StableError {
    match error.code.as_str() {
        "BYTE_SOURCE_LIMIT" => StableError::new("COLUMNAR_LIMIT", error.message),
        "COLUMNAR_READ_MEMORY" => error,
        _ => StableError::new("COLUMNAR_CORRUPT", error.message),
    }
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
    use std::sync::atomic::{AtomicU64, Ordering};

    use cognivium_common::SharedMemoryBudget;

    use super::*;
    use crate::read_memory::ReadMemoryPool;

    #[derive(Debug)]
    struct CountingSource {
        bytes: Vec<u8>,
        calls: AtomicU64,
    }

    impl ByteSource for CountingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let start = usize::try_from(offset).unwrap();
            buffer.copy_from_slice(&self.bytes[start..start + buffer.len()]);
            Ok(())
        }
    }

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

    #[test]
    fn governed_owned_read_admits_before_io_and_releases_with_bytes() {
        let parent = SharedMemoryBudget::new(16);
        let memory = ReadMemoryPool::new(&parent);
        let source = CountingSource {
            bytes: vec![7; 16],
            calls: AtomicU64::new(0),
        };
        let competing = parent.reserve(1).unwrap();
        let error = read_source_bytes_governed(&source, 0, 16, &memory).unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert!(error.retryable);
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        assert_eq!(memory.usage().source_rejections, 1);
        drop(competing);

        let bytes = read_source_bytes_governed(&source, 0, 16, &memory).unwrap();
        assert_eq!(&*bytes, &[7; 16]);
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert_eq!(memory.usage().source.used, 16);
        drop(bytes);
        assert_eq!(memory.usage().source.used, 0);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn governed_resident_slice_has_no_duplicate_source_charge() {
        let parent = SharedMemoryBudget::new(1);
        let memory = ReadMemoryPool::new(&parent);
        let source = MemoryByteSource::from_vec(vec![1, 2, 3, 4]);
        let bytes = read_source_bytes_governed(&source, 1, 2, &memory).unwrap();
        assert_eq!(&*bytes, &[2, 3]);
        assert_eq!(memory.usage().source.used, 0);
        assert_eq!(memory.usage().source.peak, 0);
        assert_eq!(parent.usage().peak, 0);
    }

    #[test]
    fn governed_prefixed_read_uses_one_tail_call_and_one_exact_charge() {
        let parent = SharedMemoryBudget::new(16);
        let memory = ReadMemoryPool::new(&parent);
        let source = CountingSource {
            bytes: (0..16).collect(),
            calls: AtomicU64::new(0),
        };
        let bytes =
            read_source_bytes_governed_with_prefix(&source, 0, 16, &[0, 1, 2, 3], &memory).unwrap();
        assert_eq!(&*bytes, &(0..16).collect::<Vec<_>>());
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert_eq!(memory.usage().source.used, 16);
        drop(bytes);
        assert_eq!(memory.usage().source.used, 0);

        let competing = parent.reserve(1).unwrap();
        let error =
            read_source_bytes_governed_with_prefix(&source, 0, 16, &[0], &memory).unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        drop(competing);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn resident_prefixed_read_rejects_a_changed_prefix_without_charge() {
        let parent = SharedMemoryBudget::new(1);
        let memory = ReadMemoryPool::new(&parent);
        let source = MemoryByteSource::from_vec(vec![1, 2, 3, 4]);
        assert_eq!(
            read_source_bytes_governed_with_prefix(&source, 0, 4, &[9], &memory)
                .unwrap_err()
                .code,
            "BYTE_SOURCE_CORRUPT"
        );
        assert_eq!(parent.usage().peak, 0);
    }
}
