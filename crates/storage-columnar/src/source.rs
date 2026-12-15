use std::fmt::Debug;
use std::io::{Error, ErrorKind};
use std::ops::{Deref, Range};
use std::sync::Arc;

use cognivium_common::io_errors::stable_io_error;
use cognivium_common::positioned_io::PositionedRead;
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

    /// Opt in to a single bounded read of adjacent complete groups during
    /// an eager full scan. Only immutable sources that admit the combined
    /// request under their original operation and byte limits may opt in.
    fn contiguous_scan_limit(&self) -> usize {
        0
    }

    /// Recheck deadlines and operation validity before consuming another
    /// group from the same read. No additional bytes are transferred here.
    fn check_buffered_scan_group(&self) -> std::io::Result<()> {
        Ok(())
    }

    /// Optional complete physical backing, without namespace/KMS/allocation.
    /// The raw input must expose real EOF and perform no resource admission;
    /// callers govern each read with their original operation account.
    /// Logical plaintext bytes and physical ciphertext bytes are distinct.
    /// Capability and length remain stable for this immutable source's life.
    fn physical_backup_input(&self) -> Option<PhysicalBackupInput<'_>> {
        None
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

    /// Optional operation-local immutable view in the same logical coordinates.
    /// All extra owned heap must use `memory`; unsupported sources return None.
    /// The caller destroys the view before retaining the original source. A
    /// fresh operation creates a fresh view, never a cross-request data cache.
    fn read_scope<'a>(
        &'a self,
        _memory: crate::SourceReadMemory<'_>,
    ) -> Result<Option<Box<dyn ByteSource + 'a>>> {
        Ok(None)
    }
}

#[cfg(test)]
mod physical_backup_tests;

#[derive(Clone, Copy)]
pub struct PhysicalBackupInput<'a> {
    pub input: &'a dyn PositionedRead,
    pub bytes: u64,
}

impl Debug for PhysicalBackupInput<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PhysicalBackupInput")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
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

impl GovernedSourceBytes<'_> {
    /// Move only a buffer fully covered by the destination reservation.
    /// The source reservation remains live until this owner is dropped.
    pub(crate) fn take_for_extent(&mut self, extent: &MemoryReservation) -> Option<Vec<u8>> {
        match &mut self.bytes {
            SourceBytes::Owned(buffer)
                if buffer.len() == extent.bytes() && buffer.capacity() == buffer.len() =>
            {
                Some(std::mem::take(buffer))
            }
            _ => None,
        }
    }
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
        "BYTE_SOURCE_CORRUPT" => StableError::new("COLUMNAR_CORRUPT", error.message),
        _ => error,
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

pub(crate) fn source_io_error(error: std::io::Error) -> StableError {
    let raw_unexpected_eof = error.kind() == ErrorKind::UnexpectedEof
        && error
            .get_ref()
            .and_then(|source| source.downcast_ref::<StableError>())
            .is_none();
    if raw_unexpected_eof {
        return corrupt(format!(
            "byte source ended before its declared length: {error}"
        ));
    }
    stable_io_error("BYTE_SOURCE_IO", error)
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
    fn transfer_requires_owned_input_and_exact_destination_charge() {
        let parent = SharedMemoryBudget::new(1024);
        let memory = ReadMemoryPool::new(&parent);
        let bytes = [1, 2, 3, 4];
        let full = memory.reserve_lazy_extent(4).unwrap();
        let short = memory.reserve_lazy_extent(3).unwrap();
        let mut borrowed = GovernedSourceBytes {
            bytes: SourceBytes::Borrowed(&bytes),
            _reservation: None,
        };
        assert!(borrowed.take_for_extent(&full).is_none());
        assert_eq!(&*borrowed, &bytes);
        let mut spare = Vec::with_capacity(8);
        spare.extend_from_slice(&bytes);
        let mut oversized = GovernedSourceBytes {
            bytes: SourceBytes::Owned(spare),
            _reservation: Some(memory.reserve_source(8).unwrap()),
        };
        assert!(oversized.take_for_extent(&full).is_none());
        assert_eq!(&*oversized, &bytes);
        drop(oversized);
        let src = CountingSource {
            bytes: bytes.to_vec(),
            calls: AtomicU64::new(0),
        };
        let mut owned = read_source_bytes_governed(&src, 0, 4, &memory).unwrap();
        assert!(owned.take_for_extent(&short).is_none());
        let addr = owned.as_ptr();
        let output = owned.take_for_extent(&full).unwrap();
        assert_eq!(output.as_ptr(), addr);
        assert_eq!(output, bytes);
        assert_eq!(memory.usage().source.used, 4);
        drop(owned);
        assert_eq!(memory.usage().source.used, 0);
        drop(output);
        drop((full, short));
        assert_eq!(parent.usage().used, 0);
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

    #[test]
    fn source_io_preserves_nested_stable_admission_failures() {
        let stable = StableError::new("IO_OPERATION_LIMIT", "fixed operation allowance");
        let mapped = source_io_error(std::io::Error::other(stable.clone()));
        assert_eq!(mapped, stable);
        assert_eq!(columnar_source_error(mapped), stable);
    }

    #[test]
    fn source_io_classifies_raw_short_reads_without_flattening_stable_errors() {
        let mapped = source_io_error(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "short source read",
        ));
        assert_eq!(mapped.code, "BYTE_SOURCE_CORRUPT");
        assert!(!mapped.retryable);
        assert_eq!(columnar_source_error(mapped).code, "COLUMNAR_CORRUPT");

        let stable = StableError {
            code: "IO_OPERATION_DEADLINE".into(),
            message: "read deadline expired".into(),
            retryable: true,
        };
        let mapped = source_io_error(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            stable.clone(),
        ));
        assert_eq!(mapped, stable);
    }

    #[test]
    fn columnar_source_classifies_structure_without_flattening_operations() {
        let corrupt = columnar_source_error(StableError::new(
            "BYTE_SOURCE_CORRUPT",
            "invalid source range",
        ));
        assert_eq!(corrupt.code, "COLUMNAR_CORRUPT");
        assert!(!corrupt.retryable);

        let retryable = StableError {
            code: "DEVICE_CAPACITY_IO".into(),
            message: "capacity temporarily unavailable".into(),
            retryable: true,
        };
        assert_eq!(columnar_source_error(retryable.clone()), retryable);

        let ordinary = source_io_error(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "denied",
        ));
        assert_eq!(ordinary.code, "BYTE_SOURCE_IO");
        assert!(!ordinary.retryable);
        assert_eq!(columnar_source_error(ordinary.clone()), ordinary);
    }
}
