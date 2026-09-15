use cognivium_common::Result;
use cognivium_common::read_observer::ReadOperationObserver;

use crate::model::ColumnarLimits;
use crate::read_memory::ReadMemoryPool;
use crate::source::{
    ByteSource, GovernedSourceBytes, columnar_source_error, read_source_bytes_governed_observed,
};

/// A deliberately small first threshold. Larger extents require physical-HDD
/// evidence because they trade fewer seeks for extra bytes and memory.
pub(crate) const MAX_COALESCED_TYPED_PACK_BYTES: usize = 64 * 1024;

pub(super) fn read_coalesced_pack<'a>(
    source: &'a dyn ByteSource,
    physical: u64,
    encoded_bytes: usize,
    limits: &ColumnarLimits,
    memory: &ReadMemoryPool,
    observer: &ReadOperationObserver,
) -> Result<Option<GovernedSourceBytes<'a>>> {
    if encoded_bytes > MAX_COALESCED_TYPED_PACK_BYTES
        || encoded_bytes > limits.max_read_extent_bytes
    {
        return Ok(None);
    }
    read_source_bytes_governed_observed(source, physical, encoded_bytes, memory, observer)
        .map(Some)
        .map_err(columnar_source_error)
}

#[cfg(test)]
mod tests {
    use std::io::{Error, ErrorKind};
    use std::sync::atomic::{AtomicU64, Ordering};

    use cognivium_common::SharedMemoryBudget;

    use super::*;

    #[derive(Debug)]
    struct NonResidentSource {
        bytes: Vec<u8>,
        calls: AtomicU64,
    }

    impl NonResidentSource {
        fn new(bytes: usize) -> Self {
            Self {
                bytes: vec![0x5a; bytes],
                calls: AtomicU64::new(0),
            }
        }
    }

    impl ByteSource for NonResidentSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let start = usize::try_from(offset)
                .map_err(|_| Error::new(ErrorKind::InvalidInput, "offset overflow"))?;
            let end = start
                .checked_add(buffer.len())
                .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "range overflow"))?;
            let bytes = self
                .bytes
                .get(start..end)
                .ok_or_else(|| Error::new(ErrorKind::UnexpectedEof, "truncated source"))?;
            buffer.copy_from_slice(bytes);
            Ok(())
        }
    }

    #[test]
    fn coalescing_threshold_is_architecture_independent() {
        assert_eq!(MAX_COALESCED_TYPED_PACK_BYTES, 65_536);
        let limits = ColumnarLimits::default();
        assert!(MAX_COALESCED_TYPED_PACK_BYTES <= limits.max_read_extent_bytes);
    }

    #[test]
    fn exact_threshold_is_one_governed_read_and_releases_memory() {
        let source = NonResidentSource::new(MAX_COALESCED_TYPED_PACK_BYTES);
        let budget = SharedMemoryBudget::new(MAX_COALESCED_TYPED_PACK_BYTES);
        let memory = ReadMemoryPool::new(&budget);
        let observer = ReadOperationObserver::new();
        let bytes = read_coalesced_pack(
            &source,
            0,
            MAX_COALESCED_TYPED_PACK_BYTES,
            &ColumnarLimits::default(),
            &memory,
            &observer,
        )
        .unwrap()
        .unwrap();

        assert_eq!(bytes.len(), MAX_COALESCED_TYPED_PACK_BYTES);
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert_eq!(budget.usage().used, MAX_COALESCED_TYPED_PACK_BYTES);
        drop(bytes);
        assert_eq!(budget.usage().used, 0);
    }

    #[test]
    fn threshold_and_configured_extent_are_hard_upper_bounds() {
        let source = NonResidentSource::new(MAX_COALESCED_TYPED_PACK_BYTES + 1);
        let budget = SharedMemoryBudget::new(MAX_COALESCED_TYPED_PACK_BYTES + 1);
        let memory = ReadMemoryPool::new(&budget);
        let observer = ReadOperationObserver::new();
        let over_threshold = read_coalesced_pack(
            &source,
            0,
            MAX_COALESCED_TYPED_PACK_BYTES + 1,
            &ColumnarLimits::default(),
            &memory,
            &observer,
        )
        .unwrap();
        assert!(over_threshold.is_none());

        let limits = ColumnarLimits {
            max_read_extent_bytes: 32 * 1024,
            ..ColumnarLimits::default()
        };
        let over_extent = read_coalesced_pack(
            &source,
            0,
            limits.max_read_extent_bytes + 1,
            &limits,
            &memory,
            &observer,
        )
        .unwrap();
        assert!(over_extent.is_none());
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        assert_eq!(budget.usage().used, 0);
    }

    #[test]
    fn memory_admission_precedes_non_resident_io() {
        let source = NonResidentSource::new(MAX_COALESCED_TYPED_PACK_BYTES);
        let budget = SharedMemoryBudget::new(MAX_COALESCED_TYPED_PACK_BYTES - 1);
        let memory = ReadMemoryPool::new(&budget);
        let observer = ReadOperationObserver::new();
        let error = read_coalesced_pack(
            &source,
            0,
            MAX_COALESCED_TYPED_PACK_BYTES,
            &ColumnarLimits::default(),
            &memory,
            &observer,
        )
        .unwrap_err();

        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        assert_eq!(budget.usage().used, 0);
    }
}
