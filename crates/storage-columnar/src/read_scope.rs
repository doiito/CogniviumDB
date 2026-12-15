//! Admission for optional source-owned buffers in one parser operation.
use cognivium_common::{MemoryReservation, Result};

use crate::read_memory::ReadMemoryPool;
use crate::source::ByteSource;

/// A borrowed admission handle to the caller's original source-memory domain.
/// It cannot create or replace a parent, and retains no shared owner of its own.
#[derive(Debug, Clone, Copy)]
pub struct SourceReadMemory<'a> {
    pool: &'a ReadMemoryPool,
}

impl SourceReadMemory<'_> {
    /// Admit buffers and their heap owner before allocating or reading them.
    pub fn reserve_owned(&self, bytes: usize) -> Result<MemoryReservation> {
        self.pool.reserve_source_owned(bytes)
    }
}

pub(crate) fn with_read_scope<T>(
    source: &dyn ByteSource,
    memory: &ReadMemoryPool,
    read: impl FnOnce(&dyn ByteSource) -> Result<T>,
) -> Result<T> {
    #[cfg(feature = "metadata-read-scope")]
    if let Some(view) = source.read_scope(SourceReadMemory { pool: memory })? {
        if view.len() != source.len() {
            return Err(cognivium_common::StableError::new(
                "COLUMNAR_CORRUPT",
                "source read scope changed logical length",
            ));
        }
        return read(view.as_ref());
    }
    #[cfg(not(feature = "metadata-read-scope"))]
    let _ = memory;
    read(source)
}

#[cfg(all(test, feature = "metadata-read-scope"))]
mod tests;

#[cfg(all(test, not(feature = "metadata-read-scope")))]
mod disabled_tests {
    use super::*;
    use cognivium_common::SharedMemoryBudget;

    #[derive(Debug)]
    struct Original;
    impl ByteSource for Original {
        fn len(&self) -> u64 {
            3
        }
        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> std::io::Result<()> {
            let begin = offset as usize;
            output.copy_from_slice(&[1, 2, 3][begin..begin + output.len()]);
            Ok(())
        }
        fn read_scope<'a>(
            &'a self,
            _: SourceReadMemory<'_>,
        ) -> Result<Option<Box<dyn ByteSource + 'a>>> {
            panic!("disabled feature must not call source factory");
        }
    }

    #[test]
    fn scope_disabled_feature_never_calls_factory_or_adds_source_charge() {
        let parent = SharedMemoryBudget::new(1);
        let memory = ReadMemoryPool::new(&parent);
        with_read_scope(&Original, &memory, |view| {
            let mut output = [0; 2];
            view.read_exact_at(1, &mut output).unwrap();
            assert_eq!(output, [2, 3]);
            Ok(())
        })
        .unwrap();
        assert_eq!(parent.usage().used, 0);
        assert_eq!(parent.usage().peak, 0);
    }
}
