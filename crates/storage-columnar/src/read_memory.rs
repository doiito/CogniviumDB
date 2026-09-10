use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};

#[derive(Debug, Clone)]
pub(crate) struct ReadMemoryPool {
    source: MemoryDomain,
    lazy_extent: MemoryDomain,
    lazy_decode: MemoryDomain,
}

#[derive(Debug, Clone)]
struct MemoryDomain {
    budget: SharedMemoryBudget,
    rejections: Arc<AtomicU64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadMemoryUsage {
    pub source: MemoryUsage,
    pub source_rejections: u64,
    pub lazy_extent: MemoryUsage,
    pub lazy_extent_rejections: u64,
    pub lazy_decode: MemoryUsage,
    pub lazy_decode_rejections: u64,
}

impl ReadMemoryPool {
    pub(crate) fn new(parent: &SharedMemoryBudget) -> Self {
        let limit = parent.usage().limit;
        Self {
            source: MemoryDomain::new(parent.child(limit)),
            lazy_extent: MemoryDomain::new(parent.child(limit)),
            lazy_decode: MemoryDomain::new(parent.child(limit)),
        }
    }

    pub(crate) fn reserve_source(&self, bytes: usize) -> Result<MemoryReservation> {
        self.source.reserve(bytes, "source buffer")
    }

    pub(crate) fn reserve_lazy_extent(&self, bytes: usize) -> Result<MemoryReservation> {
        self.lazy_extent.reserve(bytes, "lazy decoded extent")
    }

    pub(crate) fn reserve_lazy_decode(&self, bytes: usize) -> Result<MemoryReservation> {
        self.lazy_decode.reserve(bytes, "lazy decode scratch")
    }

    pub(crate) fn usage(&self) -> ReadMemoryUsage {
        ReadMemoryUsage {
            source: self.source.budget.usage(),
            source_rejections: self.source.rejections.load(Ordering::Relaxed),
            lazy_extent: self.lazy_extent.budget.usage(),
            lazy_extent_rejections: self.lazy_extent.rejections.load(Ordering::Relaxed),
            lazy_decode: self.lazy_decode.budget.usage(),
            lazy_decode_rejections: self.lazy_decode.rejections.load(Ordering::Relaxed),
        }
    }
}

impl MemoryDomain {
    fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            rejections: Arc::new(AtomicU64::new(0)),
        }
    }

    fn reserve(&self, bytes: usize, purpose: &str) -> Result<MemoryReservation> {
        self.budget.reserve(bytes).map_err(|error| {
            self.rejections.fetch_add(1, Ordering::Relaxed);
            StableError {
                code: "COLUMNAR_READ_MEMORY".into(),
                message: format!("columnar {purpose} admission failed: {}", error.message),
                retryable: error.retryable,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn domains_compete_through_one_parent_and_release_exactly() {
        let parent = SharedMemoryBudget::new(256);
        let pool = ReadMemoryPool::new(&parent);
        let source = pool.reserve_source(96).unwrap();
        let extent = pool.reserve_lazy_extent(96).unwrap();
        assert_eq!(parent.usage().used, 192);

        let error = pool.reserve_lazy_decode(96).unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert!(error.retryable);
        let usage = pool.usage();
        assert_eq!(usage.lazy_decode_rejections, 1);
        assert_eq!(usage.lazy_decode.used, 0);
        assert!(parent.usage().peak <= parent.usage().limit);

        drop(source);
        let decode = pool.reserve_lazy_decode(96).unwrap();
        assert_eq!(parent.usage().used, 192);
        drop(extent);
        drop(decode);
        let usage = pool.usage();
        assert_eq!(parent.usage().used, 0);
        assert_eq!(usage.source.used, 0);
        assert_eq!(usage.lazy_extent.used, 0);
        assert_eq!(usage.lazy_decode.used, 0);
    }

    #[test]
    fn unwind_releases_every_ancestor() {
        let parent = SharedMemoryBudget::new(128);
        let pool = ReadMemoryPool::new(&parent);
        let panic = std::panic::catch_unwind(|| {
            let _reservation = pool.reserve_lazy_extent(128).unwrap();
            panic!("cancelled read")
        });
        assert!(panic.is_err());
        assert_eq!(parent.usage().used, 0);
        assert_eq!(pool.usage().lazy_extent.used, 0);
    }
}
