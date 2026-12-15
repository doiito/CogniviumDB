use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};

#[derive(Debug, Clone)]
pub(crate) struct ReadMemoryPool {
    inner: Arc<MemoryDomains>,
}

#[derive(Debug)]
struct MemoryDomains {
    source: MemoryDomain,
    lazy_extent: MemoryDomain,
    lazy_decode: MemoryDomain,
    directory_pages: MemoryDomain,
    directory: MemoryDomain,
    directory_scratch: MemoryDomain,
}

#[derive(Debug)]
struct MemoryDomain {
    budget: SharedMemoryBudget,
    rejections: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadMemoryUsage {
    pub source: MemoryUsage,
    pub source_rejections: u64,
    pub lazy_extent: MemoryUsage,
    pub lazy_extent_rejections: u64,
    pub lazy_decode: MemoryUsage,
    pub lazy_decode_rejections: u64,
    pub directory_pages: MemoryUsage,
    pub directory_pages_rejections: u64,
    pub directory: MemoryUsage,
    pub directory_rejections: u64,
    pub directory_scratch: MemoryUsage,
    pub directory_scratch_rejections: u64,
}

impl ReadMemoryPool {
    pub(crate) fn new(parent: &SharedMemoryBudget) -> Self {
        let limit = parent.usage().limit;
        Self {
            inner: Arc::new(MemoryDomains {
                source: MemoryDomain::new(parent.child(limit)),
                lazy_extent: MemoryDomain::new(parent.child(limit)),
                lazy_decode: MemoryDomain::new(parent.child(limit)),
                directory_pages: MemoryDomain::new(parent.child(limit)),
                directory: MemoryDomain::new(parent.child(limit)),
                directory_scratch: MemoryDomain::new(parent.child(limit)),
            }),
        }
    }

    /// Planning hint only. The source and each decoder still reserve normally.
    pub(crate) fn available_source_bytes(&self) -> usize {
        self.inner.source.budget.available_bytes()
    }

    pub(crate) fn reserve_source(&self, bytes: usize) -> Result<MemoryReservation> {
        self.inner.source.reserve(bytes, "source buffer")
    }

    pub(crate) fn reserve_source_owned(&self, bytes: usize) -> Result<MemoryReservation> {
        self.inner.source.reserve_owned(bytes, "source scope")
    }

    pub(crate) fn reserve_lazy_extent(&self, bytes: usize) -> Result<MemoryReservation> {
        self.inner.lazy_extent.reserve(bytes, "lazy decoded extent")
    }

    pub(crate) fn reserve_lazy_decode(&self, bytes: usize) -> Result<MemoryReservation> {
        self.inner.lazy_decode.reserve(bytes, "lazy decode scratch")
    }

    pub(crate) fn reserve_directory_pages(&self, bytes: usize) -> Result<MemoryReservation> {
        self.inner
            .directory_pages
            .reserve_owned(bytes, "payload page directory")
    }

    pub(crate) fn directory_reservation_bytes(&self, bytes: usize) -> Result<usize> {
        self.inner.directory.owned_bytes(bytes)
    }

    pub(crate) fn reserve_directory(&self, bytes: usize) -> Result<MemoryReservation> {
        self.inner.directory.reserve_owned(bytes, "group directory")
    }

    pub(crate) fn reserve_directory_scratch(&self, bytes: usize) -> Result<MemoryReservation> {
        self.inner
            .directory_scratch
            .reserve_owned(bytes, "directory construction")
    }

    pub(crate) fn reserve_parse_scratch(&self, bytes: usize) -> Result<MemoryReservation> {
        self.inner
            .lazy_decode
            .reserve_owned(bytes, "parser decode scratch")
    }

    pub(crate) fn parse_reservation_bytes(&self, bytes: usize) -> Result<usize> {
        self.inner.lazy_decode.owned_bytes(bytes)
    }

    pub(crate) fn grow_parse_scratch(
        &self,
        owner: &mut MemoryReservation,
        bytes: usize,
    ) -> Result<()> {
        self.inner
            .lazy_decode
            .grow(owner, bytes, "parser decode scratch")
    }

    pub(crate) fn grow_directory(&self, owner: &mut MemoryReservation, bytes: usize) -> Result<()> {
        self.inner
            .directory
            .grow(owner, bytes, "directory children")
    }

    pub(crate) fn grow_directory_scratch(
        &self,
        owner: &mut MemoryReservation,
        bytes: usize,
    ) -> Result<()> {
        self.inner
            .directory_scratch
            .grow(owner, bytes, "boundary key scratch")
    }

    pub(crate) fn usage(&self) -> ReadMemoryUsage {
        ReadMemoryUsage {
            source: self.inner.source.budget.usage(),
            source_rejections: self.inner.source.rejections.load(Ordering::Relaxed),
            lazy_extent: self.inner.lazy_extent.budget.usage(),
            lazy_extent_rejections: self.inner.lazy_extent.rejections.load(Ordering::Relaxed),
            lazy_decode: self.inner.lazy_decode.budget.usage(),
            lazy_decode_rejections: self.inner.lazy_decode.rejections.load(Ordering::Relaxed),
            directory_pages: self.inner.directory_pages.budget.usage(),
            directory_pages_rejections: self
                .inner
                .directory_pages
                .rejections
                .load(Ordering::Relaxed),
            directory: self.inner.directory.budget.usage(),
            directory_rejections: self.inner.directory.rejections.load(Ordering::Relaxed),
            directory_scratch: self.inner.directory_scratch.budget.usage(),
            directory_scratch_rejections: self
                .inner
                .directory_scratch
                .rejections
                .load(Ordering::Relaxed),
        }
    }
}

impl MemoryDomain {
    fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            rejections: AtomicU64::new(0),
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

    fn owned_bytes(&self, bytes: usize) -> Result<usize> {
        bytes
            .checked_add(self.budget.reservation_metadata_bytes()?)
            .ok_or_else(|| {
                StableError::new(
                    "COLUMNAR_LIMIT",
                    "directory owner allocation plan exceeds address space",
                )
            })
    }

    fn reserve_owned(&self, bytes: usize, purpose: &str) -> Result<MemoryReservation> {
        self.reserve(self.owned_bytes(bytes)?, purpose)
    }

    fn grow(&self, owner: &mut MemoryReservation, bytes: usize, purpose: &str) -> Result<()> {
        owner.grow(bytes).map_err(|error| {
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
    fn clones_share_one_domain_set_and_borrowed_tokens_keep_the_parent() {
        let parent = SharedMemoryBudget::new(1024);
        let pool = ReadMemoryPool::new(&parent);
        let weak = Arc::downgrade(&pool.inner);
        let clone = pool.clone();
        assert!(Arc::ptr_eq(&pool.inner, &clone.inner));
        assert_eq!(size_of::<ReadMemoryPool>(), size_of::<Arc<MemoryDomains>>());
        let held = clone.reserve_directory(256).unwrap();
        assert_eq!(pool.usage(), clone.usage());
        drop(pool);
        assert!(weak.upgrade().is_some());
        drop(clone);
        assert!(weak.upgrade().is_none());
        assert!(parent.usage().used >= 256);
        drop(held);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn cloned_pools_share_concurrent_domain_rejections_after_original_drop() {
        let parent = SharedMemoryBudget::new(1024);
        let competitor = parent.reserve(1024).unwrap();
        let pool = ReadMemoryPool::new(&parent);
        let observer = pool.clone();
        let workers: Vec<_> = (0..8).map(|_| pool.clone()).collect();
        drop(pool);
        std::thread::scope(|scope| {
            for worker in workers {
                scope.spawn(move || {
                    for _ in 0..64 {
                        for result in [
                            worker.reserve_source(1),
                            worker.reserve_lazy_extent(1),
                            worker.reserve_lazy_decode(1),
                            worker.reserve_directory_pages(1),
                            worker.reserve_directory(1),
                            worker.reserve_directory_scratch(1),
                        ] {
                            let error = result.unwrap_err();
                            assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
                            assert!(error.retryable);
                        }
                    }
                });
            }
        });
        let usage = observer.usage();
        assert_eq!(
            [
                usage.source_rejections,
                usage.lazy_extent_rejections,
                usage.lazy_decode_rejections,
                usage.directory_pages_rejections,
                usage.directory_rejections,
                usage.directory_scratch_rejections,
            ],
            [512; 6]
        );
        for domain in [
            usage.source,
            usage.lazy_extent,
            usage.lazy_decode,
            usage.directory_pages,
            usage.directory,
            usage.directory_scratch,
        ] {
            assert_eq!(domain.used, 0);
        }
        assert_eq!(parent.usage().used, 1024);
        drop(competitor);
        let expected = observer.directory_reservation_bytes(64).unwrap();
        let held = observer.reserve_directory(64).unwrap();
        assert_eq!(parent.usage().used, expected);
        drop(observer);
        assert_eq!(parent.usage().used, expected);
        drop(held);
        assert_eq!(parent.usage().used, 0);
    }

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
