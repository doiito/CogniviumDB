use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};

#[derive(Debug, Clone)]
pub struct EncodeMemoryPool {
    buffered: MemoryDomain,
    scratch: MemoryDomain,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct EncodeMemoryUsage {
    pub buffered: MemoryUsage,
    pub buffered_rejections: u64,
    pub scratch: MemoryUsage,
    pub scratch_rejections: u64,
}

#[derive(Debug, Clone)]
struct MemoryDomain {
    budget: SharedMemoryBudget,
    rejections: Arc<AtomicU64>,
}

impl EncodeMemoryPool {
    pub fn new(parent: &SharedMemoryBudget) -> Self {
        let limit = parent.usage().limit;
        Self {
            buffered: MemoryDomain::new(parent.child(limit)),
            scratch: MemoryDomain::new(parent.child(limit)),
        }
    }

    pub fn usage(&self) -> EncodeMemoryUsage {
        EncodeMemoryUsage {
            buffered: self.buffered.budget.usage(),
            buffered_rejections: self.buffered.rejections.load(Ordering::Relaxed),
            scratch: self.scratch.budget.usage(),
            scratch_rejections: self.scratch.rejections.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn reserve_buffered(&self, bytes: usize) -> Result<MemoryReservation> {
        self.buffered.reserve(bytes, "buffered row-group owner")
    }

    pub(crate) fn grow_buffered(
        &self,
        reservation: &mut MemoryReservation,
        bytes: usize,
    ) -> Result<()> {
        reservation.grow(bytes).map_err(|error| {
            self.buffered.rejections.fetch_add(1, Ordering::Relaxed);
            memory_error(error, "buffered row-group owner")
        })
    }

    pub fn reserve_scratch(&self, bytes: usize) -> Result<MemoryReservation> {
        self.scratch.reserve(bytes, "row-group encode scratch")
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
            memory_error(error, purpose)
        })
    }
}

fn memory_error(error: StableError, purpose: &str) -> StableError {
    if error.code == "MEMORY_BUDGET_EXCEEDED" {
        StableError {
            code: "COLUMNAR_ENCODE_MEMORY".into(),
            message: format!("columnar {purpose} exceeds the shared process memory budget"),
            retryable: true,
        }
    } else {
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn domains_compete_and_growth_failure_is_retryable_and_exact() {
        let root = SharedMemoryBudget::new(100);
        let pool = EncodeMemoryPool::new(&root);
        let scratch = pool.reserve_scratch(60).unwrap();
        let mut buffered = pool.reserve_buffered(30).unwrap();
        let error = pool.grow_buffered(&mut buffered, 20).unwrap_err();
        assert_eq!(error.code, "COLUMNAR_ENCODE_MEMORY");
        assert!(error.retryable);
        assert_eq!(pool.usage().buffered.used, 30);
        assert_eq!(root.usage().used, 90);
        drop(scratch);
        pool.grow_buffered(&mut buffered, 20).unwrap();
        assert_eq!(pool.usage().buffered.used, 50);
        assert_eq!(root.usage().used, 50);
        buffered.shrink(50).unwrap();
        assert_eq!(pool.usage().buffered.used, 0);
        assert_eq!(root.usage().used, 0);
        assert_eq!(pool.usage().buffered_rejections, 1);
    }
}
