use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};

#[derive(Debug, Clone)]
pub struct PagedSparseQueryMemory {
    budget: SharedMemoryBudget,
    admissions: Arc<AtomicU64>,
    rejections: Arc<AtomicU64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PagedSparseQueryMemorySnapshot {
    pub memory: MemoryUsage,
    pub admissions: u64,
    pub rejections: u64,
}

impl PagedSparseQueryMemory {
    pub fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            admissions: Arc::new(AtomicU64::new(0)),
            rejections: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn isolated(limit_bytes: usize) -> Self {
        Self::new(SharedMemoryBudget::new(limit_bytes))
    }

    pub(crate) fn reserve(&self, bytes: usize) -> Result<MemoryReservation> {
        match self.budget.reserve(bytes) {
            Ok(reservation) => {
                self.admissions.fetch_add(1, Ordering::Relaxed);
                Ok(reservation)
            }
            Err(error) => {
                self.rejections.fetch_add(1, Ordering::Relaxed);
                Err(StableError {
                    code: "INDEX_QUERY_MEMORY".into(),
                    message: format!(
                        "paged sparse query memory admission failed: {}",
                        error.message
                    ),
                    retryable: true,
                })
            }
        }
    }

    pub fn snapshot(&self) -> PagedSparseQueryMemorySnapshot {
        PagedSparseQueryMemorySnapshot {
            memory: self.budget.usage(),
            admissions: self.admissions.load(Ordering::Relaxed),
            rejections: self.rejections.load(Ordering::Relaxed),
        }
    }
}
