use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};

#[derive(Debug)]
struct Counters {
    budget: SharedMemoryBudget,
    admissions: AtomicU64,
    rejections: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct PagedVectorQueryMemory {
    counters: Arc<Counters>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct PagedVectorQueryMemorySnapshot {
    pub memory: MemoryUsage,
    pub admissions: u64,
    pub rejections: u64,
}

impl PagedVectorQueryMemory {
    pub fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            counters: Arc::new(Counters {
                budget,
                admissions: AtomicU64::new(0),
                rejections: AtomicU64::new(0),
            }),
        }
    }

    pub fn isolated(limit: usize) -> Self {
        Self::new(SharedMemoryBudget::new(limit))
    }

    pub fn snapshot(&self) -> PagedVectorQueryMemorySnapshot {
        PagedVectorQueryMemorySnapshot {
            memory: self.counters.budget.usage(),
            admissions: self.counters.admissions.load(Ordering::Relaxed),
            rejections: self.counters.rejections.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn reserve(&self, bytes: usize) -> Result<MemoryReservation> {
        self.counters
            .budget
            .reserve(bytes)
            .inspect(|_| {
                self.counters.admissions.fetch_add(1, Ordering::Relaxed);
            })
            .map_err(|error| {
                self.counters.rejections.fetch_add(1, Ordering::Relaxed);
                StableError {
                    code: "INDEX_QUERY_MEMORY".into(),
                    message: format!(
                        "paged vector query memory admission failed: {}",
                        error.message
                    ),
                    retryable: true,
                }
            })
    }
}
