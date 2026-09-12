use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};
use serde::Serialize;

#[derive(Debug, Clone)]
pub struct PagedFullTextQueryMemory {
    budget: SharedMemoryBudget,
    reservations: Arc<AtomicU64>,
    rejections: Arc<AtomicU64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PagedFullTextQueryMemorySnapshot {
    pub limit_bytes: usize,
    pub used_bytes: usize,
    pub reservations: u64,
    pub rejections: u64,
}

impl PagedFullTextQueryMemory {
    pub fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            reservations: Arc::new(AtomicU64::new(0)),
            rejections: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn isolated(limit_bytes: usize) -> Self {
        Self::new(SharedMemoryBudget::new(limit_bytes))
    }

    pub(crate) fn reserve(&self, bytes: usize) -> Result<MemoryReservation> {
        match self.budget.reserve(bytes) {
            Ok(value) => {
                self.reservations.fetch_add(1, Ordering::Relaxed);
                Ok(value)
            }
            Err(error) => {
                self.rejections.fetch_add(1, Ordering::Relaxed);
                Err(StableError {
                    code: "INDEX_QUERY_MEMORY_LIMIT".into(),
                    message: error.message,
                    retryable: error.retryable,
                })
            }
        }
    }

    pub fn snapshot(&self) -> PagedFullTextQueryMemorySnapshot {
        let usage = self.budget.usage();
        PagedFullTextQueryMemorySnapshot {
            limit_bytes: usage.limit,
            used_bytes: usage.used,
            reservations: self.reservations.load(Ordering::Relaxed),
            rejections: self.rejections.load(Ordering::Relaxed),
        }
    }
}
