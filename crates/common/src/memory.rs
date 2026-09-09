//! Allocation ownership accounting, not allocator RSS accounting.
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{Result, StableError};

#[derive(Debug)]
struct Budget {
    limit: usize,
    used: AtomicUsize,
    peak: AtomicUsize,
}

#[derive(Debug, Clone)]
pub struct SharedMemoryBudget(Arc<Budget>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryUsage {
    pub used: usize,
    pub peak: usize,
    pub limit: usize,
}

impl SharedMemoryBudget {
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(Budget {
            limit,
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }))
    }

    pub fn usage(&self) -> MemoryUsage {
        let used = self.0.used.load(Ordering::Relaxed);
        MemoryUsage {
            used,
            peak: self.0.peak.load(Ordering::Relaxed).max(used),
            limit: self.0.limit,
        }
    }

    pub fn reserve(&self, bytes: usize) -> Result<MemoryReservation> {
        let previous = self
            .0
            .used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|&next| next <= self.0.limit)
            })
            .map_err(|_| StableError {
                code: "MEMORY_BUDGET_EXCEEDED".into(),
                message: "shared retained allocation budget exhausted".into(),
                retryable: true,
            })?;
        self.0.peak.fetch_max(previous + bytes, Ordering::Relaxed);
        Ok(MemoryReservation {
            budget: self.clone(),
            bytes,
        })
    }
}

/// Not Clone: shared owners must share the allocation containing this token.
#[derive(Debug)]
pub struct MemoryReservation {
    budget: SharedMemoryBudget,
    bytes: usize,
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.budget.0.used.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// Couples a value's lifetime to its allocation charge, including deferred readers.
#[derive(Debug)]
pub struct Retained<T> {
    value: T,
    _reservation: MemoryReservation,
}

impl<T> Retained<T> {
    /// `heap_bytes` describes allocations owned by T, not shared elsewhere.
    /// Includes an Arc control block and conservative per-allocation overhead.
    pub fn new(
        budget: &SharedMemoryBudget,
        heap_bytes: usize,
        build: impl FnOnce() -> T,
    ) -> Result<Self> {
        let bytes = std::mem::size_of::<Self>()
            .checked_add(4 * std::mem::size_of::<usize>())
            .and_then(|n| n.checked_add(heap_bytes))
            .ok_or_else(|| {
                StableError::new("MEMORY_SIZE_OVERFLOW", "retained allocation size overflow")
            })?;
        let reservation = budget.reserve(bytes)?;
        Ok(Self {
            value: build(),
            _reservation: reservation,
        })
    }
}

impl<T> Deref for Retained<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checked_reservations_and_last_owner_release() {
        let budget = SharedMemoryBudget::new(1024);
        let value = Arc::new(Retained::new(&budget, 100, || vec![1u8; 100]).unwrap());
        let old = value.clone();
        let used = budget.usage().used;
        assert!(budget.reserve(1024).unwrap_err().retryable);
        assert!(budget.reserve(usize::MAX).is_err());
        assert_eq!(budget.usage().used, used);
        drop(value);
        assert_eq!(budget.usage().used, used);
        drop(old);
        assert_eq!(budget.usage().used, 0);
        assert_eq!(budget.usage().peak, used);
    }

    #[test]
    fn concurrent_reservations_never_exceed_limit() {
        let budget = SharedMemoryBudget::new(256);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let budget = &budget;
                scope.spawn(move || {
                    for _ in 0..1000 {
                        if let Ok(reservation) = budget.reserve(64) {
                            assert!(budget.usage().used <= 256);
                            std::thread::yield_now();
                            drop(reservation);
                        }
                    }
                });
            }
        });
        assert_eq!(budget.usage().used, 0);
        assert!(budget.usage().peak <= 256);
    }
}
