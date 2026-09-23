//! Request-owned, concurrency-isolated read work observation.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use serde::Serialize;

use crate::positioned_io::PositionedReadReceipt;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct ReadOperationReceipt {
    pub resident_calls: u64,
    pub resident_bytes: u64,
    pub source_calls: u64,
    pub source_requested_bytes: u64,
    pub source_completed_bytes: u64,
    pub source_errors: u64,
    /// `None` means at least one non-resident source did not expose its
    /// positioned backend work. `Some(default())` is a measured zero.
    pub backend: Option<PositionedReadReceipt>,
}

impl Default for ReadOperationReceipt {
    fn default() -> Self {
        Self {
            resident_calls: 0,
            resident_bytes: 0,
            source_calls: 0,
            source_requested_bytes: 0,
            source_completed_bytes: 0,
            source_errors: 0,
            backend: Some(PositionedReadReceipt::default()),
        }
    }
}

impl ReadOperationReceipt {
    /// Merges independent request fragments. Unknown backend evidence remains
    /// unknown instead of being converted to a measured zero.
    pub fn saturating_merge(&mut self, other: Self) {
        self.resident_calls = self.resident_calls.saturating_add(other.resident_calls);
        self.resident_bytes = self.resident_bytes.saturating_add(other.resident_bytes);
        self.source_calls = self.source_calls.saturating_add(other.source_calls);
        self.source_requested_bytes = self
            .source_requested_bytes
            .saturating_add(other.source_requested_bytes);
        self.source_completed_bytes = self
            .source_completed_bytes
            .saturating_add(other.source_completed_bytes);
        self.source_errors = self.source_errors.saturating_add(other.source_errors);
        self.backend = match (self.backend, other.backend) {
            (Some(left), Some(right)) => Some(PositionedReadReceipt {
                backend_calls: left.backend_calls.saturating_add(right.backend_calls),
                bytes: left.bytes.saturating_add(right.bytes),
                interrupts: left.interrupts.saturating_add(right.interrupts),
                short_progress: left.short_progress.saturating_add(right.short_progress),
            }),
            _ => None,
        };
    }
}

#[derive(Debug, Default)]
struct ReadOperationCounters {
    resident_calls: AtomicU64,
    resident_bytes: AtomicU64,
    source_calls: AtomicU64,
    source_requested_bytes: AtomicU64,
    source_completed_bytes: AtomicU64,
    source_errors: AtomicU64,
    backend_calls: AtomicU64,
    backend_bytes: AtomicU64,
    backend_interrupts: AtomicU64,
    backend_short_progress: AtomicU64,
    backend_unknown: AtomicBool,
}

#[derive(Debug, Clone, Default)]
pub struct ReadOperationObserver {
    counters: Arc<ReadOperationCounters>,
}

impl ReadOperationObserver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_resident(&self, bytes: usize) {
        add(&self.counters.resident_calls, 1);
        add_usize(&self.counters.resident_bytes, bytes);
    }

    /// Merges a completed or partial child receipt into this request-owned
    /// observer. Unknown backend evidence is deliberately contagious.
    pub fn record_receipt(&self, receipt: ReadOperationReceipt) {
        add(&self.counters.resident_calls, receipt.resident_calls);
        add(&self.counters.resident_bytes, receipt.resident_bytes);
        add(&self.counters.source_calls, receipt.source_calls);
        add(
            &self.counters.source_requested_bytes,
            receipt.source_requested_bytes,
        );
        add(
            &self.counters.source_completed_bytes,
            receipt.source_completed_bytes,
        );
        add(&self.counters.source_errors, receipt.source_errors);
        match receipt.backend {
            Some(backend) => {
                add(&self.counters.backend_calls, backend.backend_calls);
                add(&self.counters.backend_bytes, backend.bytes);
                add(&self.counters.backend_interrupts, backend.interrupts);
                add(
                    &self.counters.backend_short_progress,
                    backend.short_progress,
                );
            }
            None => self.counters.backend_unknown.store(true, Ordering::Relaxed),
        }
    }

    /// Creates an isolated child observer which is merged into this observer
    /// exactly once when the scope is dropped, including error-unwind paths.
    pub fn child_scope(&self) -> ReadOperationScope {
        ReadOperationScope {
            observer: Self::new(),
            parent: Some(self.clone()),
        }
    }

    /// Creates a standalone scope with the same access shape as a child. This
    /// keeps observed and compatibility call paths identical.
    pub fn isolated_scope() -> ReadOperationScope {
        ReadOperationScope {
            observer: Self::new(),
            parent: None,
        }
    }

    /// Records one complete-range source request. `backend=None` is explicit
    /// unknown evidence, not a measured zero.
    pub fn record_source(
        &self,
        requested_bytes: usize,
        completed_bytes: u64,
        failed: bool,
        backend: Option<PositionedReadReceipt>,
    ) {
        add(&self.counters.source_calls, 1);
        add_usize(&self.counters.source_requested_bytes, requested_bytes);
        add(&self.counters.source_completed_bytes, completed_bytes);
        if failed {
            add(&self.counters.source_errors, 1);
        }
        match backend {
            Some(receipt) => {
                add(&self.counters.backend_calls, receipt.backend_calls);
                add(&self.counters.backend_bytes, receipt.bytes);
                add(&self.counters.backend_interrupts, receipt.interrupts);
                add(
                    &self.counters.backend_short_progress,
                    receipt.short_progress,
                );
            }
            None => self.counters.backend_unknown.store(true, Ordering::Relaxed),
        }
    }

    pub fn receipt(&self) -> ReadOperationReceipt {
        let backend = (!self.counters.backend_unknown.load(Ordering::Relaxed)).then(|| {
            PositionedReadReceipt {
                backend_calls: self.counters.backend_calls.load(Ordering::Relaxed),
                bytes: self.counters.backend_bytes.load(Ordering::Relaxed),
                interrupts: self.counters.backend_interrupts.load(Ordering::Relaxed),
                short_progress: self.counters.backend_short_progress.load(Ordering::Relaxed),
            }
        });
        ReadOperationReceipt {
            resident_calls: self.counters.resident_calls.load(Ordering::Relaxed),
            resident_bytes: self.counters.resident_bytes.load(Ordering::Relaxed),
            source_calls: self.counters.source_calls.load(Ordering::Relaxed),
            source_requested_bytes: self.counters.source_requested_bytes.load(Ordering::Relaxed),
            source_completed_bytes: self.counters.source_completed_bytes.load(Ordering::Relaxed),
            source_errors: self.counters.source_errors.load(Ordering::Relaxed),
            backend,
        }
    }
}

/// RAII forwarding boundary for one read layer. It is intentionally neither
/// `Clone` nor externally mutable so one local receipt cannot be forwarded
/// twice by accident.
#[derive(Debug)]
pub struct ReadOperationScope {
    observer: ReadOperationObserver,
    parent: Option<ReadOperationObserver>,
}

impl ReadOperationScope {
    pub fn observer(&self) -> &ReadOperationObserver {
        &self.observer
    }

    pub fn receipt(&self) -> ReadOperationReceipt {
        self.observer.receipt()
    }
}

impl Drop for ReadOperationScope {
    fn drop(&mut self) {
        if let Some(parent) = &self.parent {
            parent.record_receipt(self.observer.receipt());
        }
    }
}

fn add_usize(counter: &AtomicU64, value: usize) {
    add(counter, u64::try_from(value).unwrap_or(u64::MAX));
}

fn add(counter: &AtomicU64, value: u64) {
    if value == 0 {
        return;
    }
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    #[test]
    fn observers_are_isolated_clones_share_and_unknown_is_not_zero() {
        let first = ReadOperationObserver::new();
        let clone = first.clone();
        let second = ReadOperationObserver::new();
        first.record_resident(7);
        clone.record_source(
            11,
            9,
            true,
            Some(PositionedReadReceipt {
                backend_calls: 3,
                bytes: 9,
                interrupts: 1,
                short_progress: 1,
            }),
        );
        assert_eq!(first.receipt().resident_bytes, 7);
        assert_eq!(first.receipt().backend.unwrap().backend_calls, 3);
        assert_eq!(second.receipt(), ReadOperationReceipt::default());
        second.record_source(5, 5, false, None);
        assert!(second.receipt().backend.is_none());
        assert!(first.receipt().backend.is_some());
    }

    #[test]
    fn concurrent_request_accounts_never_cross_contaminate() {
        let first = ReadOperationObserver::new();
        let second = ReadOperationObserver::new();
        let first_worker = first.clone();
        let second_worker = second.clone();
        let left = thread::spawn(move || {
            for _ in 0..1_000 {
                first_worker.record_resident(7);
                first_worker.record_source(11, 11, false, Some(PositionedReadReceipt::default()));
            }
        });
        let right = thread::spawn(move || {
            for _ in 0..800 {
                second_worker.record_resident(13);
                second_worker.record_source(17, 0, true, None);
            }
        });
        left.join().unwrap();
        right.join().unwrap();
        let first = first.receipt();
        let second = second.receipt();
        assert_eq!((first.resident_calls, first.resident_bytes), (1_000, 7_000));
        assert_eq!(
            (first.source_calls, first.source_completed_bytes),
            (1_000, 11_000)
        );
        assert_eq!(first.source_errors, 0);
        assert!(first.backend.is_some());
        assert_eq!(
            (second.resident_calls, second.resident_bytes),
            (800, 10_400)
        );
        assert_eq!(
            (second.source_calls, second.source_requested_bytes),
            (800, 13_600)
        );
        assert_eq!(second.source_errors, 800);
        assert!(second.backend.is_none());
    }

    #[test]
    fn receipt_merge_saturates_and_unknown_backend_is_contagious() {
        let mut receipt = ReadOperationReceipt {
            resident_calls: u64::MAX,
            source_calls: 2,
            backend: Some(PositionedReadReceipt {
                backend_calls: 3,
                bytes: 7,
                ..PositionedReadReceipt::default()
            }),
            ..ReadOperationReceipt::default()
        };
        receipt.saturating_merge(ReadOperationReceipt {
            resident_calls: 1,
            source_calls: 5,
            backend: None,
            ..ReadOperationReceipt::default()
        });
        assert_eq!(receipt.resident_calls, u64::MAX);
        assert_eq!(receipt.source_calls, 7);
        assert!(receipt.backend.is_none());
    }

    #[test]
    fn child_scope_forwards_once_on_success_and_drop() {
        let parent = ReadOperationObserver::new();
        {
            let child = parent.child_scope();
            child.observer().record_resident(7);
            child.observer().record_source(
                11,
                9,
                true,
                Some(PositionedReadReceipt {
                    backend_calls: 2,
                    bytes: 9,
                    interrupts: 1,
                    short_progress: 1,
                }),
            );
            assert_eq!(parent.receipt(), ReadOperationReceipt::default());
            assert_eq!(child.receipt().source_completed_bytes, 9);
        }
        let receipt = parent.receipt();
        assert_eq!((receipt.resident_calls, receipt.resident_bytes), (1, 7));
        assert_eq!(
            (receipt.source_calls, receipt.source_completed_bytes),
            (1, 9)
        );
        assert_eq!(receipt.backend.unwrap().backend_calls, 2);
    }

    #[test]
    fn child_scope_forwards_on_early_error_and_preserves_unknown() {
        fn fail(parent: &ReadOperationObserver) -> std::result::Result<(), ()> {
            let child = parent.child_scope();
            child.observer().record_source(13, 5, true, None);
            Err(())
        }

        let parent = ReadOperationObserver::new();
        assert_eq!(fail(&parent), Err(()));
        let receipt = parent.receipt();
        assert_eq!(receipt.source_requested_bytes, 13);
        assert_eq!(receipt.source_completed_bytes, 5);
        assert_eq!(receipt.source_errors, 1);
        assert!(receipt.backend.is_none());
    }

    #[test]
    fn record_receipt_saturates_and_never_recovers_unknown_backend() {
        let observer = ReadOperationObserver::new();
        observer.record_receipt(ReadOperationReceipt {
            resident_calls: u64::MAX,
            backend: None,
            ..ReadOperationReceipt::default()
        });
        observer.record_receipt(ReadOperationReceipt {
            resident_calls: 1,
            backend: Some(PositionedReadReceipt {
                backend_calls: 3,
                bytes: 5,
                ..PositionedReadReceipt::default()
            }),
            ..ReadOperationReceipt::default()
        });
        let receipt = observer.receipt();
        assert_eq!(receipt.resident_calls, u64::MAX);
        assert!(receipt.backend.is_none());
    }
}
