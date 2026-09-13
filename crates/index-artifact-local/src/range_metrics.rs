use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::positioned_io::PositionedReadReceipt;
use serde::Serialize;

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct ArtifactRangeReadSnapshot {
    pub logical_calls: u64,
    pub logical_bytes: u64,
    pub logical_errors: u64,
    pub backend_calls: u64,
    pub backend_interrupts: u64,
    pub backend_short_progress: u64,
    pub backend_failures: u64,
}

#[derive(Debug, Default)]
struct Counters {
    logical_calls: AtomicU64,
    logical_bytes: AtomicU64,
    logical_errors: AtomicU64,
    backend_calls: AtomicU64,
    backend_interrupts: AtomicU64,
    backend_short_progress: AtomicU64,
    backend_failures: AtomicU64,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ArtifactRangeReadMetrics(Arc<Counters>);

impl ArtifactRangeReadMetrics {
    pub(crate) fn record_logical_call(&self) {
        increment(&self.0.logical_calls, 1);
    }

    pub(crate) fn record_logical_error(&self) {
        increment(&self.0.logical_errors, 1);
    }

    pub(crate) fn record_backend(&self, receipt: PositionedReadReceipt, failed: bool) {
        increment(&self.0.logical_bytes, receipt.bytes);
        increment(&self.0.backend_calls, receipt.backend_calls);
        increment(&self.0.backend_interrupts, receipt.interrupts);
        increment(&self.0.backend_short_progress, receipt.short_progress);
        if failed && receipt.backend_calls > 0 {
            increment(&self.0.backend_failures, 1);
        }
    }

    pub(crate) fn snapshot(&self) -> ArtifactRangeReadSnapshot {
        ArtifactRangeReadSnapshot {
            logical_calls: self.0.logical_calls.load(Ordering::Relaxed),
            logical_bytes: self.0.logical_bytes.load(Ordering::Relaxed),
            logical_errors: self.0.logical_errors.load(Ordering::Relaxed),
            backend_calls: self.0.backend_calls.load(Ordering::Relaxed),
            backend_interrupts: self.0.backend_interrupts.load(Ordering::Relaxed),
            backend_short_progress: self.0.backend_short_progress.load(Ordering::Relaxed),
            backend_failures: self.0.backend_failures.load(Ordering::Relaxed),
        }
    }
}

fn increment(counter: &AtomicU64, amount: u64) {
    if amount == 0 {
        return;
    }
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_saturate_and_zero_attempts_are_not_backend_failures() {
        let metrics = ArtifactRangeReadMetrics::default();
        metrics
            .0
            .logical_calls
            .store(u64::MAX - 1, Ordering::Relaxed);
        metrics.record_logical_call();
        metrics.record_logical_call();
        metrics.record_backend(PositionedReadReceipt::default(), true);
        assert_eq!(metrics.snapshot().logical_calls, u64::MAX);
        assert_eq!(metrics.snapshot().backend_failures, 0);

        metrics.record_backend(
            PositionedReadReceipt {
                backend_calls: 1,
                bytes: u64::MAX,
                interrupts: u64::MAX,
                short_progress: u64::MAX,
            },
            true,
        );
        metrics.record_backend(
            PositionedReadReceipt {
                backend_calls: u64::MAX,
                bytes: 1,
                interrupts: 1,
                short_progress: 1,
            },
            true,
        );
        assert_eq!(
            metrics.snapshot(),
            ArtifactRangeReadSnapshot {
                logical_calls: u64::MAX,
                logical_bytes: u64::MAX,
                logical_errors: 0,
                backend_calls: u64::MAX,
                backend_interrupts: u64::MAX,
                backend_short_progress: u64::MAX,
                backend_failures: 2,
            }
        );
    }

    #[test]
    fn concurrent_updates_preserve_every_nonzero_event() {
        let metrics = ArtifactRangeReadMetrics::default();
        let threads = (0..8)
            .map(|_| {
                let metrics = metrics.clone();
                std::thread::spawn(move || {
                    for operation in 0..1_000 {
                        metrics.record_logical_call();
                        let failed = operation % 10 == 0;
                        if failed {
                            metrics.record_logical_error();
                        }
                        metrics.record_backend(
                            PositionedReadReceipt {
                                backend_calls: 1,
                                bytes: 32,
                                interrupts: 0,
                                short_progress: 0,
                            },
                            failed,
                        );
                    }
                })
            })
            .collect::<Vec<_>>();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(
            metrics.snapshot(),
            ArtifactRangeReadSnapshot {
                logical_calls: 8_000,
                logical_bytes: 256_000,
                logical_errors: 800,
                backend_calls: 8_000,
                backend_interrupts: 0,
                backend_short_progress: 0,
                backend_failures: 800,
            }
        );
    }
}
