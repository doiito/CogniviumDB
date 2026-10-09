use std::array;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use super::{CLASS_COUNT, IoClass, IoClassSnapshot, IoGovernorConfig, IoOutcome, IoRequestKind};

#[derive(Debug, Default)]
struct AtomicClassCounters {
    queued: AtomicUsize,
    inflight_operations: AtomicUsize,
    inflight_bytes: AtomicU64,
    admitted_total: AtomicU64,
    data_admitted_total: AtomicU64,
    metadata_admitted_total: AtomicU64,
    completed_total: AtomicU64,
    failed_total: AtomicU64,
    cancelled_total: AtomicU64,
    timed_out_total: AtomicU64,
    queue_rejected_total: AtomicU64,
    oversized_rejected_total: AtomicU64,
    admitted_bytes_total: AtomicU64,
    completed_bytes_total: AtomicU64,
    wait_micros_total: AtomicU64,
    service_micros_total: AtomicU64,
    deadline_promoted_total: AtomicU64,
}

#[derive(Debug)]
pub(super) struct AtomicIoCounters {
    fenced: AtomicBool,
    queued: AtomicUsize,
    inflight_operations: AtomicUsize,
    inflight_bytes: AtomicU64,
    peak_inflight_operations: AtomicUsize,
    peak_inflight_bytes: AtomicU64,
    classes: [AtomicClassCounters; CLASS_COUNT],
}

#[derive(Debug, Clone, Copy)]
pub(super) struct GlobalSnapshot {
    pub fenced: bool,
    pub inflight_operations: usize,
    pub inflight_bytes: u64,
    pub peak_inflight_operations: usize,
    pub peak_inflight_bytes: u64,
}

impl Default for AtomicIoCounters {
    fn default() -> Self {
        Self {
            fenced: AtomicBool::new(false),
            queued: AtomicUsize::new(0),
            inflight_operations: AtomicUsize::new(0),
            inflight_bytes: AtomicU64::new(0),
            peak_inflight_operations: AtomicUsize::new(0),
            peak_inflight_bytes: AtomicU64::new(0),
            classes: array::from_fn(|_| AtomicClassCounters::default()),
        }
    }
}

impl AtomicIoCounters {
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::SeqCst)
    }

    pub fn fence(&self) {
        self.fenced.store(true, Ordering::SeqCst);
    }

    pub fn queued(&self) -> usize {
        self.queued.load(Ordering::SeqCst)
    }

    pub fn inflight_operations(&self) -> usize {
        self.inflight_operations.load(Ordering::SeqCst)
    }

    pub fn begin_queue(&self, class: IoClass, maximum: usize) -> bool {
        if self
            .queued
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |queued| {
                (queued < maximum).then_some(queued + 1)
            })
            .is_err()
        {
            saturating_add(&self.classes[class.index()].queue_rejected_total, 1);
            return false;
        }
        self.classes[class.index()]
            .queued
            .fetch_add(1, Ordering::Relaxed);
        true
    }

    pub fn leave_queue(&self, class: IoClass) {
        self.queued.fetch_sub(1, Ordering::SeqCst);
        self.classes[class.index()]
            .queued
            .fetch_sub(1, Ordering::Relaxed);
    }

    pub fn record_timeout(&self, class: IoClass) {
        self.leave_queue(class);
        self.record_admission_timeout(class);
    }

    // Pre-queue and post-admission expiry own no queue slot. Never decrement
    // the fairness barrier for these rejection paths.
    pub fn record_admission_timeout(&self, class: IoClass) {
        saturating_add(&self.classes[class.index()].timed_out_total, 1);
    }

    pub fn record_cancelled_queue(&self, class: IoClass) {
        self.leave_queue(class);
        saturating_add(&self.classes[class.index()].cancelled_total, 1);
    }

    pub fn record_oversized(&self, class: IoClass) {
        saturating_add(&self.classes[class.index()].oversized_rejected_total, 1);
    }

    pub fn record_deadline_promotion(&self, class: IoClass) {
        saturating_add(&self.classes[class.index()].deadline_promoted_total, 1);
    }

    pub fn has_operation_capacity(&self, maximum: usize) -> bool {
        self.inflight_operations.load(Ordering::SeqCst) < maximum
    }

    pub fn try_reserve(&self, config: &IoGovernorConfig, bytes: u64) -> bool {
        if self
            .inflight_operations
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |operations| {
                (operations < config.max_inflight_operations).then_some(operations + 1)
            })
            .is_err()
        {
            return false;
        }
        let byte_reservation =
            self.inflight_bytes
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                    current
                        .checked_add(bytes)
                        .filter(|next| *next <= config.max_inflight_bytes)
                });
        let Ok(previous_bytes) = byte_reservation else {
            self.inflight_operations.fetch_sub(1, Ordering::SeqCst);
            return false;
        };
        let operations = self.inflight_operations.load(Ordering::SeqCst);
        update_peak_usize(&self.peak_inflight_operations, operations);
        update_peak_u64(&self.peak_inflight_bytes, previous_bytes + bytes);
        true
    }

    pub fn rollback_reservation(&self, bytes: u64) {
        self.inflight_bytes.fetch_sub(bytes, Ordering::SeqCst);
        self.inflight_operations.fetch_sub(1, Ordering::SeqCst);
    }

    pub fn record_admission(
        &self,
        class: IoClass,
        kind: IoRequestKind,
        bytes: u64,
        waited_micros: u64,
    ) {
        let counters = &self.classes[class.index()];
        counters.inflight_operations.fetch_add(1, Ordering::Relaxed);
        counters.inflight_bytes.fetch_add(bytes, Ordering::Relaxed);
        saturating_add(&counters.admitted_total, 1);
        match kind {
            IoRequestKind::Data => saturating_add(&counters.data_admitted_total, 1),
            IoRequestKind::Metadata => saturating_add(&counters.metadata_admitted_total, 1),
        }
        saturating_add(&counters.admitted_bytes_total, bytes);
        saturating_add(&counters.wait_micros_total, waited_micros);
    }

    pub fn complete(
        &self,
        class: IoClass,
        reserved_bytes: u64,
        completion: Option<(u64, IoOutcome, u64)>,
    ) {
        let counters = &self.classes[class.index()];
        counters.inflight_operations.fetch_sub(1, Ordering::Relaxed);
        counters
            .inflight_bytes
            .fetch_sub(reserved_bytes, Ordering::Relaxed);
        match completion {
            Some((actual_bytes, outcome, service_micros)) => {
                saturating_add(&counters.completed_total, 1);
                saturating_add(
                    &counters.completed_bytes_total,
                    actual_bytes.min(reserved_bytes),
                );
                saturating_add(&counters.service_micros_total, service_micros);
                if outcome == IoOutcome::Failed {
                    saturating_add(&counters.failed_total, 1);
                }
            }
            None => saturating_add(&counters.cancelled_total, 1),
        }
        self.rollback_reservation(reserved_bytes);
    }

    pub fn global_snapshot(&self) -> GlobalSnapshot {
        GlobalSnapshot {
            fenced: self.is_fenced(),
            inflight_operations: self.inflight_operations.load(Ordering::SeqCst),
            inflight_bytes: self.inflight_bytes.load(Ordering::SeqCst),
            peak_inflight_operations: self.peak_inflight_operations.load(Ordering::Relaxed),
            peak_inflight_bytes: self.peak_inflight_bytes.load(Ordering::Relaxed),
        }
    }

    pub fn class_snapshot(&self, class: IoClass) -> IoClassSnapshot {
        let counters = &self.classes[class.index()];
        IoClassSnapshot {
            queued: counters.queued.load(Ordering::Relaxed),
            inflight_operations: counters.inflight_operations.load(Ordering::Relaxed),
            inflight_bytes: counters.inflight_bytes.load(Ordering::Relaxed),
            admitted_total: counters.admitted_total.load(Ordering::Relaxed),
            data_admitted_total: counters.data_admitted_total.load(Ordering::Relaxed),
            metadata_admitted_total: counters.metadata_admitted_total.load(Ordering::Relaxed),
            completed_total: counters.completed_total.load(Ordering::Relaxed),
            failed_total: counters.failed_total.load(Ordering::Relaxed),
            cancelled_total: counters.cancelled_total.load(Ordering::Relaxed),
            timed_out_total: counters.timed_out_total.load(Ordering::Relaxed),
            queue_rejected_total: counters.queue_rejected_total.load(Ordering::Relaxed),
            oversized_rejected_total: counters.oversized_rejected_total.load(Ordering::Relaxed),
            admitted_bytes_total: counters.admitted_bytes_total.load(Ordering::Relaxed),
            completed_bytes_total: counters.completed_bytes_total.load(Ordering::Relaxed),
            wait_micros_total: counters.wait_micros_total.load(Ordering::Relaxed),
            service_micros_total: counters.service_micros_total.load(Ordering::Relaxed),
            deadline_promoted_total: counters.deadline_promoted_total.load(Ordering::Relaxed),
        }
    }
}

fn saturating_add(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

fn update_peak_usize(counter: &AtomicUsize, candidate: usize) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        (candidate > current).then_some(candidate)
    });
}

fn update_peak_u64(counter: &AtomicU64, candidate: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        (candidate > current).then_some(candidate)
    });
}
