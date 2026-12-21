use std::sync::atomic::Ordering;

use super::Database;

impl Database {
    pub(crate) fn record_query_egress_handoff(&self, encoded_bytes: usize, has_continuation: bool) {
        increment(
            &self.metrics.query_egress_handoff_bytes,
            u64::try_from(encoded_bytes).unwrap_or(u64::MAX),
        );
        if has_continuation {
            increment(&self.metrics.query_egress_continuations, 1);
        }
        increment(&self.metrics.query_egress_handoffs, 1);
    }
}

pub(super) fn increment(counter: &std::sync::atomic::AtomicU64, amount: u64) {
    if amount == 0 {
        return;
    }
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}
