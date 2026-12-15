//! Low-cardinality process-lifetime telemetry for encrypted index reclamation.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub(super) struct EncryptedReclamationMetrics {
    logical_reclaimed: AtomicU64,
    lease_skips: AtomicU64,
    physical_quarantines: AtomicU64,
    physical_quarantined_bytes: AtomicU64,
    physical_pending: AtomicU64,
    quarantine_purged: AtomicU64,
    quarantine_purged_bytes: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct EncryptedReclamationMetricsSnapshot {
    pub index_generations_reclaimed_total: u64,
    pub index_reclaim_lease_skips_total: u64,
    pub index_artifact_quarantines_total: u64,
    pub index_artifact_quarantined_bytes_total: u64,
    pub index_artifact_physical_pending_total: u64,
    pub index_quarantine_purged_total: u64,
    pub index_quarantine_purged_bytes_total: u64,
}

impl EncryptedReclamationMetrics {
    pub(super) fn record_logical(&self, reclaimed: usize, lease_skips: usize) {
        self.logical_reclaimed
            .fetch_add(as_u64(reclaimed), Ordering::Relaxed);
        self.lease_skips
            .fetch_add(as_u64(lease_skips), Ordering::Relaxed);
    }

    pub(super) fn record_physical(
        &self,
        quarantines: usize,
        quarantined_bytes: u64,
        pending: usize,
        purged: u32,
        purged_bytes: u64,
    ) {
        self.physical_quarantines
            .fetch_add(as_u64(quarantines), Ordering::Relaxed);
        self.physical_quarantined_bytes
            .fetch_add(quarantined_bytes, Ordering::Relaxed);
        self.physical_pending
            .fetch_add(as_u64(pending), Ordering::Relaxed);
        self.quarantine_purged
            .fetch_add(u64::from(purged), Ordering::Relaxed);
        self.quarantine_purged_bytes
            .fetch_add(purged_bytes, Ordering::Relaxed);
    }

    pub(super) fn record_background_purge(&self, purged: u64, purged_bytes: u64, pending: u64) {
        self.quarantine_purged.fetch_add(purged, Ordering::Relaxed);
        self.quarantine_purged_bytes
            .fetch_add(purged_bytes, Ordering::Relaxed);
        self.physical_pending.fetch_add(pending, Ordering::Relaxed);
    }

    pub(super) fn snapshot(&self) -> EncryptedReclamationMetricsSnapshot {
        EncryptedReclamationMetricsSnapshot {
            index_generations_reclaimed_total: self.logical_reclaimed.load(Ordering::Relaxed),
            index_reclaim_lease_skips_total: self.lease_skips.load(Ordering::Relaxed),
            index_artifact_quarantines_total: self.physical_quarantines.load(Ordering::Relaxed),
            index_artifact_quarantined_bytes_total: self
                .physical_quarantined_bytes
                .load(Ordering::Relaxed),
            index_artifact_physical_pending_total: self.physical_pending.load(Ordering::Relaxed),
            index_quarantine_purged_total: self.quarantine_purged.load(Ordering::Relaxed),
            index_quarantine_purged_bytes_total: self
                .quarantine_purged_bytes
                .load(Ordering::Relaxed),
        }
    }
}

fn as_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_separates_logical_and_physical_outcomes() {
        let metrics = EncryptedReclamationMetrics::default();
        metrics.record_logical(2, 3);
        metrics.record_physical(5, 7, 11, 13, 17);
        assert_eq!(
            metrics.snapshot(),
            EncryptedReclamationMetricsSnapshot {
                index_generations_reclaimed_total: 2,
                index_reclaim_lease_skips_total: 3,
                index_artifact_quarantines_total: 5,
                index_artifact_quarantined_bytes_total: 7,
                index_artifact_physical_pending_total: 11,
                index_quarantine_purged_total: 13,
                index_quarantine_purged_bytes_total: 17,
            }
        );
    }
}
