//! Fixed-shape encrypted telemetry. Reads only retained state and format counters.
use crate::LocalStorage;
use cognivium_common::publication::{PublicationPhase, RecoveryStatus};
use cognivium_common::{Result, StableError};
use cognivium_types::CommitSeq;
use std::sync::atomic::Ordering;

/// Operational counters; physical bytes come from the original format owner.
/// Unlike maintenance_snapshot, this never audits disk content or takes the
/// maintenance/runtime-owner mutex. Explicit maintenance still validates disk.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct EncryptedStorageOperationalSnapshot {
    pub publication: RecoveryStatus,
    pub logical_head: CommitSeq,
    pub base_watermark: CommitSeq,
    pub durable_delta_watermark: CommitSeq,
    pub range_watermark_bands: usize,
    pub maximum_range_watermark: CommitSeq,
    pub memtable_rows: usize,
    pub memtable_bytes: usize,
    pub memtable_retained_bytes: usize,
    pub memtable_retained_peak_bytes: usize,
    pub memtable_retained_limit_bytes: usize,
    pub metadata_scan_memory: cognivium_common::MemoryUsage,
    pub metadata_scan_memory_rejections: u64,
    pub prepared_write_pending: bool,
    pub base_segments: usize,
    pub base_rows: u64,
    pub base_bytes: u64,
    pub point_gets_total: u64,
    pub point_batch_requests_total: u64,
    pub source_read_calls: u64,
    pub source_read_bytes: u64,
    pub source_read_errors: u64,
    pub freezes_total: u64,
    pub compactions_total: u64,
    pub retired_pending: usize,
    pub lease_skips_total: u64,
    pub quarantined_files_total: u64,
    pub quarantined_bytes_total: u64,
    pub purged_files_total: u64,
    pub purged_bytes_total: u64,
    pub active_bytes: u64,
    pub managed_bytes: u64,
    pub physical_amplification_millis: u64,
}

impl LocalStorage {
    pub fn encrypted_operational_snapshot(&self) -> Result<EncryptedStorageOperationalSnapshot> {
        let physical = self.encrypted_physical.as_ref().ok_or_else(|| {
            StableError::new(
                "STORAGE_ENCRYPTION_REQUIRED",
                "encrypted telemetry requires its original format owner",
            )
        })?;
        let state = self.read_state()?;
        let observed = physical.observed()?;
        let (active_bytes, managed_bytes) = (observed.active, observed.managed);
        let local = self.publication_fence.status();
        let publication = if local.recovery_required {
            local
        } else if self
            .encrypted_runtime
            .as_ref()
            .is_some_and(|runtime| runtime.is_poisoned())
        {
            RecoveryStatus {
                recovery_required: true,
                first_failed_phase: Some(PublicationPhase::MemoryInstall),
            }
        } else {
            physical.publication_status()
        };
        let manifest = &state.file_view.manifest;
        let base_rows = manifest.bases.iter().try_fold(0u64, |total, base| {
            total
                .checked_add(base.file.row_count)
                .ok_or_else(|| crate::limit("base metric row count overflow"))
        })?;
        let base_bytes = manifest.bases.iter().try_fold(0u64, |total, base| {
            total
                .checked_add(base.file.bytes)
                .ok_or_else(|| crate::limit("base metric byte count overflow"))
        })?;
        let mut source_read_calls = 0u64;
        let mut source_read_bytes = 0u64;
        let mut source_read_errors = 0u64;
        for reader in state
            .file_view
            .bases
            .iter()
            .map(|reader| reader.as_ref())
            .chain(state.file_view.runs.iter().map(|run| run.reader()))
        {
            let usage = reader.source_usage();
            source_read_calls = source_read_calls.saturating_add(usage.read_calls);
            source_read_bytes = source_read_bytes.saturating_add(usage.read_bytes);
            source_read_errors = source_read_errors.saturating_add(usage.read_errors);
        }
        let retained = self.delta_budget.usage();
        Ok(EncryptedStorageOperationalSnapshot {
            publication,
            logical_head: state.head,
            base_watermark: manifest.base_watermark,
            durable_delta_watermark: manifest.durable_delta_watermark,
            range_watermark_bands: state.file_view.coverage.bands().len(),
            maximum_range_watermark: state.file_view.coverage.maximum(),
            memtable_rows: state.delta.len(),
            memtable_bytes: state.delta.logical_bytes(),
            memtable_retained_bytes: retained.used,
            memtable_retained_peak_bytes: retained.peak,
            memtable_retained_limit_bytes: retained.limit,
            metadata_scan_memory: self.metadata_memory.usage(),
            metadata_scan_memory_rejections: self.metadata_memory.rejections(),
            prepared_write_pending: self.prepared_gate.is_held(),
            base_segments: manifest.bases.len(),
            base_rows,
            base_bytes,
            point_gets_total: self.point.gets.load(Ordering::Relaxed),
            point_batch_requests_total: self.point.batch_requests.load(Ordering::Relaxed),
            source_read_calls,
            source_read_bytes,
            source_read_errors,
            freezes_total: state.freezes_total,
            compactions_total: state.compactions_total,
            retired_pending: observed.retired_pending,
            lease_skips_total: observed.lease_skips_total,
            quarantined_files_total: observed.quarantined_files_total,
            quarantined_bytes_total: observed.quarantined_bytes_total,
            purged_files_total: observed.purged_files_total,
            purged_bytes_total: observed.purged_bytes_total,
            active_bytes,
            managed_bytes,
            physical_amplification_millis: if active_bytes == 0 {
                0
            } else {
                managed_bytes
                    .checked_mul(1_000)
                    .and_then(|bytes| bytes.checked_div(active_bytes))
                    .unwrap_or(u64::MAX)
            },
        })
    }
}
