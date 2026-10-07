use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cognivium_index_api::{ExternalBuildReceipt, ExternalWorkspaceUsage};
use serde::Serialize;

#[derive(Debug, Default)]
pub(crate) struct ExternalBuildMetrics {
    source_pull_calls_total: AtomicU64,
    source_pull_records_total: AtomicU64,
    source_pull_errors_total: AtomicU64,
    source_pull_deadline_errors_total: AtomicU64,
    source_pull_elapsed_micros_total: AtomicU64,
    source_pull_elapsed_micros_max: AtomicU64,
    successful_builds: AtomicU64,
    rejected_builds: AtomicU64,
    source_records_total: AtomicU64,
    source_bytes_total: AtomicU64,
    output_records_total: AtomicU64,
    spill_runs_total: AtomicU64,
    merge_passes_total: AtomicU64,
    final_files_total: AtomicU64,
    final_bytes_total: AtomicU64,
    scratch_peak_bytes_max: AtomicU64,
    scratch_peak_entries_max: AtomicU64,
    workspace_peak_bytes_max: AtomicU64,
    scratch_write_calls_total: AtomicU64,
    scratch_written_bytes_total: AtomicU64,
    scratch_open_calls_total: AtomicU64,
    scratch_read_calls_total: AtomicU64,
    scratch_read_bytes_total: AtomicU64,
    scratch_remove_calls_total: AtomicU64,
    final_write_calls_total: AtomicU64,
    final_open_calls_total: AtomicU64,
    final_read_calls_total: AtomicU64,
    final_read_bytes_total: AtomicU64,
    success_elapsed_micros_total: AtomicU64,
    success_elapsed_micros_max: AtomicU64,
    failure_elapsed_micros_total: AtomicU64,
    failure_elapsed_micros_max: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct ExternalBuildMetricsSnapshot {
    pub source_pull_calls_total: u64,
    pub source_pull_records_total: u64,
    pub source_pull_errors_total: u64,
    pub source_pull_deadline_errors_total: u64,
    pub source_pull_elapsed_micros_total: u64,
    pub source_pull_elapsed_micros_max: u64,
    pub successful_builds: u64,
    pub rejected_builds: u64,
    pub source_records_total: u64,
    pub source_bytes_total: u64,
    pub output_records_total: u64,
    pub spill_runs_total: u64,
    pub merge_passes_total: u64,
    pub final_files_total: u64,
    pub final_bytes_total: u64,
    pub scratch_peak_bytes_max: u64,
    pub scratch_peak_entries_max: u64,
    pub workspace_peak_bytes_max: u64,
    pub scratch_write_calls_total: u64,
    pub scratch_written_bytes_total: u64,
    pub scratch_open_calls_total: u64,
    pub scratch_read_calls_total: u64,
    pub scratch_read_bytes_total: u64,
    pub scratch_remove_calls_total: u64,
    pub final_write_calls_total: u64,
    pub final_open_calls_total: u64,
    pub final_read_calls_total: u64,
    pub final_read_bytes_total: u64,
    pub success_elapsed_micros_total: u64,
    pub success_elapsed_micros_max: u64,
    pub failure_elapsed_micros_total: u64,
    pub failure_elapsed_micros_max: u64,
}

impl ExternalBuildMetrics {
    pub(crate) fn record_source_activity(&self, value: crate::observed_source::SourceActivity) {
        increment(&self.source_pull_calls_total, value.calls);
        increment(&self.source_pull_records_total, value.records);
        increment(&self.source_pull_errors_total, value.errors);
        increment(
            &self.source_pull_deadline_errors_total,
            value.deadline_errors,
        );
        increment(
            &self.source_pull_elapsed_micros_total,
            elapsed_micros(value.elapsed),
        );
        maximum(
            &self.source_pull_elapsed_micros_max,
            elapsed_micros(value.max_elapsed),
        );
    }

    pub(crate) fn record_success(
        &self,
        receipt: &ExternalBuildReceipt,
        workspace: ExternalWorkspaceUsage,
        elapsed: Duration,
    ) {
        increment(&self.successful_builds, 1);
        increment(&self.source_records_total, receipt.source_records);
        increment(&self.source_bytes_total, receipt.source_bytes);
        increment(&self.output_records_total, receipt.output_records);
        increment(&self.spill_runs_total, u64::from(receipt.spill_runs));
        increment(&self.merge_passes_total, u64::from(receipt.merge_passes));
        increment(&self.final_files_total, u64::from(receipt.final_file_count));
        increment(&self.final_bytes_total, receipt.final_bytes);
        maximum(&self.scratch_peak_bytes_max, receipt.scratch_peak_bytes);
        maximum(
            &self.scratch_peak_entries_max,
            u64::from(receipt.scratch_peak_entries),
        );
        maximum(
            &self.workspace_peak_bytes_max,
            workspace.workspace_peak_bytes,
        );
        increment(
            &self.scratch_write_calls_total,
            workspace.scratch_write_calls,
        );
        increment(
            &self.scratch_written_bytes_total,
            workspace.scratch_written_bytes,
        );
        increment(&self.scratch_open_calls_total, workspace.scratch_open_calls);
        increment(&self.scratch_read_calls_total, workspace.scratch_read_calls);
        increment(&self.scratch_read_bytes_total, workspace.scratch_read_bytes);
        increment(
            &self.scratch_remove_calls_total,
            workspace.scratch_remove_calls,
        );
        increment(&self.final_write_calls_total, workspace.final_write_calls);
        increment(&self.final_open_calls_total, workspace.final_open_calls);
        increment(&self.final_read_calls_total, workspace.final_read_calls);
        increment(&self.final_read_bytes_total, workspace.final_read_bytes);
        let elapsed = elapsed_micros(elapsed);
        increment(&self.success_elapsed_micros_total, elapsed);
        maximum(&self.success_elapsed_micros_max, elapsed);
    }

    pub(crate) fn record_failure(&self, elapsed: Duration) {
        increment(&self.rejected_builds, 1);
        let elapsed = elapsed_micros(elapsed);
        increment(&self.failure_elapsed_micros_total, elapsed);
        maximum(&self.failure_elapsed_micros_max, elapsed);
    }

    pub(crate) fn snapshot(&self) -> ExternalBuildMetricsSnapshot {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        ExternalBuildMetricsSnapshot {
            source_pull_calls_total: load(&self.source_pull_calls_total),
            source_pull_records_total: load(&self.source_pull_records_total),
            source_pull_errors_total: load(&self.source_pull_errors_total),
            source_pull_deadline_errors_total: load(&self.source_pull_deadline_errors_total),
            source_pull_elapsed_micros_total: load(&self.source_pull_elapsed_micros_total),
            source_pull_elapsed_micros_max: load(&self.source_pull_elapsed_micros_max),
            successful_builds: load(&self.successful_builds),
            rejected_builds: load(&self.rejected_builds),
            source_records_total: load(&self.source_records_total),
            source_bytes_total: load(&self.source_bytes_total),
            output_records_total: load(&self.output_records_total),
            spill_runs_total: load(&self.spill_runs_total),
            merge_passes_total: load(&self.merge_passes_total),
            final_files_total: load(&self.final_files_total),
            final_bytes_total: load(&self.final_bytes_total),
            scratch_peak_bytes_max: load(&self.scratch_peak_bytes_max),
            scratch_peak_entries_max: load(&self.scratch_peak_entries_max),
            workspace_peak_bytes_max: load(&self.workspace_peak_bytes_max),
            scratch_write_calls_total: load(&self.scratch_write_calls_total),
            scratch_written_bytes_total: load(&self.scratch_written_bytes_total),
            scratch_open_calls_total: load(&self.scratch_open_calls_total),
            scratch_read_calls_total: load(&self.scratch_read_calls_total),
            scratch_read_bytes_total: load(&self.scratch_read_bytes_total),
            scratch_remove_calls_total: load(&self.scratch_remove_calls_total),
            final_write_calls_total: load(&self.final_write_calls_total),
            final_open_calls_total: load(&self.final_open_calls_total),
            final_read_calls_total: load(&self.final_read_calls_total),
            final_read_bytes_total: load(&self.final_read_bytes_total),
            success_elapsed_micros_total: load(&self.success_elapsed_micros_total),
            success_elapsed_micros_max: load(&self.success_elapsed_micros_max),
            failure_elapsed_micros_total: load(&self.failure_elapsed_micros_total),
            failure_elapsed_micros_max: load(&self.failure_elapsed_micros_max),
        }
    }
}

fn increment(counter: &AtomicU64, amount: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

fn maximum(counter: &AtomicU64, value: u64) {
    counter.fetch_max(value, Ordering::Relaxed);
}

fn elapsed_micros(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use cognivium_common::Digest;
    use cognivium_types::CommitSeq;

    use super::*;

    #[test]
    fn source_metrics_merge_concurrently_without_per_record_atomic_work() {
        let metrics = std::sync::Arc::new(ExternalBuildMetrics::default());
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let metrics = metrics.clone();
                scope.spawn(move || {
                    for _ in 0..100 {
                        metrics.record_source_activity(crate::observed_source::SourceActivity {
                            calls: 3,
                            records: 1,
                            errors: 1,
                            deadline_errors: 1,
                            elapsed: Duration::from_nanos(1_500),
                            max_elapsed: Duration::from_nanos(1_200),
                        });
                    }
                });
            }
        });
        let value = metrics.snapshot();
        assert_eq!(value.source_pull_calls_total, 2_400);
        assert_eq!(value.source_pull_records_total, 800);
        assert_eq!(value.source_pull_errors_total, 800);
        assert_eq!(value.source_pull_deadline_errors_total, 800);
        assert_eq!(value.source_pull_elapsed_micros_total, 800);
        assert_eq!(value.source_pull_elapsed_micros_max, 1);
        assert_eq!(value.source_records_total, 0);
        metrics
            .source_pull_calls_total
            .store(u64::MAX, Ordering::Relaxed);
        metrics.record_source_activity(crate::observed_source::SourceActivity {
            calls: 1,
            ..Default::default()
        });
        assert_eq!(metrics.snapshot().source_pull_calls_total, u64::MAX);
    }

    fn receipt(scratch: u64) -> ExternalBuildReceipt {
        ExternalBuildReceipt {
            source_snapshot: CommitSeq(7),
            source_records: 10,
            source_bytes: 1_000,
            output_records: 8,
            spill_runs: 3,
            merge_passes: 2,
            scratch_peak_bytes: scratch,
            scratch_peak_entries: 4,
            final_bytes: 700,
            final_file_count: 3,
            run_chain_digest: Digest::blake3(b"run-chain"),
        }
    }

    fn workspace() -> ExternalWorkspaceUsage {
        ExternalWorkspaceUsage {
            workspace_peak_bytes: 1_000,
            scratch_write_calls: 2,
            scratch_written_bytes: 1_200,
            scratch_open_calls: 3,
            scratch_read_calls: 7,
            scratch_read_bytes: 2_400,
            scratch_read_errors: 0,
            scratch_remove_calls: 2,
            final_write_calls: 3,
            final_written_bytes: 700,
            final_open_calls: 3,
            final_read_calls: 9,
            final_read_bytes: 1_400,
            ..Default::default()
        }
    }

    #[test]
    fn success_failure_sums_and_maxima_are_monotonic() {
        let metrics = ExternalBuildMetrics::default();
        metrics.record_success(&receipt(900), workspace(), Duration::from_micros(11));
        metrics.record_success(&receipt(800), workspace(), Duration::from_micros(7));
        metrics.record_failure(Duration::from_micros(13));
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.successful_builds, 2);
        assert_eq!(snapshot.rejected_builds, 1);
        assert_eq!(snapshot.source_records_total, 20);
        assert_eq!(snapshot.source_bytes_total, 2_000);
        assert_eq!(snapshot.output_records_total, 16);
        assert_eq!(snapshot.spill_runs_total, 6);
        assert_eq!(snapshot.merge_passes_total, 4);
        assert_eq!(snapshot.final_files_total, 6);
        assert_eq!(snapshot.final_bytes_total, 1_400);
        assert_eq!(snapshot.scratch_peak_bytes_max, 900);
        assert_eq!(snapshot.scratch_peak_entries_max, 4);
        assert_eq!(snapshot.workspace_peak_bytes_max, 1_000);
        assert_eq!(snapshot.scratch_write_calls_total, 4);
        assert_eq!(snapshot.scratch_written_bytes_total, 2_400);
        assert_eq!(snapshot.scratch_open_calls_total, 6);
        assert_eq!(snapshot.scratch_read_calls_total, 14);
        assert_eq!(snapshot.scratch_read_bytes_total, 4_800);
        assert_eq!(snapshot.scratch_remove_calls_total, 4);
        assert_eq!(snapshot.final_write_calls_total, 6);
        assert_eq!(snapshot.final_open_calls_total, 6);
        assert_eq!(snapshot.final_read_calls_total, 18);
        assert_eq!(snapshot.final_read_bytes_total, 2_800);
        assert_eq!(snapshot.success_elapsed_micros_total, 18);
        assert_eq!(snapshot.success_elapsed_micros_max, 11);
        assert_eq!(snapshot.failure_elapsed_micros_total, 13);
        assert_eq!(snapshot.failure_elapsed_micros_max, 13);
    }
}
