use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use cognivium_common::Result;
use serde::Serialize;

#[derive(Debug, Clone, Copy)]
pub(crate) enum ExternalBuildStage {
    PlanRevalidation,
    SourceSpill,
    SourceMerge,
    DirectoryLayout,
    DirectoryMerge,
    FinalEmitVerifyRetire,
}

#[derive(Debug, Default)]
struct StageCounters {
    attempts: AtomicU64,
    completions: AtomicU64,
    failures: AtomicU64,
    elapsed_micros_total: AtomicU64,
    elapsed_micros_max: AtomicU64,
}

#[derive(Debug)]
pub(crate) struct PagedFullTextBuildMetrics {
    enabled: bool,
    total: StageCounters,
    plan_revalidation: StageCounters,
    source_spill: StageCounters,
    source_merge: StageCounters,
    directory_layout: StageCounters,
    directory_merge: StageCounters,
    final_emit_verify_retire: StageCounters,
}

impl Default for PagedFullTextBuildMetrics {
    fn default() -> Self {
        Self {
            enabled: true,
            total: StageCounters::default(),
            plan_revalidation: StageCounters::default(),
            source_spill: StageCounters::default(),
            source_merge: StageCounters::default(),
            directory_layout: StageCounters::default(),
            directory_merge: StageCounters::default(),
            final_emit_verify_retire: StageCounters::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct BuildStageMetricsSnapshot {
    pub attempts: u64,
    pub completions: u64,
    pub failures: u64,
    pub elapsed_micros_total: u64,
    pub elapsed_micros_max: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PagedFullTextBuildMetricsSnapshot {
    pub total: BuildStageMetricsSnapshot,
    pub plan_revalidation: BuildStageMetricsSnapshot,
    pub source_spill: BuildStageMetricsSnapshot,
    pub source_merge: BuildStageMetricsSnapshot,
    pub directory_layout: BuildStageMetricsSnapshot,
    pub directory_merge: BuildStageMetricsSnapshot,
    pub final_emit_verify_retire: BuildStageMetricsSnapshot,
}

impl PagedFullTextBuildMetrics {
    #[cfg(feature = "benchmark-internals")]
    pub(crate) fn disabled() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    pub(crate) fn measure_total<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        if !self.enabled {
            return operation();
        }
        self.total.measure(operation)
    }

    pub(crate) fn measure_stage<T>(
        &self,
        stage: ExternalBuildStage,
        operation: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        if !self.enabled {
            return operation();
        }
        self.stage(stage).measure(operation)
    }

    pub(crate) fn snapshot(&self) -> PagedFullTextBuildMetricsSnapshot {
        PagedFullTextBuildMetricsSnapshot {
            total: self.total.snapshot(),
            plan_revalidation: self.plan_revalidation.snapshot(),
            source_spill: self.source_spill.snapshot(),
            source_merge: self.source_merge.snapshot(),
            directory_layout: self.directory_layout.snapshot(),
            directory_merge: self.directory_merge.snapshot(),
            final_emit_verify_retire: self.final_emit_verify_retire.snapshot(),
        }
    }

    fn stage(&self, stage: ExternalBuildStage) -> &StageCounters {
        match stage {
            ExternalBuildStage::PlanRevalidation => &self.plan_revalidation,
            ExternalBuildStage::SourceSpill => &self.source_spill,
            ExternalBuildStage::SourceMerge => &self.source_merge,
            ExternalBuildStage::DirectoryLayout => &self.directory_layout,
            ExternalBuildStage::DirectoryMerge => &self.directory_merge,
            ExternalBuildStage::FinalEmitVerifyRetire => &self.final_emit_verify_retire,
        }
    }
}

impl StageCounters {
    fn measure<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        increment(&self.attempts, 1);
        let started = Instant::now();
        let result = operation();
        let elapsed = elapsed_micros(started.elapsed());
        increment(&self.elapsed_micros_total, elapsed);
        self.elapsed_micros_max
            .fetch_max(elapsed, Ordering::Relaxed);
        if result.is_ok() {
            increment(&self.completions, 1);
        } else {
            increment(&self.failures, 1);
        }
        result
    }

    fn snapshot(&self) -> BuildStageMetricsSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        BuildStageMetricsSnapshot {
            attempts: load(&self.attempts),
            completions: load(&self.completions),
            failures: load(&self.failures),
            elapsed_micros_total: load(&self.elapsed_micros_total),
            elapsed_micros_max: load(&self.elapsed_micros_max),
        }
    }
}

fn elapsed_micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos().div_ceil(1_000))
        .unwrap_or(u64::MAX)
        .max(1)
}

fn increment(counter: &AtomicU64, amount: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

#[cfg(test)]
mod tests {
    use cognivium_common::StableError;

    use super::*;

    #[test]
    fn stage_metrics_count_success_failure_minimum_time_and_maximum() {
        let metrics = PagedFullTextBuildMetrics::default();
        metrics
            .measure_total(|| metrics.measure_stage(ExternalBuildStage::SourceSpill, || Ok(())))
            .unwrap();
        assert_eq!(
            metrics.measure_stage::<()>(ExternalBuildStage::SourceSpill, || {
                Err(StableError::new("TEST", "stage failure"))
            }),
            Err(StableError::new("TEST", "stage failure"))
        );
        assert_eq!(
            metrics.measure_total::<()>(|| Err(StableError::new("TEST", "failure"))),
            Err(StableError::new("TEST", "failure"))
        );
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.total.attempts, 2);
        assert_eq!(snapshot.total.completions, 1);
        assert_eq!(snapshot.total.failures, 1);
        assert!(snapshot.total.elapsed_micros_total >= 2);
        assert!(snapshot.total.elapsed_micros_max >= 1);
        assert_eq!(snapshot.source_spill.attempts, 2);
        assert_eq!(snapshot.source_spill.completions, 1);
        assert_eq!(snapshot.source_spill.failures, 1);
        assert!(snapshot.source_spill.elapsed_micros_total >= 2);
        assert!(
            snapshot.source_spill.elapsed_micros_max <= snapshot.source_spill.elapsed_micros_total
        );
        assert_eq!(
            snapshot.directory_layout,
            BuildStageMetricsSnapshot::default()
        );
    }

    #[test]
    fn counter_overflow_saturates_without_affecting_operations() {
        let counters = StageCounters::default();
        counters.attempts.store(u64::MAX, Ordering::Relaxed);
        counters
            .elapsed_micros_total
            .store(u64::MAX, Ordering::Relaxed);
        counters.measure(|| Ok(())).unwrap();
        let snapshot = counters.snapshot();
        assert_eq!(snapshot.attempts, u64::MAX);
        assert_eq!(snapshot.elapsed_micros_total, u64::MAX);
        assert_eq!(snapshot.completions, 1);
    }
}
