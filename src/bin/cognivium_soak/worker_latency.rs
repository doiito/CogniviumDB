use std::time::Instant;

use cognivium_soak_certification::{OperationCounts, OperationLatencyClass, OperationLatencySet};

use crate::error::{AppError, Result};

#[derive(Debug, Default)]
pub struct OperationLatencyRecorder {
    evidence: OperationLatencySet,
}

impl OperationLatencyRecorder {
    pub fn measure<T>(
        &mut self,
        class: OperationLatencyClass,
        operation: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.measure_followed(class, None, operation, Ok)
    }

    /// Measures one composite operation and optionally its shared prefix.
    /// Both closures run once; evidence is published only after both succeed.
    /// This is atomic for evidence, not for side effects inside the closures.
    pub fn measure_followed<T, U>(
        &mut self,
        class: OperationLatencyClass,
        shared_class: Option<OperationLatencyClass>,
        shared: impl FnOnce() -> Result<T>,
        follow_up: impl FnOnce(T) -> Result<U>,
    ) -> Result<U> {
        if shared_class == Some(class) {
            return Err(AppError::invalid(
                "shared latency requires distinct operation classes",
            ));
        }
        let started = Instant::now();
        let shared_output = shared()?;
        // None takes no extra clock reading: ordinary measure() keeps its
        // existing start/end pair and shares this same success/error path.
        let shared_sample = shared_class
            .map(|shared_class| elapsed_ns(started).map(|elapsed| (shared_class, elapsed)))
            .transpose()?;
        let output = follow_up(shared_output)?;
        let total_ns = elapsed_ns(started)?;
        if let Some((shared_class, shared_ns)) = shared_sample {
            self.evidence
                .record_pair_ns(shared_class, shared_ns, class, total_ns)?;
        } else {
            self.evidence.record_ns(class, total_ns)?;
        }
        Ok(output)
    }

    pub fn finish(
        self,
        operations: OperationCounts,
        maximum_ns: u64,
    ) -> Result<OperationLatencySet> {
        self.evidence.validate_against(operations)?;
        self.evidence.validate_maximum(maximum_ns)?;
        Ok(self.evidence)
    }
}

fn elapsed_ns(started: Instant) -> Result<u64> {
    Ok(u64::try_from(started.elapsed().as_nanos())
        .map_err(|_| AppError::limit("operation latency exceeds u64 nanoseconds"))?
        .max(1))
}

#[cfg(test)]
#[path = "worker_latency_tests.rs"]
mod shared_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::hint::black_box;
    use std::path::PathBuf;

    #[test]
    fn successful_operations_are_recorded_and_failures_are_not() {
        let mut recorder = OperationLatencyRecorder::default();
        assert_eq!(
            recorder
                .measure(OperationLatencyClass::Query, || Ok(7_u64))
                .unwrap(),
            7
        );
        let failed: Result<()> = recorder.measure(OperationLatencyClass::Write, || {
            Err(AppError::invalid("expected"))
        });
        assert!(failed.is_err());
        assert_eq!(recorder.evidence.query().count(), 1);
        assert_eq!(recorder.evidence.write().count(), 0);
    }

    #[test]
    #[ignore = "requires COGNIVIUM_SOAK_LATENCY_REPORT and an optimized persistent-workspace run"]
    fn operation_latency_recorder_cpu_profile() {
        const SAMPLES: usize = 30;
        const OPERATIONS: u64 = 100_000;
        let report = std::env::var_os("COGNIVIUM_SOAK_LATENCY_REPORT")
            .map(PathBuf::from)
            .expect("COGNIVIUM_SOAK_LATENCY_REPORT is required");
        assert!(report.is_absolute());
        assert!(report.parent().is_some_and(std::path::Path::is_dir));

        let mut baseline_total = Vec::with_capacity(SAMPLES);
        let mut instrumented_total = Vec::with_capacity(SAMPLES);
        for sample in 0..SAMPLES {
            let baseline_arm = || {
                let started = Instant::now();
                for ordinal in 0..OPERATIONS {
                    black_box(ordinal);
                }
                u64::try_from(started.elapsed().as_nanos()).unwrap()
            };
            let instrumented_arm = || {
                let mut recorder = OperationLatencyRecorder::default();
                let started = Instant::now();
                for ordinal in 0..OPERATIONS {
                    recorder
                        .measure(OperationLatencyClass::Query, || Ok(black_box(ordinal)))
                        .unwrap();
                }
                let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap();
                assert_eq!(recorder.evidence.query().count(), OPERATIONS);
                elapsed
            };
            if sample.is_multiple_of(2) {
                baseline_total.push(baseline_arm());
                instrumented_total.push(instrumented_arm());
            } else {
                instrumented_total.push(instrumented_arm());
                baseline_total.push(baseline_arm());
            }
        }
        let baseline = baseline_total
            .iter()
            .map(|total| total / OPERATIONS)
            .collect::<Vec<_>>();
        let instrumented = instrumented_total
            .iter()
            .map(|total| total / OPERATIONS)
            .collect::<Vec<_>>();
        let overhead_total = baseline_total
            .iter()
            .zip(&instrumented_total)
            .map(|(before, after)| after.saturating_sub(*before))
            .collect::<Vec<_>>();
        let overhead = overhead_total
            .iter()
            .map(|total| total / OPERATIONS)
            .collect::<Vec<_>>();
        let baseline_p95 = percentile(&baseline, 95);
        let instrumented_p95 = percentile(&instrumented, 95);
        let overhead_p95 = percentile(&overhead, 95);
        assert!(
            overhead_p95 <= 5_000,
            "latency recorder P95 overhead exceeds 5 us/operation"
        );
        let document = serde_json::json!({
            "schema":"cognivium-soak-latency-recorder-cpu-v1",
            "architecture":std::env::consts::ARCH,
            "samples":SAMPLES,
            "operations_per_sample":OPERATIONS,
            "profile":"production",
            "baseline_total_ns":baseline_total,
            "instrumented_total_ns":instrumented_total,
            "overhead_total_ns":overhead_total,
            "baseline_ns_per_operation":baseline,
            "instrumented_ns_per_operation":instrumented,
            "overhead_ns_per_operation":overhead,
            "baseline_p95_ns_per_operation":baseline_p95,
            "instrumented_p95_ns_per_operation":instrumented_p95,
            "overhead_p95_ns_per_operation":overhead_p95,
            "gate_maximum_overhead_ns_per_operation":5_000,
        });
        std::fs::write(report, serde_json::to_vec_pretty(&document).unwrap()).unwrap();
    }

    fn percentile(values: &[u64], percent: usize) -> u64 {
        let mut ordered = values.to_vec();
        ordered.sort_unstable();
        let rank = (ordered.len() * percent).div_ceil(100);
        ordered[rank - 1]
    }
}
