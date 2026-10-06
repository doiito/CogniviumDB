use super::*;
use cognivium_common::StableError;

#[test]
fn observation_calls_once_and_preserves_success_and_original_error() {
    let mut activity = ExecutionActivity::default();
    let mut calls = 0;
    let value = activity
        .admission
        .observe(|| {
            calls += 1;
            Ok(17)
        })
        .unwrap();
    assert_eq!(value, 17);
    let error = activity
        .preparation
        .observe::<()>(|| {
            calls += 1;
            Err(StableError {
                code: "FIXTURE_FAILURE".into(),
                message: "private input".into(),
                retryable: true,
            })
        })
        .unwrap_err();
    assert_eq!(calls, 2);
    assert_eq!(error.code, "FIXTURE_FAILURE");
    assert_eq!(error.message, "private input");
    assert!(error.retryable);
    let metrics = ExecutionMetrics::default();
    metrics.merge(&activity);
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.admission.attempts_total, 1);
    assert_eq!(snapshot.admission.errors_total, 0);
    assert_eq!(snapshot.preparation.attempts_total, 1);
    assert_eq!(snapshot.preparation.errors_total, 1);
    assert_eq!(snapshot.forward, InferencePhaseSnapshot::default());
    assert_eq!(snapshot.postprocess, InferencePhaseSnapshot::default());
    let json = serde_json::to_string(&snapshot).unwrap();
    assert!(!json.contains("private") && !json.contains("FIXTURE_FAILURE"));
}

#[test]
fn failed_forward_keeps_preparation_work_and_submicrosecond_time() {
    let mut activity = ExecutionActivity {
        input_records: 8,
        active_tokens: 200,
        padded_tokens: 256,
        ..Default::default()
    };
    for _ in 0..100 {
        activity
            .preparation
            .record(&Ok(()), Duration::from_nanos(123));
    }
    activity.forward.record::<()>(
        &Err(StableError::new("DEADLINE_EXCEEDED", "secret")),
        Duration::from_micros(20),
    );
    let metrics = ExecutionMetrics::default();
    metrics.merge(&activity);
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.preparation.elapsed_micros_total, 12);
    assert_eq!(snapshot.forward.attempts_total, 1);
    assert_eq!(snapshot.forward.errors_total, 1);
    assert_eq!(snapshot.forward.deadline_errors_total, 1);
    assert_eq!(snapshot.forward.elapsed_micros_total, 20);
    assert_eq!(snapshot.forward.elapsed_micros_max, 20);
    assert_eq!(snapshot.postprocess.attempts_total, 0);
    assert_eq!(
        (
            snapshot.input_records_total,
            snapshot.active_tokens_total,
            snapshot.padded_tokens_total
        ),
        (8, 200, 256)
    );
}

#[test]
fn counters_and_duration_conversion_saturate() {
    let mut activity = ExecutionActivity {
        input_records: u64::MAX,
        active_tokens: u64::MAX,
        padded_tokens: u64::MAX,
        ..Default::default()
    };
    activity.postprocess = PhaseActivity {
        attempts: u64::MAX,
        errors: u64::MAX,
        deadline_errors: u64::MAX,
        elapsed: Duration::MAX,
        maximum: Duration::MAX,
    };
    activity.postprocess.record::<()>(
        &Err(StableError::new("DEADLINE_EXCEEDED", "")),
        Duration::MAX,
    );
    let metrics = ExecutionMetrics::default();
    metrics.merge(&activity);
    metrics.merge(&activity);
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot.postprocess,
        InferencePhaseSnapshot {
            attempts_total: u64::MAX,
            errors_total: u64::MAX,
            deadline_errors_total: u64::MAX,
            elapsed_micros_total: u64::MAX / 1_000,
            elapsed_micros_max: u64::MAX / 1_000
        }
    );
    assert_eq!(snapshot.input_records_total, u64::MAX);
    assert_eq!(snapshot.active_tokens_total, u64::MAX);
    assert_eq!(snapshot.padded_tokens_total, u64::MAX);
    assert_eq!(snapshot.admission, InferencePhaseSnapshot::default());
}

#[test]
fn completed_concurrent_attempts_merge_exactly_without_a_global_lock() {
    let metrics = ExecutionMetrics::default();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let metrics = &metrics;
            scope.spawn(move || {
                for _ in 0..100 {
                    let mut activity = ExecutionActivity {
                        input_records: 2,
                        active_tokens: 11,
                        padded_tokens: 16,
                        ..Default::default()
                    };
                    activity
                        .preparation
                        .record(&Ok(()), Duration::from_micros(3));
                    metrics.merge(&activity);
                }
            });
        }
    });
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.preparation.attempts_total, 800);
    assert_eq!(snapshot.preparation.elapsed_micros_total, 2400);
    assert_eq!(snapshot.preparation.elapsed_micros_max, 3);
    assert_eq!(snapshot.input_records_total, 1600);
    assert_eq!(snapshot.active_tokens_total, 8800);
    assert_eq!(snapshot.padded_tokens_total, 12800);
}

#[test]
fn submicrosecond_phases_accumulate_across_distinct_attempts() {
    let metrics = ExecutionMetrics::default();
    for _ in 0..1000 {
        let mut activity = ExecutionActivity::default();
        activity
            .admission
            .record(&Ok(()), Duration::from_nanos(123));
        metrics.merge(&activity);
    }
    assert_eq!(metrics.snapshot().admission.attempts_total, 1000);
    assert_eq!(metrics.snapshot().admission.elapsed_micros_total, 123);
    assert_eq!(metrics.snapshot().admission.elapsed_micros_max, 0);
}

#[test]
#[ignore = "explicit optimized four-phase CPU observation cost; not model latency or RSS"]
fn phase_observation_cpu_paired_measurement() {
    use std::hint::black_box;
    const BATCHES: u64 = 100_000;
    fn measure(observe: bool) -> f64 {
        let metrics = ExecutionMetrics::default();
        let started = Instant::now();
        for _ in 0..BATCHES {
            if observe {
                let mut activity = ExecutionActivity::default();
                activity.admission.observe(|| Ok(black_box(1))).unwrap();
                activity.preparation.observe(|| Ok(black_box(2))).unwrap();
                activity.forward.observe(|| Ok(black_box(3))).unwrap();
                activity.postprocess.observe(|| Ok(black_box(4))).unwrap();
                activity.input_records = black_box(8);
                activity.active_tokens = black_box(200);
                activity.padded_tokens = black_box(256);
                metrics.merge(black_box(&activity));
            } else {
                black_box(1);
                black_box(2);
                black_box(3);
                black_box(4);
                black_box(8);
                black_box(200);
                black_box(256);
            }
        }
        let elapsed = started.elapsed().as_nanos() as f64 / BATCHES as f64;
        if observe {
            let snapshot = metrics.snapshot();
            assert_eq!(snapshot.forward.attempts_total, BATCHES);
            assert_eq!(snapshot.input_records_total, BATCHES * 8);
        }
        elapsed
    }
    measure(false);
    measure(true);
    let mut differences = Vec::new();
    for pair in 0..30 {
        let (plain, observed) = if pair % 2 == 0 {
            (measure(false), measure(true))
        } else {
            let observed = measure(true);
            (measure(false), observed)
        };
        eprintln!(
            "inference_observer pair={pair} batches={BATCHES} plain_ns={plain:.3} observed_ns={observed:.3}"
        );
        differences.push(observed - plain);
    }
    differences.sort_by(f64::total_cmp);
    eprintln!(
        "inference_observer CPU-only added_ns_per_batch_p50={:.3} p95={:.3}; no model/RSS/SLA claim",
        differences[14], differences[28]
    );
}
