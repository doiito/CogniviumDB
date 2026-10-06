use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;

const QUERY: OperationLatencyClass = OperationLatencyClass::Query;
const SHARED: OperationLatencyClass = OperationLatencyClass::Maintenance;

#[test]
fn shared_value_is_moved_once_and_both_samples_cover_their_operation() {
    let mut recorder = OperationLatencyRecorder::default();
    let calls = Cell::new(0);
    let input = vec![1_u8, 2, 3];
    let output = recorder
        .measure_followed(
            QUERY,
            Some(SHARED),
            || {
                assert_eq!(calls.replace(1), 0);
                Ok(input)
            },
            |mut value| {
                assert_eq!(calls.replace(2), 1);
                value.push(4);
                Ok(value)
            },
        )
        .unwrap();
    assert_eq!(output, [1, 2, 3, 4]);
    assert_eq!(calls.get(), 2);
    let evidence = recorder
        .finish(
            OperationCounts {
                graph_query: 1,
                index_operation: 1,
                ..OperationCounts::default()
            },
            u64::MAX,
        )
        .unwrap();
    assert_eq!(evidence.query().count(), 1);
    assert_eq!(evidence.maintenance().count(), 1);
    assert_eq!(evidence.write().count(), 0);
    assert!(evidence.maintenance().minimum_ns() > 0);
    assert!(evidence.query().minimum_ns() >= evidence.maintenance().minimum_ns());
}

#[test]
fn unshared_follow_up_returns_its_value_with_only_one_sample() {
    let mut recorder = OperationLatencyRecorder::default();
    assert_eq!(
        recorder
            .measure_followed(QUERY, None, || Ok(8_u64), |value| Ok(value + 1))
            .unwrap(),
        9
    );
    assert_eq!(recorder.evidence.query().count(), 1);
    assert_eq!(recorder.evidence.maintenance().count(), 0);
    assert_eq!(recorder.evidence.write().count(), 0);
    assert!(recorder.evidence.query().minimum_ns() > 0);
}

#[test]
fn either_closure_error_preserves_all_existing_evidence() {
    for shared_class in [None, Some(SHARED)] {
        for first_fails in [true, false] {
            let mut recorder = OperationLatencyRecorder::default();
            recorder
                .evidence
                .record_ns(OperationLatencyClass::Write, 17)
                .unwrap();
            let before = recorder.evidence.clone();
            let calls = Cell::new(0);
            let result = recorder.measure_followed(
                QUERY,
                shared_class,
                || {
                    calls.set(calls.get() + 1);
                    if first_fails {
                        Err(AppError::invalid("shared fixture error"))
                    } else {
                        Ok(7)
                    }
                },
                |value| {
                    assert_eq!(value, 7);
                    calls.set(calls.get() + 1);
                    Err::<(), _>(AppError::invalid("follow-up fixture error"))
                },
            );
            let expected = if first_fails {
                "shared fixture error"
            } else {
                "follow-up fixture error"
            };
            assert_eq!(
                result.unwrap_err().to_string(),
                format!("SOAK_COMMAND_INVALID: {expected}")
            );
            assert_eq!(calls.get(), if first_fails { 1 } else { 2 });
            assert_eq!(recorder.evidence, before);
        }
    }
}

#[test]
fn either_closure_panic_does_not_publish_success_samples() {
    for shared_class in [None, Some(SHARED)] {
        for first_panics in [true, false] {
            let mut recorder = OperationLatencyRecorder::default();
            let before = recorder.evidence.clone();
            let calls = Cell::new(0);
            let result = catch_unwind(AssertUnwindSafe(|| {
                recorder.measure_followed(
                    QUERY,
                    shared_class,
                    || {
                        calls.set(calls.get() + 1);
                        assert!(!first_panics, "shared fixture panic");
                        Ok(7)
                    },
                    |value| -> Result<()> {
                        assert_eq!(value, 7);
                        calls.set(calls.get() + 1);
                        panic!("follow-up fixture panic");
                    },
                )
            }));
            assert!(result.is_err());
            assert_eq!(calls.get(), if first_panics { 1 } else { 2 });
            assert_eq!(recorder.evidence, before);
        }
    }
}

#[test]
fn same_class_is_rejected_before_either_closure_runs() {
    for class in [QUERY, SHARED, OperationLatencyClass::Write] {
        let mut recorder = OperationLatencyRecorder::default();
        let before = recorder.evidence.clone();
        let calls = Cell::new(0);
        let result = recorder.measure_followed(
            class,
            Some(class),
            || {
                calls.set(calls.get() + 1);
                Ok(())
            },
            |()| {
                calls.set(calls.get() + 1);
                Ok(())
            },
        );
        assert!(
            result
                .unwrap_err()
                .to_string()
                .starts_with("SOAK_COMMAND_INVALID:")
        );
        assert_eq!(calls.get(), 0);
        assert_eq!(recorder.evidence, before);
    }
}

#[test]
fn first_or_second_histogram_overflow_cannot_publish_partial_success() {
    for overflowing in [QUERY, SHARED] {
        let mut recorder = OperationLatencyRecorder::default();
        recorder.evidence.record_ns(overflowing, u64::MAX).unwrap();
        let before = recorder.evidence.clone();
        let calls = Cell::new(0);
        let result = recorder.measure_followed(
            QUERY,
            Some(SHARED),
            || {
                calls.set(calls.get() + 1);
                Ok(7)
            },
            |value| {
                assert_eq!(value, 7);
                calls.set(calls.get() + 1);
                Ok(())
            },
        );
        assert!(result.unwrap_err().to_string().starts_with("SOAK_LIMIT:"));
        assert_eq!(calls.get(), 2);
        assert_eq!(recorder.evidence, before);
    }
}
