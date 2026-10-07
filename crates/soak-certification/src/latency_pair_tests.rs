use super::*;
use crate::latency_wire::{self, LATENCY_SET_BYTES};

const CLASSES: [OperationLatencyClass; 3] = [
    OperationLatencyClass::Query,
    OperationLatencyClass::Write,
    OperationLatencyClass::Maintenance,
];

#[test]
fn all_ordered_pairs_match_single_records_and_existing_wire() {
    for first in CLASSES {
        for second in CLASSES {
            if first == second {
                continue;
            }
            for (first_ns, second_ns) in [
                (0, 0),
                (1, 2),
                (17, 32),
                (33, 1 << 60),
                (u64::MAX, 0),
                (0, u64::MAX),
                (u64::MAX, u64::MAX),
            ] {
                let mut pair = OperationLatencySet::default();
                let mut sequential = pair.clone();
                sequential.record_ns(first, first_ns).unwrap();
                sequential.record_ns(second, second_ns).unwrap();
                pair.record_pair_ns(first, first_ns, second, second_ns)
                    .unwrap();
                assert_eq!(pair, sequential);
                for class in CLASSES {
                    let histogram = pair.histogram(class);
                    let sample = if class == first {
                        Some(first_ns.max(1))
                    } else if class == second {
                        Some(second_ns.max(1))
                    } else {
                        None
                    };
                    assert_eq!(histogram.count(), u64::from(sample.is_some()));
                    assert_eq!(histogram.sum_ns(), sample.unwrap_or(0));
                    assert_eq!(histogram.minimum_ns(), sample.unwrap_or(0));
                    assert_eq!(histogram.maximum_ns(), sample.unwrap_or(0));
                    histogram.validate().unwrap();
                }
                let mut pair_wire = vec![0xa5; LATENCY_SET_BYTES + 16];
                let mut sequential_wire = pair_wire.clone();
                latency_wire::encode(&mut pair_wire, 8, &pair);
                latency_wire::encode(&mut sequential_wire, 8, &sequential);
                assert_eq!(pair_wire, sequential_wire);
                assert_eq!(&pair_wire[..8], &[0xa5; 8]);
                assert_eq!(&pair_wire[LATENCY_SET_BYTES + 8..], &[0xa5; 8]);
                assert_eq!(latency_wire::decode(&pair_wire, 8).unwrap(), pair);
            }
        }
    }
}

#[test]
fn repeated_pairs_preserve_endpoints_counts_and_bucket_storage() {
    for first in CLASSES {
        for second in CLASSES {
            if first == second {
                continue;
            }
            let mut set = OperationLatencySet::default();
            for class in CLASSES {
                set.record_ns(class, 10).unwrap();
            }
            let pointers = CLASSES.map(|class| set.histogram(class).buckets.as_ptr());
            let original = set.clone();
            for (first_ns, second_ns) in [(100, 5), (0, 300), (20, 2)] {
                set.record_pair_ns(first, first_ns, second, second_ns)
                    .unwrap();
            }
            assert_eq!(set.histogram(first).count(), 4);
            assert_eq!(set.histogram(first).sum_ns(), 131);
            assert_eq!(set.histogram(first).minimum_ns(), 1);
            assert_eq!(set.histogram(first).maximum_ns(), 100);
            assert_eq!(set.histogram(second).count(), 4);
            assert_eq!(set.histogram(second).sum_ns(), 317);
            assert_eq!(set.histogram(second).minimum_ns(), 2);
            assert_eq!(set.histogram(second).maximum_ns(), 300);
            for (index, class) in CLASSES.into_iter().enumerate() {
                set.histogram(class).validate().unwrap();
                assert_eq!(set.histogram(class).buckets.as_ptr(), pointers[index]);
                if class != first && class != second {
                    assert_eq!(set.histogram(class), original.histogram(class));
                }
            }
        }
    }
}

#[test]
fn same_class_is_rejected_without_any_change() {
    for class in CLASSES {
        let mut set = OperationLatencySet::default();
        set.record_ns(class, 7).unwrap();
        let original = set.clone();
        assert_eq!(
            set.record_pair_ns(class, 0, class, u64::MAX)
                .unwrap_err()
                .code,
            "SOAK_INVALID"
        );
        assert_eq!(set, original);
    }
}

#[test]
fn either_sample_overflow_leaves_the_entire_set_unchanged() {
    for first in CLASSES {
        for second in CLASSES {
            if first == second {
                continue;
            }
            for failing in [first, second] {
                for failure in 0..4 {
                    let mut set = OperationLatencySet::default();
                    match failure {
                        0 => set.record_ns(failing, u64::MAX).unwrap(),
                        // Deliberately exercise defensive private-state checks
                        // without allocating millions of fixture samples.
                        1 => set.histogram_mut(failing).count = u64::MAX,
                        2 => set.histogram_mut(failing).count = MAX_WINDOW_SAMPLES,
                        3 => set.histogram_mut(failing).buckets[bucket_index(1)] = u32::MAX,
                        _ => unreachable!(),
                    }
                    let original = set.clone();
                    assert_eq!(
                        set.record_pair_ns(first, 1, second, 1).unwrap_err().code,
                        "SOAK_LIMIT"
                    );
                    assert_eq!(set, original, "failure {failure} in {failing:?}");
                    if failing == second {
                        // A sequential implementation would expose a partial
                        // success. The pair must not behave like that counterexample.
                        let mut sequential = original.clone();
                        sequential.record_ns(first, 1).unwrap();
                        assert!(sequential.record_ns(second, 1).is_err());
                        assert_ne!(sequential, original);
                    }
                }
            }
        }
    }
}

#[test]
fn overlapping_samples_obey_operation_mapping_without_summing_wall_time() {
    let mut set = OperationLatencySet::default();
    set.record_pair_ns(
        OperationLatencyClass::Maintenance,
        7,
        OperationLatencyClass::Query,
        10,
    )
    .unwrap();
    set.validate_against(OperationCounts {
        graph_query: 1,
        index_operation: 1,
        ..OperationCounts::default()
    })
    .unwrap();
    set.validate_maximum(10).unwrap();
    assert!(set.validate_maximum(9).is_err());
}
