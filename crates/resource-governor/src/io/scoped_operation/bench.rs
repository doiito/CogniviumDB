use std::hint::black_box;
use std::time::Instant;

use cognivium_common::Digest;
use cognivium_testkit::benchmark::{
    distribution, paired_change_ci95, report_from_env, write_report,
};
use serde_json::{Value, json};

use super::*;

const ITERATIONS: u64 = 200_000;
const PAIRS: usize = 30;

#[test]
#[ignore = "production-profile CPU measurement; requires persistent COGNIVIUM_SCOPED_IO_REPORT"]
fn scoped_io_observer_selection_cpu_ab() {
    if cfg!(debug_assertions) {
        panic!("requires production profile");
    }
    let (report, environment) = report_from_env("COGNIVIUM_SCOPED_IO_REPORT").unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory = SharedMemoryBudget::new(4096);
    let operation = governor
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(Duration::from_secs(60)),
        )
        .unwrap();
    let cases = vec![
        paired("unobserved", &governor, &governor),
        paired("explicit_observer", &operation.bound, &operation.bound),
        operation
            .run(|| Ok(paired("active_scope", &operation.bound, &governor)))
            .unwrap(),
    ];
    assert_eq!(
        operation.seal().unwrap(),
        DeviceIoOperationReceipt::default()
    );
    drop(operation);
    assert_eq!(memory.usage().used, 0);
    write_report(report, &json!({
        "schema": 1,
        "kind": "scoped-io-observer-selection-cpu-ab",
        "environment": environment,
        "scope": "Selector-only resident CPU measurement, not complete admission, queue, syscall, database throughput, physical HDD, native ARM64 or end-to-end performance certification.",
        "input_digest": Digest::blake3(b"observer-selector;iterations=200000;pairs=30;alternating-order;unobserved,explicit,scoped"),
        "pairs": PAIRS,
        "selections_per_sample": ITERATIONS,
        "cases": cases,
    })).unwrap();
}

fn paired(name: &str, baseline: &DeviceIoGovernor, candidate: &DeviceIoGovernor) -> Value {
    let actual = resolve(candidate).unwrap();
    assert_eq!(actual.is_some(), baseline.1.is_some());
    if let (Some(actual), Some(expected)) = (actual, &baseline.1) {
        assert!(actual.shares_account(expected));
    }
    black_box(time_selection(baseline, false));
    black_box(time_selection(candidate, true));
    let mut before = Vec::with_capacity(PAIRS);
    let mut after = Vec::with_capacity(PAIRS);
    for pair in 0..PAIRS {
        for new in if pair % 2 == 0 {
            [false, true]
        } else {
            [true, false]
        } {
            let elapsed = time_selection(if new { candidate } else { baseline }, new);
            if new {
                after.push(elapsed);
            } else {
                before.push(elapsed);
            }
        }
    }
    let mean_per_selection = |samples: &[u64]| {
        samples.iter().map(|&value| value as f64).sum::<f64>()
            / samples.len() as f64
            / ITERATIONS as f64
    };
    json!({
        "case": name,
        "baseline_batch_ns": distribution(&before),
        "candidate_batch_ns": distribution(&after),
        "baseline_samples_ns": before,
        "candidate_samples_ns": after,
        "baseline_mean_ns_per_selection": mean_per_selection(&before),
        "candidate_mean_ns_per_selection": mean_per_selection(&after),
        "candidate_relative_to_baseline_ci95": paired_change_ci95(&before, &after),
    })
}

fn time_selection(governor: &DeviceIoGovernor, scoped: bool) -> u64 {
    let start = Instant::now();
    if scoped {
        for _ in 0..ITERATIONS {
            drop(black_box(resolve(black_box(governor)).unwrap()));
        }
    } else {
        for _ in 0..ITERATIONS {
            // The prior selector only used this handle's explicit observer.
            drop(black_box(black_box(governor).1.clone()));
        }
    }
    start.elapsed().as_nanos().try_into().unwrap()
}
