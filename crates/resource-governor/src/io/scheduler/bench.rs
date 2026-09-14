use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::{Duration, Instant};

use cognivium_common::Digest;
use cognivium_testkit::benchmark::{
    distribution, paired_change_ci95, report_from_env, write_report,
};
use serde_json::json;

use super::*;
use crate::{IoRequest, IoRequestKind};

const QUEUED: usize = 4_096;
const ITERATIONS: usize = 128;
const SAMPLES: usize = 30;

#[test]
#[ignore = "requires COGNIVIUM_IO_SCHEDULER_REPORT on persistent storage"]
fn indexed_scheduler_ab() {
    let (report, mut environment) = report_from_env("COGNIVIUM_IO_SCHEDULER_REPORT").unwrap();
    environment["storage_scope"] = json!(
        "report and build artifacts are on the persistent workspace filesystem; timed input is resident scheduler state and performs no device I/O"
    );
    let mut cases = Vec::new();
    for workloads in [1, 64, 4_096] {
        assert_equivalent_selection_trace(workloads);
        let mut legacy_samples = Vec::with_capacity(SAMPLES);
        let mut indexed_samples = Vec::with_capacity(SAMPLES);
        for sample in 0..SAMPLES {
            let order = if sample % 2 == 0 { [0, 1] } else { [1, 0] };
            for arm in order {
                let elapsed = if arm == 0 {
                    time_legacy(workloads)
                } else {
                    time_indexed(workloads)
                };
                if arm == 0 {
                    legacy_samples.push(elapsed);
                } else {
                    indexed_samples.push(elapsed);
                }
            }
        }
        cases.push(json!({
            "queued_waiters": QUEUED,
            "active_workloads": workloads,
            "selections_per_sample": ITERATIONS,
            "legacy_full_waiter_scan": distribution(&legacy_samples),
            "indexed_workload_heads": distribution(&indexed_samples),
            "indexed_relative_to_legacy_ci95": paired_change_ci95(&legacy_samples, &indexed_samples),
        }));
    }
    write_report(
        report,
        &json!({
            "schema": 1,
            "kind": "deadline-indexed-device-io-scheduler-cpu-ab",
            "environment": environment,
            "input_digest": Digest::blake3(b"queued=4096;workloads=1,64,4096;iterations=128;equal-deadlines"),
            "scope": "Production-profile resident CPU comparison. Both arms choose identical class/workload FIFO results. The baseline rebuilds workload heads by scanning every waiter; the candidate scans indexed workload heads and applies the deadline window. No file read, fsync, block I/O, cold-cache or physical-HDD claim.",
            "cases": cases,
        }),
    )
    .unwrap();
}

fn assert_equivalent_selection_trace(workloads: usize) {
    let (mut waiters, mut scheduler) = fixture(workloads);
    let config = IoGovernorConfig::default();
    let counters = AtomicIoCounters::default();
    let mut last = None;
    for _ in 0..ITERATIONS {
        let expected = legacy_select(&waiters, IoClass::Interactive, last).unwrap();
        let actual = scheduler.select(&mut waiters, &config, &counters).unwrap();
        assert_eq!((actual.ticket, actual.workload), expected);
        last = Some(expected.1);
    }
}

fn time_legacy(workloads: usize) -> u64 {
    let (waiters, _) = fixture(workloads);
    let start = Instant::now();
    let mut last = None;
    let mut digest = 0u64;
    for _ in 0..ITERATIONS {
        let selected = legacy_select(&waiters, IoClass::Interactive, last).unwrap();
        last = Some(selected.1);
        digest ^= black_box(selected.0);
    }
    black_box(digest);
    start.elapsed().as_nanos().try_into().unwrap_or(u64::MAX)
}

fn time_indexed(workloads: usize) -> u64 {
    let (mut waiters, mut scheduler) = fixture(workloads);
    let config = IoGovernorConfig {
        deadline_slack_millis: 5,
        ..IoGovernorConfig::default()
    };
    let counters = AtomicIoCounters::default();
    let start = Instant::now();
    let mut digest = 0u64;
    for _ in 0..ITERATIONS {
        let selected = scheduler.select(&mut waiters, &config, &counters).unwrap();
        digest ^= black_box(selected.ticket);
    }
    black_box(digest);
    start.elapsed().as_nanos().try_into().unwrap_or(u64::MAX)
}

fn fixture(workloads: usize) -> (BTreeMap<u64, Waiter>, Scheduler) {
    let mut waiters = BTreeMap::new();
    let mut scheduler = Scheduler::default();
    let deadline = Deadline::after(Duration::from_secs(60));
    for ticket in 0..QUEUED as u64 {
        let workload = WorkloadId(ticket % workloads as u64);
        let waiter = Waiter {
            request: IoRequest {
                class: IoClass::Interactive,
                workload,
                bytes: 1,
                kind: IoRequestKind::Data,
            },
            queued_at: Instant::now(),
            deadline,
            admitted: false,
        };
        waiters.insert(ticket, waiter);
        scheduler.enqueue(IoClass::Interactive, workload, ticket, deadline);
    }
    (waiters, scheduler)
}

fn legacy_select(
    waiters: &BTreeMap<u64, Waiter>,
    class: IoClass,
    last: Option<WorkloadId>,
) -> Option<(u64, WorkloadId)> {
    let mut heads = BTreeMap::<WorkloadId, u64>::new();
    for (&ticket, waiter) in waiters {
        if !waiter.admitted && waiter.request.class == class {
            heads.entry(waiter.request.workload).or_insert(ticket);
        }
    }
    let selected = last
        .and_then(|last| heads.range((Excluded(last), Unbounded)).next())
        .or_else(|| heads.first_key_value())?;
    Some((*selected.1, *selected.0))
}
