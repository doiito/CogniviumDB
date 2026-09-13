use std::fs::{File, OpenOptions};
use std::hint::black_box;
use std::io::Write;
use std::path::Path;
use std::time::Instant;

use cognivium_common::positioned_io::{PositionedReadReceipt, read_exact_at};
use cognivium_testkit::benchmark::block_device::{
    BlockStatSnapshot, KERNEL_SECTOR_BYTES, LeafBlockTopology, PhysicalHddRequirements,
};
use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, distribution, paired_change_ci95, process_io_counters,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde_json::{Value, json};

use super::*;

fn data_file(directory: &Path) -> (File, Vec<u8>) {
    let path = directory.join("range-ledger.data");
    let mut state = 0x2eb4_01c9_78a5_d36f_u64;
    let bytes = (0..8 * 1024 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect::<Vec<_>>();
    let mut output = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    output.write_all(&bytes).unwrap();
    output.sync_all().unwrap();
    drop(output);
    (File::open(path).unwrap(), bytes)
}

fn add_receipt(total: &mut PositionedReadReceipt, receipt: PositionedReadReceipt) {
    total.backend_calls = total.backend_calls.saturating_add(receipt.backend_calls);
    total.bytes = total.bytes.saturating_add(receipt.bytes);
    total.interrupts = total.interrupts.saturating_add(receipt.interrupts);
    total.short_progress = total.short_progress.saturating_add(receipt.short_progress);
}

fn run_batch(
    file: &File,
    data: &[u8],
    size: usize,
    iterations: usize,
    sample: usize,
    metrics: Option<&ArtifactRangeReadMetrics>,
) -> (u64, PositionedReadReceipt) {
    let mut output = vec![0_u8; size];
    let mut checksum = 0_u64;
    let mut total = PositionedReadReceipt::default();
    let slots = (data.len() - size) / 4096 + 1;
    for iteration in 0..iterations {
        let slot = (iteration * 73 + sample * 29) % slots;
        let offset = slot * 4096;
        if let Some(metrics) = metrics {
            metrics.record_logical_call();
        }
        let receipt = read_exact_at(file, offset as u64, &mut output).unwrap();
        if let Some(metrics) = metrics {
            metrics.record_backend(receipt, false);
        }
        add_receipt(&mut total, receipt);
        checksum = checksum.rotate_left(7)
            ^ u64::from(output[0])
            ^ (u64::from(output[size - 1]) << 17)
            ^ offset as u64;
        black_box(&output);
    }
    (checksum, total)
}

fn cpu_change(old: &[u64], new: &[u64]) -> (Option<Value>, Option<&'static str>) {
    if old.iter().chain(new).all(|value| *value > 0) {
        (Some(paired_change_ci95(old, new)), None)
    } else {
        (
            None,
            Some("current-thread schedstat resolution produced at least one zero execution delta"),
        )
    }
}

fn snapshot_delta(
    before: ArtifactRangeReadSnapshot,
    after: ArtifactRangeReadSnapshot,
) -> ArtifactRangeReadSnapshot {
    ArtifactRangeReadSnapshot {
        logical_calls: after
            .logical_calls
            .checked_sub(before.logical_calls)
            .unwrap(),
        logical_bytes: after
            .logical_bytes
            .checked_sub(before.logical_bytes)
            .unwrap(),
        logical_errors: after
            .logical_errors
            .checked_sub(before.logical_errors)
            .unwrap(),
        backend_calls: after
            .backend_calls
            .checked_sub(before.backend_calls)
            .unwrap(),
        backend_interrupts: after
            .backend_interrupts
            .checked_sub(before.backend_interrupts)
            .unwrap(),
        backend_short_progress: after
            .backend_short_progress
            .checked_sub(before.backend_short_progress)
            .unwrap(),
        backend_failures: after
            .backend_failures
            .checked_sub(before.backend_failures)
            .unwrap(),
    }
}

#[test]
#[ignore = "requires new COGNIVIUM_ARTIFACT_RANGE_LEDGER_REPORT on persistent storage"]
fn persistent_range_ledger_overhead_ab() {
    let (report, mut environment) =
        report_from_env("COGNIVIUM_ARTIFACT_RANGE_LEDGER_REPORT").unwrap();
    environment["cache_state"] = json!(
        "warm buffered positioned reads after explicit full warmup; not physical-HDD certification"
    );
    let report_path =
        std::path::PathBuf::from(std::env::var("COGNIVIUM_ARTIFACT_RANGE_LEDGER_REPORT").unwrap());
    let directory = tempfile::Builder::new()
        .prefix(".cognivium-range-ledger-")
        .tempdir_in(report_path.parent().unwrap())
        .unwrap();
    let (file, data) = data_file(directory.path());
    let mut warm = vec![0_u8; data.len()];
    read_exact_at(&file, 0, &mut warm).unwrap();
    assert_eq!(warm, data);

    let block_before =
        LeafBlockTopology::discover(report_path.parent().unwrap()).and_then(|topology| {
            BlockStatSnapshot::capture(&topology).map(|snapshot| (topology, snapshot))
        });
    let process_before = process_io_counters();
    let metrics = ArtifactRangeReadMetrics::default();
    let mut cases = Vec::new();
    let mut all_gates_passed = true;
    for (size, upper_limit) in [(32 * 1024, 0.05), (1024 * 1024, 0.03)] {
        let iterations = (32 * 1024 * 1024 / size).max(8);
        let before = metrics.snapshot();
        let mut wall = [Vec::new(), Vec::new()];
        let mut schedstat = [Vec::new(), Vec::new()];
        let mut checksums = [Vec::new(), Vec::new()];
        let mut receipts = [PositionedReadReceipt::default(); 2];
        for sample in 0..30 {
            for candidate in [sample % 2 == 1, sample % 2 == 0] {
                let arm = usize::from(candidate);
                let sched_before = current_thread_schedstat().unwrap();
                let started = Instant::now();
                let (checksum, receipt) = run_batch(
                    &file,
                    &data,
                    size,
                    iterations,
                    sample,
                    candidate.then_some(&metrics),
                );
                wall[arm].push(started.elapsed().as_nanos() as u64);
                schedstat[arm].push(
                    thread_schedstat_delta(sched_before, current_thread_schedstat().unwrap())
                        .unwrap(),
                );
                checksums[arm].push(checksum);
                add_receipt(&mut receipts[arm], receipt);
            }
        }
        assert_eq!(checksums[0], checksums[1]);
        assert_eq!(receipts[0], receipts[1]);
        let delta = snapshot_delta(before, metrics.snapshot());
        assert_eq!(delta.logical_calls, 30 * iterations as u64);
        assert_eq!(delta.logical_bytes, 30 * (size * iterations) as u64);
        assert_eq!(delta.backend_calls, delta.logical_calls);
        assert_eq!(delta.logical_errors, 0);
        assert_eq!(delta.backend_interrupts, 0);
        assert_eq!(delta.backend_short_progress, 0);
        assert_eq!(delta.backend_failures, 0);

        let wall_change = paired_change_ci95(&wall[0], &wall[1]);
        let wall_passed = wall_change["upper"].as_f64().unwrap() <= upper_limit;
        let baseline_cpu = schedstat[0]
            .iter()
            .map(|sample| sample.execution_ns)
            .collect::<Vec<_>>();
        let candidate_cpu = schedstat[1]
            .iter()
            .map(|sample| sample.execution_ns)
            .collect::<Vec<_>>();
        let (cpu_change, cpu_reason) = cpu_change(&baseline_cpu, &candidate_cpu);
        let cpu_passed = cpu_change
            .as_ref()
            .is_none_or(|change| change["upper"].as_f64().unwrap() <= upper_limit);
        all_gates_passed &= wall_passed && cpu_passed;
        cases.push(json!({
            "read_bytes":size,
            "iterations_per_sample":iterations,
            "bytes_per_sample":size * iterations,
            "relative_upper_limit":upper_limit,
            "baseline_wall":distribution(&wall[0]),
            "candidate_wall":distribution(&wall[1]),
            "candidate_relative_wall_ci95":wall_change,
            "wall_gate_passed":wall_passed,
            "baseline_schedstat":thread_schedstat_report(&schedstat[0]),
            "candidate_schedstat":thread_schedstat_report(&schedstat[1]),
            "candidate_relative_cpu_ci95":cpu_change,
            "cpu_ci_unavailable_reason":cpu_reason,
            "cpu_gate_passed":cpu_passed,
            "checksums":checksums[0],
            "backend_receipt_per_arm":receipts[0],
            "candidate_ledger_delta":delta,
        }));
    }
    let process_after = process_io_counters();
    let process_delta = process_before.zip(process_after).map(|(before, after)| {
        json!({
            "read_storage_bytes":after.storage_bytes[0].checked_sub(before.storage_bytes[0]),
            "write_storage_bytes":after.storage_bytes[1].checked_sub(before.storage_bytes[1]),
            "read_syscalls":after.read_write_calls[0].checked_sub(before.read_write_calls[0]),
            "write_syscalls":after.read_write_calls[1].checked_sub(before.read_write_calls[1]),
        })
    });
    let block_device_evidence = match block_before {
        Ok((topology, before)) => match BlockStatSnapshot::capture(&topology)
            .and_then(|after| after.checked_delta(&before))
        {
            Ok(delta) => {
                let sectors_read = delta.sectors_read().unwrap();
                let sectors_written = delta.sectors_written().unwrap();
                let rejections = PhysicalHddRequirements {
                    host_exclusive: false,
                    cache_protocol: Some("warm buffered reads after explicit full warmup"),
                }
                .rejections(&topology);
                json!({
                    "available":true,
                    "topology":topology,
                    "suite_delta":delta.stats,
                    "kernel_sector_bytes":KERNEL_SECTOR_BYTES,
                    "read_bytes":sectors_read.checked_mul(KERNEL_SECTOR_BYTES),
                    "written_bytes":sectors_written.checked_mul(KERNEL_SECTOR_BYTES),
                    "host_exclusive":false,
                    "physical_hdd_certified":false,
                    "physical_hdd_rejections":rejections,
                    "scope":"whole A/B suite; shared-device activity may be included; observation is outside timed arms",
                })
            }
            Err(error) => json!({"available":false,"error":error.to_string()}),
        },
        Err(error) => json!({"available":false,"error":error.to_string()}),
    };
    write_report(
        report,
        &json!({
            "schema":1,
            "kind":"artifact-range-ledger-incremental-overhead-ab",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "implementation_status":command("git", &[
                "status", "--short", "--", "Cargo.toml", "Cargo.lock", "crates/common",
                "crates/index-api", "crates/index-artifact-local", "crates/testkit"
            ]).unwrap(),
            "environment":environment,
            "samples_per_arm":30,
            "arms":["common_positioned_read","common_positioned_read_plus_store_ledger"],
            "scope":"same opened persistent file and exact read kernel; warm buffered reads; incremental Store ledger overhead only; no governor, Provider, codec, CRC, Engine or cold cache; leaf block evidence is suite-scoped and outside timed arms",
            "process_io_delta":process_delta,
            "block_device_evidence":block_device_evidence,
            "all_gates_passed":all_gates_passed,
            "final_candidate_ledger":metrics.snapshot(),
            "cases":cases,
        }),
    )
    .unwrap();
    assert!(
        all_gates_passed,
        "artifact range ledger overhead gate failed"
    );
}
