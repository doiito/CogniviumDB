use std::fs::{File, OpenOptions};
use std::hint::black_box;
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::Instant;

use cognivium_testkit::benchmark::{
    current_thread_schedstat, distribution, paired_change_ci95, process_io_counters,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde_json::json;

use super::*;

fn baseline_read_exact_at(file: &File, offset: u64, mut output: &mut [u8]) -> io::Result<()> {
    let requested = u64::try_from(output.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "length overflow"))?;
    offset
        .checked_add(requested)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "offset overflow"))?;
    let mut position = offset;
    while !output.is_empty() {
        match FileExt::read_at(file, output, position) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "zero progress",
                ));
            }
            Ok(read) => {
                position = position.checked_add(read as u64).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "offset overflow")
                })?;
                output = &mut output[read..];
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn data_file(directory: &Path) -> (File, Vec<u8>) {
    let path = directory.join("positioned-read.data");
    let mut state = 0x1d4b_06a2_b63f_9185_u64;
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

fn run_batch(
    file: &File,
    data: &[u8],
    size: usize,
    iterations: usize,
    sample: usize,
    candidate: bool,
) -> (u64, PositionedReadReceipt) {
    let mut output = vec![0_u8; size];
    let mut checksum = 0_u64;
    let mut total = PositionedReadReceipt::default();
    let slots = (data.len() - size) / 4096 + 1;
    for iteration in 0..iterations {
        let slot = (iteration * 73 + sample * 29) % slots;
        let offset = slot * 4096;
        if candidate {
            let receipt = read_exact_at(file, offset as u64, &mut output).unwrap();
            total.backend_calls = total.backend_calls.saturating_add(receipt.backend_calls);
            total.bytes = total.bytes.saturating_add(receipt.bytes);
            total.interrupts = total.interrupts.saturating_add(receipt.interrupts);
            total.short_progress = total.short_progress.saturating_add(receipt.short_progress);
        } else {
            baseline_read_exact_at(file, offset as u64, &mut output).unwrap();
        }
        checksum = checksum.rotate_left(7)
            ^ u64::from(output[0])
            ^ (u64::from(output[size - 1]) << 17)
            ^ offset as u64;
        black_box(&output);
    }
    (checksum, total)
}

#[test]
#[ignore = "requires new COGNIVIUM_POSITIONED_IO_BENCH_REPORT on persistent storage"]
fn positioned_read_kernel_ab() {
    let (report, mut environment) =
        report_from_env("COGNIVIUM_POSITIONED_IO_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(
        "warm buffered positioned reads after explicit full warmup; not physical-HDD certification"
    );
    let report_path =
        std::path::PathBuf::from(std::env::var("COGNIVIUM_POSITIONED_IO_BENCH_REPORT").unwrap());
    let directory = tempfile::Builder::new()
        .prefix(".cognivium-positioned-io-")
        .tempdir_in(report_path.parent().unwrap())
        .unwrap();
    let (file, data) = data_file(directory.path());
    let mut warm = vec![0_u8; data.len()];
    read_exact_at(&file, 0, &mut warm).unwrap();
    assert_eq!(warm, data);

    let process_before = process_io_counters();
    let mut cases = Vec::new();
    for size in [32 * 1024, 1024 * 1024] {
        let iterations = (32 * 1024 * 1024 / size).max(8);
        let mut wall = [Vec::new(), Vec::new()];
        let mut cpu = [Vec::new(), Vec::new()];
        let mut run_delay = [Vec::new(), Vec::new()];
        let mut checksums = [Vec::new(), Vec::new()];
        let mut candidate_receipts = Vec::new();
        for sample in 0..30 {
            for candidate in [sample % 2 == 1, sample % 2 == 0] {
                let arm = usize::from(candidate);
                let sched_before = current_thread_schedstat().unwrap();
                let started = Instant::now();
                let (checksum, receipt) =
                    run_batch(&file, &data, size, iterations, sample, candidate);
                wall[arm].push(started.elapsed().as_nanos() as u64);
                let sched =
                    thread_schedstat_delta(sched_before, current_thread_schedstat().unwrap())
                        .unwrap();
                cpu[arm].push(sched);
                run_delay[arm].push(sched.run_delay_ns);
                checksums[arm].push(checksum);
                if candidate {
                    assert_eq!(receipt.backend_calls, iterations as u64);
                    assert_eq!(receipt.bytes, (size * iterations) as u64);
                    assert_eq!(receipt.interrupts, 0);
                    assert_eq!(receipt.short_progress, 0);
                    candidate_receipts.push(receipt);
                }
            }
        }
        assert_eq!(checksums[0], checksums[1]);
        let baseline_cpu = cpu[0]
            .iter()
            .map(|sample| sample.execution_ns)
            .collect::<Vec<_>>();
        let candidate_cpu = cpu[1]
            .iter()
            .map(|sample| sample.execution_ns)
            .collect::<Vec<_>>();
        let cpu_resolution_sufficient = baseline_cpu
            .iter()
            .chain(&candidate_cpu)
            .all(|value| *value > 0);
        let cpu_change =
            cpu_resolution_sufficient.then(|| paired_change_ci95(&baseline_cpu, &candidate_cpu));
        cases.push(json!({
            "read_bytes":size,
            "iterations_per_sample":iterations,
            "bytes_per_sample":size * iterations,
            "baseline_wall":distribution(&wall[0]),
            "candidate_wall":distribution(&wall[1]),
            "candidate_relative_wall_ci95":paired_change_ci95(&wall[0],&wall[1]),
            "baseline_schedstat":thread_schedstat_report(&cpu[0]),
            "candidate_schedstat":thread_schedstat_report(&cpu[1]),
            "candidate_relative_cpu_ci95":cpu_change,
            "cpu_ci_unavailable_reason":(!cpu_resolution_sufficient).then_some(
                "current-thread schedstat resolution produced at least one zero execution delta"
            ),
            "baseline_run_delay":distribution(&run_delay[0]),
            "candidate_run_delay":distribution(&run_delay[1]),
            "result_checksums":checksums[0],
            "candidate_receipts":candidate_receipts,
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
    write_report(
        report,
        &json!({
            "schema":1,
            "kind":"positioned-read-common-kernel-ab",
            "environment":environment,
            "samples_per_arm":30,
            "arms":["previous_inline_loop","common_positioned_kernel"],
            "scope":"same opened persistent file; warm buffered reads; direct baseline and candidate have identical exact-read semantics; no governor, codec, CRC, Engine, cold cache or leaf block counters",
            "process_io_delta":process_delta,
            "cases":cases,
        }),
    )
    .unwrap();
}
