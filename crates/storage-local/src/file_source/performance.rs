//! Opt-in paired measurement of positioned-read admission overhead.
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::Instant;

use cognivium_resource_governor::{DeviceIoGovernor, IoClass, IoGovernorConfig};
use cognivium_storage_columnar::ByteSource;
use cognivium_testkit::benchmark::{
    distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use serde_json::{Value, json};

use super::FileByteSource;

const SAMPLES: usize = 30;
const FILE_BYTES: usize = 64 * 1024 * 1024;
const SEQUENTIAL_CHUNK: usize = 1024 * 1024;
const RANDOM_CHUNK: usize = 32 * 1024;
const RANDOM_READS: usize = 512;

#[derive(Debug)]
struct Workload {
    name: &'static str,
    offsets: Vec<u64>,
    bytes: usize,
}

fn create_input(path: &Path) -> blake3::Hash {
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut block = vec![0u8; SEQUENTIAL_CHUNK];
    for (index, byte) in block.iter_mut().enumerate() {
        *byte = ((index * 131 + index / 251) % 253) as u8;
    }
    let mut digest = blake3::Hasher::new();
    for ordinal in 0..FILE_BYTES / block.len() {
        block[..8].copy_from_slice(&(ordinal as u64).to_le_bytes());
        file.write_all(&block).unwrap();
        digest.update(&block);
    }
    file.sync_all().unwrap();
    digest.finalize()
}

fn workloads() -> [Workload; 2] {
    let sequential = Workload {
        name: "sequential-1mib",
        offsets: (0..FILE_BYTES)
            .step_by(SEQUENTIAL_CHUNK)
            .map(|offset| offset as u64)
            .collect(),
        bytes: SEQUENTIAL_CHUNK,
    };
    let page_slots = (FILE_BYTES - RANDOM_CHUNK) / RANDOM_CHUNK;
    let mut state = 0x8f3a_51c7_29de_640bu64;
    let mut offsets = Vec::with_capacity(RANDOM_READS);
    for _ in 0..RANDOM_READS {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        offsets.push(((state as usize % page_slots) * RANDOM_CHUNK) as u64);
    }
    [
        sequential,
        Workload {
            name: "random-32kib",
            offsets,
            bytes: RANDOM_CHUNK,
        },
    ]
}

fn raw_read_exact(file: &File, mut offset: u64, mut buffer: &mut [u8]) {
    while !buffer.is_empty() {
        let read = file.read_at(buffer, offset).unwrap();
        assert!(read > 0);
        offset += read as u64;
        buffer = &mut buffer[read..];
    }
}

fn probe(buffer: &[u8], value: &mut u64) {
    let first = u64::from_le_bytes(buffer[..8].try_into().unwrap());
    let last = u64::from_le_bytes(buffer[buffer.len() - 8..].try_into().unwrap());
    *value = value.rotate_left(9) ^ first ^ last;
}

fn run_raw(file: &File, workload: &Workload) -> (u64, u64) {
    let mut buffer = vec![0u8; workload.bytes];
    let mut result = 0u64;
    let started = Instant::now();
    for offset in &workload.offsets {
        raw_read_exact(file, *offset, &mut buffer);
        probe(&buffer, &mut result);
    }
    std::hint::black_box(&buffer);
    (u64::try_from(started.elapsed().as_nanos()).unwrap(), result)
}

fn run_governed(source: &FileByteSource, workload: &Workload) -> (u64, u64) {
    let mut buffer = vec![0u8; workload.bytes];
    let mut result = 0u64;
    let started = Instant::now();
    for offset in &workload.offsets {
        source.read_exact_at(*offset, &mut buffer).unwrap();
        probe(&buffer, &mut result);
    }
    std::hint::black_box(&buffer);
    (u64::try_from(started.elapsed().as_nanos()).unwrap(), result)
}

fn counter_delta(
    before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> Value {
    match before.zip(after) {
        Some((before, after)) => json!({
            "read_bytes": after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
            "write_bytes": after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
            "read_calls": after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
            "write_calls": after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
        }),
        None => Value::Null,
    }
}

#[test]
#[ignore = "requires new COGNIVIUM_IO_GOVERNOR_REPORT and persistent COGNIVIUM_IO_GOVERNOR_ROOT"]
fn persistent_positioned_io_governor_ab() {
    let root = std::fs::canonicalize(std::env::var("COGNIVIUM_IO_GOVERNOR_ROOT").unwrap()).unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let directory = tempfile::Builder::new()
        .prefix("io-governor-ab-")
        .tempdir_in(&root)
        .unwrap();
    let path = directory.path().join("input.bin");
    let input_digest = create_input(&path);
    let raw = File::open(&path).unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 4,
        max_inflight_bytes: 4 * 1024 * 1024,
        max_request_bytes: SEQUENTIAL_CHUNK as u64,
        ..Default::default()
    })
    .unwrap();
    let source = FileByteSource::open(&path, governor.clone()).unwrap();
    let before = process_io_counters();
    let mut cases = Vec::new();
    let mut expected_operations = 0u64;
    let mut expected_bytes = 0u64;
    for workload in workloads() {
        let mut baseline = Vec::with_capacity(SAMPLES);
        let mut governed = Vec::with_capacity(SAMPLES);
        let mut baseline_probes = Vec::with_capacity(SAMPLES);
        let mut governed_probes = Vec::with_capacity(SAMPLES);
        for sample in 0..SAMPLES {
            for mode in [sample % 2, (sample + 1) % 2] {
                let (elapsed, result) = if mode == 0 {
                    run_raw(&raw, &workload)
                } else {
                    run_governed(&source, &workload)
                };
                if mode == 0 {
                    baseline.push(elapsed);
                    baseline_probes.push(result);
                } else {
                    governed.push(elapsed);
                    governed_probes.push(result);
                }
            }
        }
        assert_eq!(baseline_probes, governed_probes);
        let operations = u64::try_from(workload.offsets.len()).unwrap() * SAMPLES as u64;
        let bytes = operations * workload.bytes as u64;
        expected_operations += operations;
        expected_bytes += bytes;
        cases.push(json!({
            "workload": workload.name,
            "operations_per_sample": workload.offsets.len(),
            "bytes_per_operation": workload.bytes,
            "baseline": distribution(&baseline),
            "governed": distribution(&governed),
            "governed_over_baseline_ci95": paired_change_ci95(&baseline, &governed),
            "result_probe": format!("{:016x}", baseline_probes[0]),
        }));
    }
    let after = process_io_counters();
    let snapshot = governor.snapshot().unwrap();
    let interactive = &snapshot.classes[&IoClass::Interactive];
    assert_eq!(interactive.completed_total, expected_operations);
    assert_eq!(interactive.completed_bytes_total, expected_bytes);
    assert_eq!(interactive.failed_total, 0);
    assert_eq!(interactive.cancelled_total, 0);
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
    let source_usage = source.usage();
    assert_eq!(source_usage.read_calls, expected_operations);
    assert_eq!(source_usage.read_bytes, expected_bytes);

    let (report, mut environment) = report_from_env("COGNIVIUM_IO_GOVERNOR_REPORT").unwrap();
    environment["cache_state"] = json!(
        "input is created and synced immediately before paired reads; OS cache is not dropped"
    );
    environment["data_mount"] =
        json!("persistent working path only; virtual ROTA=1 is not certified physical HDD");
    write_report(
        report,
        &json!({
            "schema": "cognivium-positioned-io-governor-ab-v1",
            "environment": environment,
            "source_revision": cognivium_testkit::benchmark::command(
                "git", &["rev-parse", "HEAD"]
            ).unwrap(),
            "samples": SAMPLES,
            "input_bytes": FILE_BYTES,
            "input_digest": input_digest.to_hex().to_string(),
            "order": "paired alternating; mode 0 direct FileExt::read_at, mode 1 production FileByteSource",
            "scope": "positioned-read admission overhead only; not checkpoint/recovery/backup, cold-cache or physical-HDD certification",
            "cases": cases,
            "governor": snapshot,
            "source_usage": {
                "read_calls": source_usage.read_calls,
                "read_bytes": source_usage.read_bytes,
                "read_errors": source_usage.read_errors,
            },
            "process_io_delta": counter_delta(before, after),
        }),
    )
    .unwrap();
}
