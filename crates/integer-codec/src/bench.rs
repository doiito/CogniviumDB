use std::fs::OpenOptions;
use std::hint::black_box;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::time::Instant;

use cognivium_testkit::benchmark::block_device::{BlockStatSnapshot, LeafBlockTopology};
use cognivium_testkit::benchmark::{
    ThreadSchedstat, current_thread_schedstat, distribution, paired_change_ci95,
    process_io_counters, report_from_env, thread_schedstat_delta, write_report,
};
use serde_json::json;

use crate::*;

#[test]
#[ignore = "requires persistent COGNIVIUM_INTEGER_CODEC_ROOT and new COGNIVIUM_INTEGER_CODEC_REPORT"]
fn persistent_raw64_for_bitpack_ab() {
    let (report, environment) = report_from_env("COGNIVIUM_INTEGER_CODEC_REPORT").unwrap();
    let root = persistent_root().unwrap();
    let topology = LeafBlockTopology::discover(&root).unwrap();
    let device_before = BlockStatSnapshot::capture(&topology).unwrap();
    let process_before = process_io_counters();
    let mut cases = Vec::new();
    for (name, values) in workloads(32_768) {
        let raw = raw_encode(&values);
        let encoded = encode_integer_column(
            &values,
            &IntegerCodecLimits {
                max_values: values.len(),
                max_blocks: values.len().div_ceil(128),
                max_encoded_bytes: raw.len() + values.len().div_ceil(128) * 40 + 124,
            },
        )
        .unwrap();
        assert_eq!(
            decode_integer_column(&encoded.bytes, &limits(&values))
                .unwrap()
                .0,
            values
        );
        let mut encode_ns: [Vec<u64>; 2] = Default::default();
        let mut decode_ns: [Vec<u64>; 2] = Default::default();
        let mut write_ns: [Vec<u64>; 2] = Default::default();
        let mut cpu: [Vec<_>; 2] = Default::default();
        for sample in 0..30 {
            for position in 0..2 {
                let arm = (sample + position) % 2;
                let before_cpu = current_thread_schedstat().unwrap();
                let start = Instant::now();
                let candidate = if arm == 0 {
                    raw_encode(black_box(&values))
                } else {
                    encode_integer_column(black_box(&values), &limits(&values))
                        .unwrap()
                        .bytes
                };
                encode_ns[arm].push(start.elapsed().as_nanos() as u64);
                cpu[arm].push(
                    thread_schedstat_delta(before_cpu, current_thread_schedstat().unwrap())
                        .unwrap(),
                );
                let start = Instant::now();
                let decoded = if arm == 0 {
                    raw_decode(black_box(&candidate))
                } else {
                    decode_integer_column(black_box(&candidate), &limits(&values))
                        .unwrap()
                        .0
                };
                decode_ns[arm].push(start.elapsed().as_nanos() as u64);
                assert_eq!(decoded, values);
                let path = root.join(format!("integer-{name}-{arm}.bin"));
                let start = Instant::now();
                let mut file = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .open(&path)
                    .unwrap();
                file.write_all(&candidate).unwrap();
                file.sync_all().unwrap();
                write_ns[arm].push(start.elapsed().as_nanos() as u64);
                let mut persisted = Vec::new();
                std::fs::File::open(&path)
                    .unwrap()
                    .read_to_end(&mut persisted)
                    .unwrap();
                assert_eq!(persisted, candidate);
                std::fs::remove_file(path).unwrap();
            }
        }
        cases.push(json!({
            "workload":name,
            "values":values.len(),
            "raw_bytes":raw.len(),
            "encoded_bytes":encoded.bytes.len(),
            "byte_change":encoded.bytes.len() as f64 / raw.len() as f64 - 1.0,
            "codec_receipt":encoded.receipt,
            "raw_encode":distribution(&encode_ns[0]),
            "codec_encode":distribution(&encode_ns[1]),
            "encode_relative_ci95":paired_change_ci95(&encode_ns[0], &encode_ns[1]),
            "raw_decode":distribution(&decode_ns[0]),
            "codec_decode":distribution(&decode_ns[1]),
            "decode_relative_ci95":paired_change_ci95(&decode_ns[0], &decode_ns[1]),
            "raw_write_sync":distribution(&write_ns[0]),
            "codec_write_sync":distribution(&write_ns[1]),
            "write_sync_relative_ci95":paired_change_ci95(&write_ns[0], &write_ns[1]),
            "encode_schedstat":{"raw":compact_cpu_report(&cpu[0]),"codec":compact_cpu_report(&cpu[1])},
        }));
    }
    let device_after = BlockStatSnapshot::capture(&topology).unwrap();
    let device_delta = device_after.checked_delta(&device_before).unwrap();
    let process_after = process_io_counters();
    write_report(
        report,
        &json!({
            "schema":1,
            "kind":"integer-codec-persistent-raw64-for-bitpack-ab",
            "source_revision":cognivium_testkit::benchmark::command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "kernel":IntegerKernelRuntime::default().info(),
            "topology":topology,
            "device_delta":device_delta,
            "process_io":{"before":process_before.map(|v| [v.storage_bytes, v.read_write_calls]),"after":process_after.map(|v| [v.storage_bytes, v.read_write_calls])},
            "scope":"Thirty alternating paired samples per distribution. Raw64 includes canonical LE conversion; codec includes block directory, dual CRC and strong digest. write_sync uses a persistent filesystem and readback but does not control page cache. Leaf counters cover the whole non-exclusive host observation and are not attributed per sample.",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn limits(values: &[u64]) -> IntegerCodecLimits {
    IntegerCodecLimits {
        max_values: values.len(),
        max_blocks: values.len().div_ceil(128),
        max_encoded_bytes: values.len() * 8 + values.len().div_ceil(128) * 40 + 124,
    }
}

fn raw_encode(values: &[u64]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(values.len() * 8);
    for value in values {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    black_box(cognivium_common::checksum::hash(&bytes));
    bytes
}

fn raw_decode(bytes: &[u8]) -> Vec<u64> {
    black_box(cognivium_common::checksum::hash(bytes));
    bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|raw| u64::from_le_bytes(*raw))
        .collect()
}

fn persistent_root() -> std::io::Result<PathBuf> {
    let root = PathBuf::from(
        std::env::var("COGNIVIUM_INTEGER_CODEC_ROOT").map_err(std::io::Error::other)?,
    )
    .canonicalize()?;
    let mount = cognivium_testkit::benchmark::command(
        "findmnt",
        &[
            "-T",
            root.to_str()
                .ok_or_else(|| std::io::Error::other("non-UTF8 root"))?,
            "-n",
            "-o",
            "FSTYPE",
        ],
    )?;
    if root.starts_with("/tmp")
        || root.starts_with("/dev/shm")
        || matches!(mount.as_str(), "tmpfs" | "ramfs")
    {
        return Err(std::io::Error::other(
            "integer codec benchmark requires persistent storage",
        ));
    }
    Ok(root)
}

fn workloads(count: usize) -> Vec<(&'static str, Vec<u64>)> {
    let mut seed = 0x4f1b_c783_991d_52a7_u64;
    let mut random = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    vec![
        ("constant", vec![7; count]),
        (
            "timestamp",
            (0..count)
                .map(|index| 1_700_000_000_000 + index as u64)
                .collect(),
        ),
        (
            "adjacency",
            (0..count)
                .map(|index| 90_000_000 + (index % 4096) as u64)
                .collect(),
        ),
        (
            "random32",
            (0..count).map(|_| random() & u64::from(u32::MAX)).collect(),
        ),
        ("random64", (0..count).map(|_| random()).collect()),
    ]
}

fn compact_cpu_report(samples: &[ThreadSchedstat]) -> serde_json::Value {
    json!({
        "execution":distribution(&samples.iter().map(|value| value.execution_ns).collect::<Vec<_>>()),
        "run_delay":distribution(&samples.iter().map(|value| value.run_delay_ns).collect::<Vec<_>>()),
        "timeslices":distribution(&samples.iter().map(|value| value.timeslices).collect::<Vec<_>>()),
    })
}
