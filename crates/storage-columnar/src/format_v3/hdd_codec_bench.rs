//! Opt-in, paired codec measurements using fresh files on persistent storage.
use super::*;
use crate::RowOperation;
use cognivium_page_codec::{CompressionProbe, CompressionProbeKey, FIRST_EXTENSION_PROBE_ID};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::ResourceId;
use serde_json::json;
use std::fs::OpenOptions;
use std::hint::black_box;
use std::time::Instant;

const ROWS: usize = 512;
const PAYLOAD_BYTES: usize = 4096;
const SAMPLES: usize = 30;
const LEGACY_PROBE_KEY: CompressionProbeKey = CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID, 1);

#[derive(Debug)]
struct LegacyCompressionProbe;

impl CompressionProbe for LegacyCompressionProbe {
    fn key(&self) -> CompressionProbeKey {
        LEGACY_PROBE_KEY
    }

    fn name(&self) -> &'static str {
        "legacy_sample_probe"
    }

    fn should_attempt(&self, page: &[u8]) -> bool {
        legacy_should_attempt(page)
    }
}

#[test]
#[ignore = "requires new COGNIVIUM_LZ4_HDD_REPORT and persistent COGNIVIUM_LZ4_HDD_ROOT"]
fn persistent_codec_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_LZ4_HDD_ROOT").expect("persistent root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_LZ4_HDD_REPORT").unwrap();
    environment["cache_state"] = json!(
        "fresh output plus file sync; immediate reopen is warm/OS-cache-unknown; no cache drop or physical-HDD claim"
    );
    let directory = tempfile::Builder::new()
        .prefix("columnar-codec-ab-")
        .tempdir_in(&root)
        .unwrap();
    let codecs = ColumnCodecRegistry::with_builtins();
    let strategies = [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveLz4Fast,
        PayloadCompression::AdaptiveZstdLevel1,
    ];
    let mut cases = Vec::new();
    for page_bytes in [16 * 1024, 32 * 1024, 64 * 1024] {
        for pattern in ["repeated", "mixed", "random"] {
            let rows = rows(pattern);
            let mut encode_sync = [Vec::new(), Vec::new(), Vec::new()];
            let mut reopen_decode = [Vec::new(), Vec::new(), Vec::new()];
            let mut encoded_bytes = [0usize; 3];
            let mut digests = [String::new(), String::new(), String::new()];
            let mut write_calls = [0u64; 3];
            let mut physical_write_bytes = [0u64; 3];
            let mut physical_read_bytes = [0u64; 3];
            let mut codec_usage = [PayloadCodecUsage::default(); 3];
            for sample in 0..SAMPLES {
                for position in 0..strategies.len() {
                    let index = (sample + position) % strategies.len();
                    let limits = ColumnarLimits {
                        row_group_rows: ROWS,
                        payload_page_bytes: page_bytes,
                        payload_compression: strategies[index],
                        ..ColumnarLimits::default()
                    };
                    let path = directory
                        .path()
                        .join(format!("{page_bytes}-{pattern}-{sample}-{index}.group"));
                    let mut file = OpenOptions::new()
                        .create_new(true)
                        .write(true)
                        .open(&path)
                        .unwrap();
                    let before = process_io_counters();
                    let started = Instant::now();
                    let (parts, usage) = prepare_group(&rows, &limits, &codecs).unwrap();
                    let current_bytes = parts.total_len;
                    parts.write_into(&mut file).unwrap();
                    file.sync_all().unwrap();
                    encode_sync[index].push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                    drop(file);
                    if let (Some(before), Some(after)) = (before, process_io_counters()) {
                        write_calls[index] = write_calls[index].saturating_add(
                            after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
                        );
                        physical_write_bytes[index] = physical_write_bytes[index].saturating_add(
                            after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
                        );
                    }
                    let before = process_io_counters();
                    let started = Instant::now();
                    let bytes = std::fs::read(&path).unwrap();
                    let (_, decoded, read_usage) =
                        decode_group(&bytes, &limits, &codecs, 0, 0, None).unwrap();
                    reopen_decode[index].push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                    if let (Some(before), Some(after)) = (before, process_io_counters()) {
                        physical_read_bytes[index] = physical_read_bytes[index].saturating_add(
                            after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
                        );
                    }
                    assert_eq!(decoded, rows);
                    assert!(usage.payload_codec.invariants_hold());
                    assert!(read_usage.invariants_hold());
                    if digests[index].is_empty() {
                        encoded_bytes[index] = current_bytes;
                        digests[index] = cognivium_common::Digest::blake3(&bytes).value;
                        codec_usage[index] = usage.payload_codec;
                    } else {
                        assert_eq!(current_bytes, encoded_bytes[index]);
                        assert_eq!(
                            cognivium_common::Digest::blake3(&bytes).value,
                            digests[index]
                        );
                        assert_eq!(usage.payload_codec, codec_usage[index]);
                    }
                    std::fs::remove_file(path).unwrap();
                }
            }
            let names = ["raw", "adaptive_lz4_fast", "adaptive_zstd_level1"];
            let measurements: Vec<_> = names
                .iter()
                .enumerate()
                .map(|(index, name)| {
                    json!({
                        "strategy":name,
                        "encoded_bytes":encoded_bytes[index],
                        "canonical_digest":digests[index],
                        "codec_usage":codec_usage[index],
                        "encode_write_sync":distribution(&encode_sync[index]),
                        "warm_reopen_decode":distribution(&reopen_decode[index]),
                        "process_write_calls":write_calls[index],
                        "process_physical_write_bytes":physical_write_bytes[index],
                        "process_physical_read_bytes":physical_read_bytes[index],
                        "encode_write_sync_vs_raw":(index != 0).then(|| paired_change_ci95(&encode_sync[0], &encode_sync[index])),
                        "warm_reopen_decode_vs_raw":(index != 0).then(|| paired_change_ci95(&reopen_decode[0], &reopen_decode[index])),
                    })
                })
                .collect();
            cases.push(json!({
                "page_bytes":page_bytes,
                "pattern":pattern,
                "rows":ROWS,
                "payload_bytes_per_row":PAYLOAD_BYTES,
                "samples_per_strategy":SAMPLES,
                "rotating_strategy_order":true,
                "measurements":measurements,
            }));
        }
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-columnar-persistent-codec-ab-v1",
            "environment":environment,
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "timed_write_scope":"authority and payload encode, page/column/group CRC, bounded vectored file write and file sync",
            "timed_read_scope":"whole fresh file read from warm/unknown OS cache plus authoritative group and payload decode with CRC",
            "counter_scope":"Linux process counters; not proof of physical device completion or write amplification",
            "cases":cases,
        }),
    )
    .unwrap();
}

#[test]
#[ignore = "requires new COGNIVIUM_COMPRESSION_PROBE_HDD_REPORT and persistent COGNIVIUM_LZ4_HDD_ROOT"]
fn persistent_probe_policy_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_LZ4_HDD_ROOT").expect("persistent root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) =
        report_from_env("COGNIVIUM_COMPRESSION_PROBE_HDD_REPORT").unwrap();
    environment["cache_state"] = json!(
        "fresh output plus file sync; immediate reopen is warm/OS-cache-unknown; no cache drop or physical-HDD claim"
    );
    let directory = tempfile::Builder::new()
        .prefix("columnar-probe-ab-")
        .tempdir_in(&root)
        .unwrap();
    let mut codecs = ColumnCodecRegistry::with_builtins();
    codecs
        .register_compression_probe(std::sync::Arc::new(LegacyCompressionProbe))
        .unwrap();
    let policies = [
        ("legacy", LEGACY_PROBE_KEY),
        (
            "sampled_correlation_v1",
            CompressionProbeKey::sampled_correlation(),
        ),
    ];
    let mut cases = Vec::new();
    for page_bytes in [16 * 1024, 32 * 1024, 64 * 1024] {
        for pattern in ["periodic251", "mixed", "random"] {
            let rows = rows(pattern);
            for (strategy, compression) in [
                ("adaptive_lz4_fast", PayloadCompression::AdaptiveLz4Fast),
                (
                    "adaptive_zstd_level1",
                    PayloadCompression::AdaptiveZstdLevel1,
                ),
            ] {
                let mut encode_sync = [Vec::new(), Vec::new()];
                let mut reopen_decode = [Vec::new(), Vec::new()];
                let mut encoded_bytes = [0usize; 2];
                let mut digests = [String::new(), String::new()];
                let mut physical_write_bytes = [0u64; 2];
                let mut physical_read_bytes = [0u64; 2];
                let mut codec_usage = [PayloadCodecUsage::default(); 2];
                for sample in 0..SAMPLES {
                    for policy in [sample % 2, (sample + 1) % 2] {
                        let limits = ColumnarLimits {
                            row_group_rows: ROWS,
                            payload_page_bytes: page_bytes,
                            payload_compression: compression,
                            payload_compression_probe: policies[policy].1,
                            ..ColumnarLimits::default()
                        };
                        let path = directory.path().join(format!(
                            "probe-{page_bytes}-{pattern}-{strategy}-{sample}-{policy}.group"
                        ));
                        let mut file = OpenOptions::new()
                            .create_new(true)
                            .write(true)
                            .open(&path)
                            .unwrap();
                        let before = process_io_counters();
                        let started = Instant::now();
                        let (parts, usage) = prepare_group(&rows, &limits, &codecs).unwrap();
                        let current_bytes = parts.total_len;
                        parts.write_into(&mut file).unwrap();
                        file.sync_all().unwrap();
                        encode_sync[policy]
                            .push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                        drop(file);
                        if let (Some(before), Some(after)) = (before, process_io_counters()) {
                            physical_write_bytes[policy] = physical_write_bytes[policy]
                                .saturating_add(
                                    after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
                                );
                        }
                        let before = process_io_counters();
                        let started = Instant::now();
                        let bytes = std::fs::read(&path).unwrap();
                        let (_, decoded, read_usage) =
                            decode_group(&bytes, &limits, &codecs, 0, 0, None).unwrap();
                        reopen_decode[policy]
                            .push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                        if let (Some(before), Some(after)) = (before, process_io_counters()) {
                            physical_read_bytes[policy] = physical_read_bytes[policy]
                                .saturating_add(
                                    after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
                                );
                        }
                        assert_eq!(decoded, rows);
                        assert!(usage.payload_codec.invariants_hold());
                        assert!(read_usage.invariants_hold());
                        if digests[policy].is_empty() {
                            encoded_bytes[policy] = current_bytes;
                            digests[policy] = cognivium_common::Digest::blake3(&bytes).value;
                            codec_usage[policy] = usage.payload_codec;
                        } else {
                            assert_eq!(current_bytes, encoded_bytes[policy]);
                            assert_eq!(
                                cognivium_common::Digest::blake3(&bytes).value,
                                digests[policy]
                            );
                            assert_eq!(usage.payload_codec, codec_usage[policy]);
                        }
                        std::fs::remove_file(path).unwrap();
                    }
                }
                if pattern == "random" {
                    assert_eq!(encoded_bytes[0], encoded_bytes[1]);
                    assert_eq!(digests[0], digests[1]);
                    assert_eq!(codec_usage[0].codec_encode.calls, 0);
                    assert_eq!(codec_usage[1].codec_encode.calls, 0);
                } else {
                    assert!(
                        encoded_bytes[1] < encoded_bytes[0],
                        "page_bytes={page_bytes} pattern={pattern} strategy={strategy} bytes={encoded_bytes:?} usage={codec_usage:?}"
                    );
                    assert_eq!(codec_usage[0].codec_encode.calls, 0);
                    assert!(codec_usage[1].compression_accepted_pages > 0);
                }
                let measurements: Vec<_> = policies
                    .iter()
                    .enumerate()
                    .map(|(policy, (name, _))| {
                        json!({
                            "policy":name,
                            "encoded_bytes":encoded_bytes[policy],
                            "canonical_digest":digests[policy],
                            "codec_usage":codec_usage[policy],
                            "encode_write_sync":distribution(&encode_sync[policy]),
                            "warm_reopen_decode":distribution(&reopen_decode[policy]),
                            "process_physical_write_bytes":physical_write_bytes[policy],
                            "process_physical_read_bytes":physical_read_bytes[policy],
                            "encode_write_sync_vs_legacy":(policy == 1).then(|| paired_change_ci95(&encode_sync[0], &encode_sync[1])),
                            "warm_reopen_decode_vs_legacy":(policy == 1).then(|| paired_change_ci95(&reopen_decode[0], &reopen_decode[1])),
                        })
                    })
                    .collect();
                cases.push(json!({
                    "page_bytes":page_bytes,
                    "pattern":pattern,
                    "strategy":strategy,
                    "rows":ROWS,
                    "payload_bytes_per_row":PAYLOAD_BYTES,
                    "samples_per_policy":SAMPLES,
                    "rotating_policy_order":true,
                    "measurements":measurements,
                }));
            }
        }
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-columnar-persistent-compression-probe-ab-v1",
            "environment":environment,
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "timed_write_scope":"probe, codec when selected, authority/payload CRC, bounded vectored file write and file sync",
            "timed_read_scope":"whole fresh file read from warm/unknown OS cache plus authoritative decode and CRC",
            "counter_scope":"Linux process counters; not proof of physical device completion or write amplification",
            "cases":cases,
        }),
    )
    .unwrap();
}

#[test]
#[ignore = "requires new COGNIVIUM_COMPRESSION_PROBE_WRITER_CPU_REPORT on persistent storage"]
fn writer_cpu_probe_policy_ab() {
    let (report, environment) =
        report_from_env("COGNIVIUM_COMPRESSION_PROBE_WRITER_CPU_REPORT").unwrap();
    let mut codecs = ColumnCodecRegistry::with_builtins();
    codecs
        .register_compression_probe(std::sync::Arc::new(LegacyCompressionProbe))
        .unwrap();
    let policies = [
        ("legacy", LEGACY_PROBE_KEY),
        (
            "sampled_correlation_v1",
            CompressionProbeKey::sampled_correlation(),
        ),
    ];
    let mut cases = Vec::new();
    for page_bytes in [16 * 1024, 32 * 1024, 64 * 1024] {
        for pattern in ["repeated", "periodic251", "mixed", "random"] {
            let rows = rows(pattern);
            for (strategy, compression) in [
                ("adaptive_lz4_fast", PayloadCompression::AdaptiveLz4Fast),
                (
                    "adaptive_zstd_level1",
                    PayloadCompression::AdaptiveZstdLevel1,
                ),
            ] {
                let mut elapsed = [Vec::new(), Vec::new()];
                let mut encoded_bytes = [0usize; 2];
                let mut codec_usage = [PayloadCodecUsage::default(); 2];
                for sample in 0..SAMPLES {
                    for policy in [sample % 2, (sample + 1) % 2] {
                        let limits = ColumnarLimits {
                            row_group_rows: ROWS,
                            payload_page_bytes: page_bytes,
                            payload_compression: compression,
                            payload_compression_probe: policies[policy].1,
                            ..ColumnarLimits::default()
                        };
                        let started = Instant::now();
                        let (parts, usage) =
                            prepare_group(black_box(&rows), &limits, &codecs).unwrap();
                        elapsed[policy].push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                        black_box(&parts);
                        assert!(usage.payload_codec.invariants_hold());
                        if encoded_bytes[policy] == 0 {
                            encoded_bytes[policy] = parts.total_len;
                            codec_usage[policy] = usage.payload_codec;
                        } else {
                            assert_eq!(parts.total_len, encoded_bytes[policy]);
                            assert_eq!(usage.payload_codec, codec_usage[policy]);
                        }
                    }
                }
                match pattern {
                    "periodic251" | "mixed" => {
                        assert!(encoded_bytes[1] < encoded_bytes[0]);
                        assert_eq!(codec_usage[0].codec_encode.calls, 0);
                        assert!(codec_usage[1].compression_accepted_pages > 0);
                    }
                    "random" => {
                        assert_eq!(encoded_bytes[0], encoded_bytes[1]);
                        assert_eq!(codec_usage[0].codec_encode.calls, 0);
                        assert_eq!(codec_usage[1].codec_encode.calls, 0);
                    }
                    "repeated" => {
                        assert_eq!(encoded_bytes[0], encoded_bytes[1]);
                        assert!(codec_usage.iter().all(|usage| usage.codec_encode.calls > 0));
                    }
                    _ => unreachable!(),
                }
                let change = paired_change_ci95(&elapsed[0], &elapsed[1]);
                if pattern == "random" {
                    let mean = change["mean_relative_change"].as_f64().unwrap();
                    let upper = change["upper"].as_f64().unwrap();
                    assert!(
                        mean <= 0.05 && upper <= 0.10,
                        "random writer CPU regression: page_bytes={page_bytes} strategy={strategy} mean={mean:.4} upper={upper:.4}"
                    );
                }
                let measurements: Vec<_> = policies
                    .iter()
                    .enumerate()
                    .map(|(policy, (name, _))| {
                        json!({
                            "policy":name,
                            "encoded_bytes":encoded_bytes[policy],
                            "codec_usage":codec_usage[policy],
                            "writer_cpu":distribution(&elapsed[policy]),
                            "writer_cpu_vs_legacy":(policy == 1).then_some(&change),
                        })
                    })
                    .collect();
                cases.push(json!({
                    "page_bytes":page_bytes,
                    "pattern":pattern,
                    "strategy":strategy,
                    "rows":ROWS,
                    "payload_bytes_per_row":PAYLOAD_BYTES,
                    "samples_per_policy":SAMPLES,
                    "rotating_policy_order":true,
                    "measurements":measurements,
                }));
            }
        }
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-columnar-compression-probe-writer-cpu-ab-v1",
            "environment":environment,
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "scope":"resident rows through complete group preparation: probe, selected codec, authority/payload CRC and immutable output parts; excludes file serialization, I/O and fsync",
            "random_gate":{"mean_relative_change_max":0.05,"ci95_upper_max":0.10},
            "cases":cases,
        }),
    )
    .unwrap();
}

fn legacy_should_attempt(page: &[u8]) -> bool {
    const SAMPLE_BYTES: usize = 256;
    const MAX_HIGH_ENTROPY_SYMBOLS: usize = 144;
    const REPETITION_BLOCK_BYTES: usize = 32;
    const REPETITION_BLOCKS: usize = 16;

    if page.len() < 128 {
        return false;
    }
    let stride = page.len().div_ceil(SAMPLE_BYTES);
    let mut symbols = [false; 256];
    let mut unique = 0usize;
    for byte in page.iter().step_by(stride).take(SAMPLE_BYTES) {
        if !symbols[usize::from(*byte)] {
            symbols[usize::from(*byte)] = true;
            unique += 1;
        }
    }
    if unique <= MAX_HIGH_ENTROPY_SYMBOLS {
        return true;
    }
    page.as_chunks::<REPETITION_BLOCK_BYTES>()
        .0
        .iter()
        .take(REPETITION_BLOCKS)
        .enumerate()
        .any(|(index, block)| {
            page.as_chunks::<REPETITION_BLOCK_BYTES>()
                .0
                .iter()
                .take(REPETITION_BLOCKS)
                .skip(index + 1)
                .any(|candidate| candidate == block)
        })
}

fn rows(pattern: &str) -> Vec<PhysicalRow> {
    let mut seed = 0x5bb7_93d1_aa42_7159u64;
    (0..ROWS)
        .map(|row| {
            let payload = (0..PAYLOAD_BYTES)
                .map(|offset| {
                    let global_offset = row * PAYLOAD_BYTES + offset;
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    match pattern {
                        "repeated" => (global_offset % 64) as u8,
                        "periodic251" => (global_offset % 251) as u8,
                        "mixed" if global_offset.is_multiple_of(4) => seed as u8,
                        "mixed" => (global_offset % 64) as u8,
                        "random" => seed as u8,
                        _ => unreachable!(),
                    }
                })
                .collect();
            PhysicalRow {
                resource_id: ResourceId::parse(format!("tenant/codec/{row:08}")).unwrap(),
                commit_seq: CommitSeq(1),
                type_url: "bench.CodecRecord".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload,
            }
        })
        .collect()
}
