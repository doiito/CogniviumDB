//! Opt-in, paired codec measurements using fresh files on persistent storage.
use super::*;
use crate::RowOperation;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::ResourceId;
use serde_json::json;
use std::fs::OpenOptions;
use std::time::Instant;

const ROWS: usize = 512;
const PAYLOAD_BYTES: usize = 4096;
const SAMPLES: usize = 30;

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
                        decode_group(&bytes, &limits, &codecs, 0, 0).unwrap();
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

fn rows(pattern: &str) -> Vec<PhysicalRow> {
    let mut seed = 0x5bb7_93d1_aa42_7159u64;
    (0..ROWS)
        .map(|row| {
            let payload = (0..PAYLOAD_BYTES)
                .map(|offset| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    match pattern {
                        "repeated" => (offset % 64) as u8,
                        "mixed" if offset % 4 == 0 => seed as u8,
                        "mixed" => (offset % 64) as u8,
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
