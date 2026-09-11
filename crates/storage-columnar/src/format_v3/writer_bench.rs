//! Opt-in persistent-file A/B for full-block copy versus vectored group emission.
use super::*;
use crate::{ColumnCodecRegistry, PointFilterPolicy, RowOperation};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::json;
use std::fs::OpenOptions;
use std::io::Write;
use std::time::Instant;

#[test]
#[ignore = "requires new COGNIVIUM_WRITER_BENCH_REPORT and persistent COGNIVIUM_WRITER_BENCH_ROOT"]
fn persistent_group_emission_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_WRITER_BENCH_ROOT").expect("root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_WRITER_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(
        "fresh output files with file sync; input is resident; no cache drop or physical-HDD claim"
    );
    let directory = tempfile::Builder::new()
        .prefix("columnar-writer-ab-")
        .tempdir_in(&root)
        .unwrap();
    let codecs = ColumnCodecRegistry::with_builtins();
    let mut cases = Vec::new();
    for (pattern, compression) in [
        ("repeated", PayloadCompression::Raw),
        ("random", PayloadCompression::Raw),
        ("repeated", PayloadCompression::AdaptiveZstdLevel1),
        ("random", PayloadCompression::AdaptiveZstdLevel1),
        ("repeated", PayloadCompression::AdaptiveLz4Fast),
        ("random", PayloadCompression::AdaptiveLz4Fast),
    ] {
        let rows = rows(pattern, 1_024, 4_096);
        let limits = ColumnarLimits {
            row_group_rows: rows.len(),
            point_filter: PointFilterPolicy::blocked_bloom12(),
            payload_compression: compression,
            ..ColumnarLimits::default()
        };
        let mut elapsed = [Vec::new(), Vec::new()];
        let mut write_calls = [0u64; 2];
        let mut physical_write_bytes = [0u64; 2];
        let mut canonical = None;
        let mut encoded_bytes = 0usize;
        for sample in 0..30 {
            for mode in [sample % 2, (sample + 1) % 2] {
                let path = directory
                    .path()
                    .join(format!("{pattern}-{compression:?}-{sample}-{mode}.group"));
                let mut file = OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&path)
                    .unwrap();
                let before = process_io_counters();
                let started = Instant::now();
                let (parts, _) = prepare_group(&rows, &limits, &codecs).unwrap();
                encoded_bytes = parts.total_len;
                if mode == 0 {
                    file.write_all(&parts.into_bytes()).unwrap();
                } else {
                    parts.write_into(&mut file).unwrap();
                }
                file.sync_all().unwrap();
                elapsed[mode].push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                if let (Some(before), Some(after)) = (before, process_io_counters()) {
                    write_calls[mode] = write_calls[mode].saturating_add(
                        after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
                    );
                    physical_write_bytes[mode] = physical_write_bytes[mode].saturating_add(
                        after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
                    );
                }
                let bytes = std::fs::read(&path).unwrap();
                assert_eq!(bytes.len(), encoded_bytes);
                match &canonical {
                    Some(expected) => assert_eq!(&bytes, expected),
                    None => canonical = Some(bytes),
                }
            }
        }
        let canonical = canonical.unwrap();
        cases.push(json!({
            "pattern":pattern,
            "compression":format!("{compression:?}"),
            "rows":rows.len(),
            "payload_bytes_per_row":4096,
            "encoded_bytes":encoded_bytes,
            "canonical_digest":cognivium_common::Digest::blake3(&canonical),
            "legacy_full_block":{"latency":distribution(&elapsed[0]),"additional_block_owner_bytes":encoded_bytes,
                "process_write_calls":write_calls[0],"process_physical_write_bytes":physical_write_bytes[0]},
            "bounded_hybrid_parts":{"latency":distribution(&elapsed[1]),
                "strategy":if encoded_bytes <= GROUP_COALESCE_BYTES {"bounded_coalesce"} else {"vectored"},
                "additional_block_owner_bytes":if encoded_bytes <= GROUP_COALESCE_BYTES {encoded_bytes} else {0},
                "iovec_count":if encoded_bytes <= GROUP_COALESCE_BYTES {1} else {AUTHORITY_COLUMN_COUNT + 4},
                "process_write_calls":write_calls[1],
                "process_physical_write_bytes":physical_write_bytes[1]},
            "hybrid_relative_change_ci95":paired_change_ci95(&elapsed[0], &elapsed[1]),
        }));
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-columnar-group-emission-ab-v2",
            "environment":environment,
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "samples_per_mode":30,
            "alternating_paired_order":true,
            "timed_scope":"authority/filter/page encode, group CRC, file emission and file sync; excludes segment footer and publication",
            "counter_scope":"Linux process counters, not physical device completion or write amplification",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn rows(pattern: &str, count: usize, payload_bytes: usize) -> Vec<PhysicalRow> {
    let mut seed = 0x954a_4e31_778d_28cbu64;
    (0..count)
        .map(|index| {
            let payload = (0..payload_bytes)
                .map(|offset| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    if pattern == "random" {
                        seed as u8
                    } else {
                        (offset % 64) as u8
                    }
                })
                .collect();
            PhysicalRow {
                resource_id: ResourceId::parse(format!("tenant/resource/{index:08}")).unwrap(),
                commit_seq: CommitSeq(1),
                type_url: "bench.WriterRecord".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload,
            }
        })
        .collect()
}
