//! Opt-in persistent-filesystem A/B for full and manifest-bound segment open.
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use cognivium_common::Digest;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_storage_columnar::{
    ByteSource, ColumnCodecRegistry, ColumnarLimits, ExpectedSegmentIntegrity, PayloadCompression,
    PhysicalRow, RowGroupCachePool, RowOperation, SegmentIntegrityState, SegmentReader,
};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::{Value, json};

use crate::file_source::FileByteSource;

const ROWS_PER_GROUP: usize = 8;
const PAYLOAD_BYTES: usize = 16 * 1024;
const SAMPLES: usize = 30;

#[derive(Clone, Copy, Default)]
struct OpenEvidence {
    source_calls: u64,
    source_bytes: u64,
    process_read_calls: u64,
    process_physical_read_bytes: u64,
    skipped_pages: u64,
    skipped_payload_bytes: u64,
}

impl OpenEvidence {
    fn add(&mut self, value: Self) {
        self.source_calls = self.source_calls.saturating_add(value.source_calls);
        self.source_bytes = self.source_bytes.saturating_add(value.source_bytes);
        self.process_read_calls = self
            .process_read_calls
            .saturating_add(value.process_read_calls);
        self.process_physical_read_bytes = self
            .process_physical_read_bytes
            .saturating_add(value.process_physical_read_bytes);
        self.skipped_pages = self.skipped_pages.saturating_add(value.skipped_pages);
        self.skipped_payload_bytes = self
            .skipped_payload_bytes
            .saturating_add(value.skipped_payload_bytes);
    }

    fn json(self) -> Value {
        json!({
            "source_calls":self.source_calls,
            "source_bytes":self.source_bytes,
            "process_read_calls":self.process_read_calls,
            "process_physical_read_bytes":self.process_physical_read_bytes,
            "skipped_payload_pages":self.skipped_pages,
            "skipped_payload_bytes":self.skipped_payload_bytes,
        })
    }
}

#[test]
#[ignore = "requires new COGNIVIUM_DEFERRED_OPEN_REPORT and persistent COGNIVIUM_DEFERRED_OPEN_ROOT"]
fn persistent_manifest_bound_open_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_DEFERRED_OPEN_ROOT").expect("persistent root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_DEFERRED_OPEN_REPORT").unwrap();
    environment["data_mount"] = json!(
        command(
            "findmnt",
            &[
                "-T",
                root.to_str().unwrap(),
                "-n",
                "-o",
                "SOURCE,FSTYPE,TARGET"
            ]
        )
        .unwrap()
    );
    environment["cache_state"] = json!(
        "alternating warm opens after deterministic file creation and sync; no cache drop or physical-HDD claim"
    );
    let directory = tempfile::Builder::new()
        .prefix("deferred-open-ab-")
        .tempdir_in(&root)
        .unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let mut cases = Vec::new();
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for groups in [1usize, 16, 128] {
            cases.push(run_case(
                directory.path(),
                governor.clone(),
                compression,
                groups,
            ));
        }
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-manifest-bound-deferred-open-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "alternating_paired_order":true,
            "samples_per_mode":SAMPLES,
            "rows_per_group":ROWS_PER_GROUP,
            "payload_bytes_per_row":PAYLOAD_BYTES,
            "timed_scope":"production positioned source SegmentReader open; source file open, point oracle and metrics extraction excluded",
            "invariants":"same immutable v3 bytes, row/range/identity and selected point payload; full mode recalculates whole-file BLAKE3/CRC, deferred mode validates routing metadata and page declarations",
            "counter_scope":"software positioned-read counters and Linux process counters; physical bytes may remain zero under warm cache and do not certify HDD latency",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn run_case(
    directory: &Path,
    governor: DeviceIoGovernor,
    compression: PayloadCompression,
    groups: usize,
) -> Value {
    let rows = rows(groups * ROWS_PER_GROUP);
    let limits = ColumnarLimits {
        row_group_rows: ROWS_PER_GROUP,
        max_cached_row_group_bytes: 1,
        payload_page_bytes: 32 * 1024,
        payload_compression: compression,
        ..ColumnarLimits::default()
    };
    let (bytes, canonical) = SegmentReader::build_sorted(rows.clone(), limits.clone()).unwrap();
    let expected = ExpectedSegmentIntegrity {
        digest: Digest::blake3(&bytes),
        crc32: cognivium_common::checksum::hash(&bytes),
        row_count: rows.len(),
    };
    let path = directory.join(format!("{compression:?}-{groups}.cvseg"));
    let mut output = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    output.write_all(&bytes).unwrap();
    output.sync_all().unwrap();
    drop(output);

    let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
    let mut elapsed = [Vec::with_capacity(SAMPLES), Vec::with_capacity(SAMPLES)];
    let mut evidence = [OpenEvidence::default(), OpenEvidence::default()];
    let selected_id = rows.last().unwrap().resource_id.clone();
    let selected_payload = rows.last().unwrap().payload.clone();
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let source = Arc::new(FileByteSource::open(&path, governor.clone()).unwrap());
            let process_before = process_io_counters();
            let started = Instant::now();
            let reader = if mode == 0 {
                SegmentReader::open_source_region_with_cache_and_codecs(
                    source.clone(),
                    0..bytes.len() as u64,
                    limits.clone(),
                    RowGroupCachePool::from_limits(&limits).unwrap(),
                    codecs.clone(),
                )
                .unwrap()
            } else {
                SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                    source.clone(),
                    0..bytes.len() as u64,
                    limits.clone(),
                    RowGroupCachePool::from_limits(&limits).unwrap(),
                    codecs.clone(),
                    expected.clone(),
                )
                .unwrap()
            };
            elapsed[mode].push(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
            let process_after = process_io_counters();
            let source_usage = source.usage();
            let integrity = reader.integrity_usage();
            let (process_read_calls, process_physical_read_bytes) = process_before
                .zip(process_after)
                .map(|(before, after)| {
                    (
                        after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
                        after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
                    )
                })
                .unwrap_or_default();
            evidence[mode].add(OpenEvidence {
                source_calls: source_usage.read_calls,
                source_bytes: source_usage.read_bytes,
                process_read_calls,
                process_physical_read_bytes,
                skipped_pages: integrity.deferred_open_payload_pages,
                skipped_payload_bytes: integrity.deferred_open_payload_bytes,
            });
            assert_eq!(reader.row_count(), rows.len());
            assert_eq!(reader.resource_range(), canonical.resource_range());
            assert_eq!(reader.file_digest(), &expected.digest);
            assert_eq!(reader.file_crc32(), expected.crc32);
            assert_eq!(
                reader.integrity_state(),
                if mode == 0 {
                    SegmentIntegrityState::FullyVerified
                } else {
                    SegmentIntegrityState::DeferredPayload
                }
            );
            assert_eq!(
                reader
                    .visible(&selected_id, CommitSeq(1))
                    .unwrap()
                    .unwrap()
                    .payload,
                selected_payload
            );
        }
    }
    let relative = paired_change_ci95(&elapsed[0], &elapsed[1]);
    let byte_ratio = evidence[1].source_bytes as f64 / evidence[0].source_bytes as f64;
    if groups >= 16 {
        assert!(
            byte_ratio < 0.25,
            "deferred/full source byte ratio={byte_ratio}"
        );
        assert!(relative["upper"].as_f64().unwrap() < 0.0);
    }
    json!({
        "compression":format!("{compression:?}"),
        "groups":groups,
        "rows":rows.len(),
        "encoded_bytes":bytes.len(),
        "file_digest":expected.digest,
        "full":{"latency":distribution(&elapsed[0]),"read":evidence[0].json()},
        "deferred":{"latency":distribution(&elapsed[1]),"read":evidence[1].json()},
        "deferred_source_byte_ratio":byte_ratio,
        "deferred_relative_change_ci95":relative,
    })
}

fn rows(count: usize) -> Vec<PhysicalRow> {
    (0..count)
        .map(|index| {
            let mut state = 0xb8e2_1f43_94c7_650du64 ^ index as u64;
            let mut payload = Vec::with_capacity(PAYLOAD_BYTES);
            for _ in 0..PAYLOAD_BYTES {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                payload.push((state as u8) & 0x3f);
            }
            payload[..8].copy_from_slice(&(index as u64).to_le_bytes());
            PhysicalRow {
                resource_id: ResourceId::parse(format!("deferred-open/{index:08}")).unwrap(),
                commit_seq: CommitSeq(1),
                type_url: "deferred.open.bench".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload,
            }
        })
        .collect()
}
