//! Opt-in persistent-file A/B for legacy and coalesced deferred metadata open.

use std::fs::{File, OpenOptions};
use std::io::{Error, ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use cognivium_common::Digest;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::{Value, json};

use super::downgrade_to_minor0_fixture;
use crate::{
    ByteSource, ByteSourceUsage, ColumnCodecRegistry, ColumnarLimits, ExpectedSegmentIntegrity,
    PayloadCompression, PhysicalRow, RowGroupCachePool, RowOperation, SegmentReader,
};

const ROWS_PER_GROUP: usize = 8;
const PAYLOAD_BYTES: usize = 16 * 1024;
const SAMPLES: usize = 30;

#[derive(Debug)]
pub(super) struct PersistentSource {
    file: File,
    length: u64,
    calls: AtomicU64,
    bytes: AtomicU64,
    errors: AtomicU64,
}

impl PersistentSource {
    pub(super) fn open(path: &Path) -> Self {
        let file = OpenOptions::new().read(true).open(path).unwrap();
        let length = file.metadata().unwrap().len();
        Self {
            file,
            length,
            calls: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            errors: AtomicU64::new(0),
        }
    }

    fn fail(&self, error: Error) -> std::io::Result<()> {
        self.errors.fetch_add(1, Ordering::Relaxed);
        Err(error)
    }
}

impl ByteSource for PersistentSource {
    fn len(&self) -> u64 {
        self.length
    }

    fn read_exact_at(&self, offset: u64, mut output: &mut [u8]) -> std::io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let requested = u64::try_from(output.len())
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "source length overflow"))?;
        if offset
            .checked_add(requested)
            .is_none_or(|end| end > self.length)
        {
            return self.fail(Error::new(
                ErrorKind::UnexpectedEof,
                "source range exceeds immutable file",
            ));
        }
        let mut position = offset;
        while !output.is_empty() {
            match self.file.read_at(output, position) {
                Ok(0) => {
                    return self.fail(Error::new(
                        ErrorKind::UnexpectedEof,
                        "source was truncated after open",
                    ));
                }
                Ok(read) => {
                    self.bytes.fetch_add(read as u64, Ordering::Relaxed);
                    position = position.checked_add(read as u64).ok_or_else(|| {
                        Error::new(ErrorKind::InvalidInput, "source offset overflow")
                    })?;
                    output = &mut output[read..];
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return self.fail(error),
            }
        }
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "persistent-positioned-benchmark"
    }

    fn usage(&self) -> ByteSourceUsage {
        ByteSourceUsage {
            read_calls: self.calls.load(Ordering::Relaxed),
            read_bytes: self.bytes.load(Ordering::Relaxed),
            read_errors: self.errors.load(Ordering::Relaxed),
            ..ByteSourceUsage::default()
        }
    }
}

#[derive(Default)]
struct RawEvidence {
    source_calls: Option<u64>,
    source_bytes: Option<u64>,
    process_read_calls: Vec<u64>,
    process_physical_read_bytes: Vec<u64>,
    coalesced_groups: Option<u64>,
    legacy_groups: Option<u64>,
    metadata_bytes: Option<u64>,
    skipped_pages: Option<u64>,
    skipped_payload_bytes: Option<u64>,
}

impl RawEvidence {
    fn set_open(&mut self, source: ByteSourceUsage, integrity: crate::SegmentIntegrityUsage) {
        set_representative(&mut self.source_calls, source.read_calls);
        set_representative(&mut self.source_bytes, source.read_bytes);
        set_representative(
            &mut self.coalesced_groups,
            integrity.deferred_open_coalesced_groups,
        );
        set_representative(
            &mut self.legacy_groups,
            integrity.deferred_open_legacy_groups,
        );
        set_representative(
            &mut self.metadata_bytes,
            integrity.deferred_open_metadata_bytes,
        );
        set_representative(
            &mut self.skipped_pages,
            integrity.deferred_open_payload_pages,
        );
        set_representative(
            &mut self.skipped_payload_bytes,
            integrity.deferred_open_payload_bytes,
        );
    }

    fn push_process(
        &mut self,
        process_before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
        process_after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    ) {
        let (calls, bytes) = process_before
            .zip(process_after)
            .map(|(before, after)| {
                (
                    after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
                    after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
                )
            })
            .unwrap_or_default();
        self.process_read_calls.push(calls);
        self.process_physical_read_bytes.push(bytes);
    }

    fn json(&self) -> Value {
        json!({
            "source_calls":self.source_calls,
            "source_bytes":self.source_bytes,
            "process_read_calls":self.process_read_calls,
            "process_physical_read_bytes":self.process_physical_read_bytes,
            "coalesced_groups":self.coalesced_groups,
            "legacy_groups":self.legacy_groups,
            "metadata_bytes":self.metadata_bytes,
            "skipped_payload_pages":self.skipped_pages,
            "skipped_payload_bytes":self.skipped_payload_bytes,
        })
    }
}

fn set_representative(slot: &mut Option<u64>, value: u64) {
    if let Some(previous) = slot {
        assert_eq!(*previous, value);
    } else {
        *slot = Some(value);
    }
}

#[test]
#[ignore = "requires new COGNIVIUM_METADATA_PREFIX_REPORT and persistent COGNIVIUM_METADATA_PREFIX_ROOT"]
fn persistent_minor0_minor1_metadata_open_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_METADATA_PREFIX_ROOT").expect("persistent root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_METADATA_PREFIX_REPORT").unwrap();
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
        "alternating warm positioned opens after deterministic file creation and sync; no cache drop or physical-HDD claim"
    );
    environment["crc32"] =
        serde_json::to_value(cognivium_common::checksum::process_kernel().info()).unwrap();
    let directory = tempfile::Builder::new()
        .prefix("metadata-prefix-ab-")
        .tempdir_in(&root)
        .unwrap();
    let mut cases = Vec::new();
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveLz4Fast,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for groups in [1usize, 16, 128] {
            cases.push(run_case(directory.path(), compression, groups));
        }
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-coalesced-metadata-open-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "alternating_paired_order":true,
            "samples_per_mode":SAMPLES,
            "rows_per_group":ROWS_PER_GROUP,
            "payload_bytes_per_row":PAYLOAD_BYTES,
            "modes":["minor0_fragmented","minor1_coalesced"],
            "timed_scope":"batched fresh file open plus manifest-bound deferred SegmentReader open over persistent positioned files, divided by operations per sample; fixture build, sync, oracle and metrics extraction excluded",
            "invariants":"same rows/range/point result and equal file length; minor0 and minor1 use their production compatibility parsers and preserve skipped payload declarations",
            "counter_scope":"software positioned-read and Linux process counters; warm-cache physical reads may be zero and cannot certify physical HDD latency",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn run_case(directory: &Path, compression: PayloadCompression, groups: usize) -> Value {
    let rows = rows(groups * ROWS_PER_GROUP);
    let limits = ColumnarLimits {
        row_group_rows: ROWS_PER_GROUP,
        max_cached_row_group_bytes: 1,
        payload_page_bytes: 32 * 1024,
        payload_compression: compression,
        ..ColumnarLimits::default()
    };
    let current = SegmentReader::build_sorted(rows.clone(), limits.clone())
        .unwrap()
        .0;
    let legacy = downgrade_to_minor0_fixture(current.clone()).unwrap();
    assert_eq!(legacy.len(), current.len());
    let legacy_reader = SegmentReader::open(legacy.clone(), limits.clone()).unwrap();
    let current_reader = SegmentReader::open(current.clone(), limits.clone()).unwrap();
    assert_eq!(legacy_reader.all_rows().unwrap(), rows);
    assert_eq!(current_reader.all_rows().unwrap(), rows);
    let encoded_bytes = current.len();
    let files = [legacy, current];
    let paths = [
        directory.join(format!("{compression:?}-{groups}-minor0.cvseg")),
        directory.join(format!("{compression:?}-{groups}-minor1.cvseg")),
    ];
    for (path, bytes) in paths.iter().zip(&files) {
        let mut output = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .unwrap();
        output.write_all(bytes).unwrap();
        output.sync_all().unwrap();
    }

    let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
    let expected = files.each_ref().map(|bytes| ExpectedSegmentIntegrity {
        digest: Digest::blake3(bytes),
        crc32: cognivium_common::checksum::hash(bytes),
        row_count: rows.len(),
    });
    let selected_id = rows.last().unwrap().resource_id.clone();
    let selected_payload = rows.last().unwrap().payload.clone();
    let operations_per_sample = (512usize.div_ceil(groups)).clamp(4, 128);
    let mut elapsed = [Vec::with_capacity(SAMPLES), Vec::with_capacity(SAMPLES)];
    let mut evidence = [RawEvidence::default(), RawEvidence::default()];
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let before = process_io_counters();
            let started = Instant::now();
            for _ in 0..operations_per_sample {
                let source = Arc::new(PersistentSource::open(&paths[mode]));
                let reader =
                    SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                        source,
                        0..files[mode].len() as u64,
                        limits.clone(),
                        RowGroupCachePool::from_limits(&limits).unwrap(),
                        Arc::clone(&codecs),
                        expected[mode].clone(),
                    )
                    .unwrap();
                std::hint::black_box(reader.row_count());
            }
            elapsed[mode].push(
                u64::try_from(started.elapsed().as_nanos())
                    .unwrap_or(u64::MAX)
                    .checked_div(operations_per_sample as u64)
                    .unwrap(),
            );
            let after = process_io_counters();
            evidence[mode].push_process(before, after);
        }
    }
    for mode in 0..2 {
        let source = Arc::new(PersistentSource::open(&paths[mode]));
        let reader = SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            source.clone(),
            0..files[mode].len() as u64,
            limits.clone(),
            RowGroupCachePool::from_limits(&limits).unwrap(),
            Arc::clone(&codecs),
            expected[mode].clone(),
        )
        .unwrap();
        let usage = source.usage();
        let integrity = reader.integrity_usage();
        evidence[mode].set_open(usage, integrity);
        assert_eq!(usage.read_errors, 0);
        assert_eq!(
            usage.read_calls,
            4 + (if mode == 0 { 6 } else { 3 }) * groups as u64 - groups.saturating_sub(1) as u64
        );
        assert_eq!(
            integrity.deferred_open_legacy_groups,
            if mode == 0 { groups as u64 } else { 0 }
        );
        assert_eq!(
            integrity.deferred_open_coalesced_groups,
            if mode == 1 { groups as u64 } else { 0 }
        );
        assert_eq!(reader.resource_range(), legacy_reader.resource_range());
        assert_eq!(
            reader
                .visible(&selected_id, CommitSeq(1))
                .unwrap()
                .unwrap()
                .payload,
            selected_payload
        );
    }
    assert_eq!(
        evidence[0].source_bytes.unwrap() - evidence[1].source_bytes.unwrap(),
        32 * groups as u64
    );
    assert_eq!(evidence[0].metadata_bytes, evidence[1].metadata_bytes);
    assert_eq!(evidence[0].skipped_pages, evidence[1].skipped_pages);
    assert_eq!(
        evidence[0].skipped_payload_bytes,
        evidence[1].skipped_payload_bytes
    );
    json!({
        "compression":format!("{compression:?}"),
        "groups":groups,
        "rows":rows.len(),
        "operations_per_sample":operations_per_sample,
        "encoded_bytes":encoded_bytes,
        "minor0_digest":expected[0].digest,
        "minor1_digest":expected[1].digest,
        "minor0":{"latency":distribution(&elapsed[0]),"read":evidence[0].json()},
        "minor1":{"latency":distribution(&elapsed[1]),"read":evidence[1].json()},
        "minor1_relative_change_ci95":paired_change_ci95(&elapsed[0], &elapsed[1]),
    })
}

fn rows(count: usize) -> Vec<PhysicalRow> {
    (0..count)
        .map(|index| {
            let mut state = 0x975a_d340_7f1c_2e69u64 ^ index as u64;
            let mut payload = Vec::with_capacity(PAYLOAD_BYTES);
            for _ in 0..PAYLOAD_BYTES {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                payload.push((state as u8) & 0x7f);
            }
            payload[..8].copy_from_slice(&(index as u64).to_le_bytes());
            PhysicalRow {
                resource_id: ResourceId::parse(format!("metadata-prefix/{index:08}")).unwrap(),
                commit_seq: CommitSeq(1),
                type_url: "metadata.prefix.bench".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload,
            }
        })
        .collect()
}
