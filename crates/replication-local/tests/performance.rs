use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
    time::Instant,
};

use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_replication_api::{
    LineageId, PackageSink, REPLICATION_FORMAT_VERSION, ReplicationBatch, SourceId,
};
use cognivium_replication_local::{
    LocalPackageStore, LocalReplicationConfig, RawExportPlan, RawExportReceipt,
    ReplicationExportEncoding, ReplicationRecord, encode_raw_page,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

const PAGE_BYTES: usize = 64 * 1024;
const PAGE_COUNT: usize = 1024;
const REPEATS: usize = 3;

#[test]
#[ignore = "persistent production-profile disk benchmark"]
fn persistent_raw_spool_throughput() {
    let report = required_report_path();
    let report_parent = report.parent().expect("report must have a parent");
    fs::create_dir_all(report_parent).unwrap();
    let canonical_parent = fs::canonicalize(report_parent).unwrap();
    assert!(
        !canonical_parent.starts_with("/tmp"),
        "performance evidence must not use /tmp"
    );
    let filesystem = filesystem_type(&canonical_parent).unwrap_or_else(|| "unknown".into());
    assert!(
        !matches!(filesystem.as_str(), "tmpfs" | "ramfs"),
        "performance evidence must use persistent storage"
    );
    let workspace =
        canonical_parent.join(format!(".replication-spool-bench-{}", std::process::id()));
    fs::create_dir(&workspace).unwrap();
    let store = LocalPackageStore::open(
        &workspace,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        LocalReplicationConfig::default(),
    )
    .unwrap();

    let mut publish_millis = Vec::new();
    let mut verify_millis = Vec::new();
    let mut previous = Digest::blake3(b"performance-seed");
    for repeat in 0..REPEATS {
        let first = 1 + repeat as u64 * PAGE_COUNT as u64;
        let batch = batch(first, previous.clone());
        let started = Instant::now();
        let mut writer = store.begin(&batch).unwrap();
        for (ordinal, page) in batch.pages.iter().enumerate() {
            let encoded = encoded_page(first + ordinal as u64);
            writer.write_page(page, &encoded).unwrap();
        }
        writer.finish().unwrap();
        publish_millis.push(started.elapsed().as_secs_f64() * 1000.0);

        let started = Instant::now();
        store.verify(&batch.package_digest).unwrap();
        verify_millis.push(started.elapsed().as_secs_f64() * 1000.0);
        previous = batch.package_digest;
    }

    let payload_bytes = (PAGE_BYTES * PAGE_COUNT) as u64;
    let report_value = serde_json::json!({
        "schema_version": 1,
        "benchmark": "replication_local_raw_spool",
        "source_revision": std::env::var("COGNIVIUM_BENCH_REVISION").unwrap_or_else(|_| "unbound".into()),
        "profile": "production",
        "target_arch": std::env::consts::ARCH,
        "target_os": std::env::consts::OS,
        "persistent_root": canonical_parent,
        "filesystem_type": filesystem,
        "tmpfs": false,
        "page_bytes": PAGE_BYTES,
        "page_count": PAGE_COUNT,
        "payload_bytes_per_repeat": payload_bytes,
        "repeats": REPEATS,
        "publish_millis": publish_millis,
        "verify_millis": verify_millis,
        "publish_mib_per_second_median": throughput(payload_bytes, &publish_millis),
        "verify_mib_per_second_median": throughput(payload_bytes, &verify_millis),
        "scope": "Raw package encode, governed sequential write, file and directory durability, canonical manifest, CRC32 and BLAKE3 verification; warm shared virtual block device, not physical HDD certification"
    });
    fs::write(&report, serde_json::to_vec_pretty(&report_value).unwrap()).unwrap();
    fs::remove_dir_all(&workspace).unwrap();
}

#[test]
#[ignore = "persistent production-profile codec/HDD benchmark"]
fn persistent_replication_codec_ab() {
    let report = required_report_path();
    let report_parent = report.parent().expect("report must have a parent");
    fs::create_dir_all(report_parent).unwrap();
    let canonical_parent = fs::canonicalize(report_parent).unwrap();
    assert!(!canonical_parent.starts_with("/tmp"));
    let filesystem = filesystem_type(&canonical_parent).unwrap_or_else(|| "unknown".into());
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
    let workspace =
        canonical_parent.join(format!(".replication-codec-bench-{}", std::process::id()));
    fs::create_dir(&workspace).unwrap();
    let config = LocalReplicationConfig::default();
    let store = LocalPackageStore::open(
        &workspace,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        config,
    )
    .unwrap();
    let encodings = [
        ("raw", ReplicationExportEncoding::raw()),
        (
            "adaptive_lz4_fast",
            ReplicationExportEncoding::adaptive_lz4_fast(),
        ),
        (
            "adaptive_zstd_level1",
            ReplicationExportEncoding::adaptive_zstd_level1(),
        ),
    ];
    let mut cases = Vec::new();
    let mut first = 1_u64;
    for dataset in ["low_entropy", "mixed", "high_entropy"] {
        for (codec, encoding) in encodings {
            let mut publish_millis = Vec::new();
            let mut verify_millis = Vec::new();
            let mut encoded_bytes = Vec::new();
            let mut compressed_pages = Vec::new();
            for _ in 0..REPEATS {
                let plan = export_benchmark_plan(first, first + PAGE_COUNT as u64 - 1);
                let required = plan
                    .memory_upper_bound_with_encoding(
                        config.max_manifest_bytes,
                        encoding,
                        &PageCodecRuntime::isolated_with_builtins(),
                    )
                    .unwrap();
                let memory = SharedMemoryBudget::new(required);
                let started = Instant::now();
                let mut exporter = store
                    .begin_export(
                        plan,
                        encoding,
                        &memory,
                        Deadline::after(Duration::from_secs(600)),
                    )
                    .unwrap();
                for ordinal in 0..PAGE_COUNT {
                    let sequence = first + ordinal as u64;
                    let payload = benchmark_payload(dataset, ordinal, sequence);
                    exporter.push(sequence, &payload).unwrap();
                }
                let batch = exporter
                    .finish(
                        RawExportReceipt::new(
                            first,
                            first + PAGE_COUNT as u64 - 1,
                            PAGE_COUNT as u64,
                        )
                        .unwrap(),
                    )
                    .unwrap();
                publish_millis.push(started.elapsed().as_secs_f64() * 1000.0);
                encoded_bytes.push(batch.payload_bytes);
                compressed_pages.push(
                    batch
                        .pages
                        .iter()
                        .filter(|page| {
                            page.codec != cognivium_replication_api::ReplicationCodec::Raw
                        })
                        .count(),
                );
                let started = Instant::now();
                store.verify(&batch.package_digest).unwrap();
                verify_millis.push(started.elapsed().as_secs_f64() * 1000.0);
                first += PAGE_COUNT as u64;
                assert_eq!(memory.usage().used, 0);
            }
            cases.push(serde_json::json!({
                "dataset": dataset,
                "codec": codec,
                "decoded_bytes_per_repeat": PAGE_BYTES * PAGE_COUNT,
                "encoded_bytes": encoded_bytes,
                "compressed_pages": compressed_pages,
                "publish_millis": publish_millis,
                "verify_millis": verify_millis,
            }));
        }
    }
    let report_value = serde_json::json!({
        "schema_version": 1,
        "benchmark": "replication_local_codec_persistent_ab",
        "source_revision": std::env::var("COGNIVIUM_BENCH_REVISION").unwrap_or_else(|_| "unbound".into()),
        "profile": "production",
        "target_arch": std::env::consts::ARCH,
        "target_os": std::env::consts::OS,
        "persistent_root": canonical_parent,
        "filesystem_type": filesystem,
        "tmpfs": false,
        "page_bytes": PAGE_BYTES,
        "page_count": PAGE_COUNT,
        "repeats": REPEATS,
        "cases": cases,
        "scope": "single-threaded queue-depth-1 package encode, governed sequential write, durability, reopen verification, versioned decode, CRC32 and BLAKE3 on a persistent shared virtual block device; not physical-HDD or native-ARM64 certification"
    });
    fs::write(&report, serde_json::to_vec_pretty(&report_value).unwrap()).unwrap();
    fs::remove_dir_all(&workspace).unwrap();
}

fn export_benchmark_plan(first: u64, last: u64) -> RawExportPlan {
    RawExportPlan {
        lineage_id: LineageId::parse("codec-performance-lineage").unwrap(),
        source_id: SourceId::parse("codec-performance-source").unwrap(),
        term: 1,
        seed_digest: Digest::blake3(b"codec-performance-seed"),
        first_commit_seq: first,
        last_commit_seq: last,
        previous_package_digest: Digest::blake3(&first.to_be_bytes()),
        target_page_bytes: PAGE_BYTES as u32,
        maximum_pages: PAGE_COUNT,
        maximum_payload_bytes: (PAGE_BYTES * PAGE_COUNT) as u64,
    }
}

fn benchmark_payload(dataset: &str, ordinal: usize, sequence: u64) -> Vec<u8> {
    let mut payload = vec![0_u8; PAGE_BYTES - 16];
    if dataset == "low_entropy" || (dataset == "mixed" && ordinal.is_multiple_of(2)) {
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte = (index % 17) as u8;
        }
        return payload;
    }
    let mut state = sequence ^ 0x9e37_79b9_7f4a_7c15;
    for chunk in payload.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
    payload
}

fn batch(first: u64, previous: Digest) -> ReplicationBatch {
    let mut pages = Vec::with_capacity(PAGE_COUNT);
    let mut payload_hasher = blake3::Hasher::new();
    for ordinal in 0..PAGE_COUNT {
        let encoded = encoded_page(first + ordinal as u64);
        let offset = ordinal as u64 * PAGE_BYTES as u64;
        let page = encode_raw_page(&[ReplicationRecord {
            commit_seq: first + ordinal as u64,
            payload: encoded[16..].to_vec(),
        }])
        .unwrap();
        debug_assert_eq!(page.bytes, encoded);
        payload_hasher.update(&encoded);
        pages.push(page.descriptor(ordinal as u32, offset).unwrap());
    }
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: LineageId::parse("performance-lineage").unwrap(),
        source_id: SourceId::parse("performance-source").unwrap(),
        term: 1,
        seed_digest: Digest::blake3(b"performance-seed"),
        first_commit_seq: first,
        last_commit_seq: first + PAGE_COUNT as u64 - 1,
        record_count: PAGE_COUNT as u64,
        previous_package_digest: previous,
        payload_bytes: (PAGE_BYTES * PAGE_COUNT) as u64,
        payload_digest: Digest::from_blake3_bytes(*payload_hasher.finalize().as_bytes()),
        pages,
        package_digest: Digest::blake3(b"placeholder"),
    };
    batch.package_digest = batch.canonical_digest();
    batch.validate().unwrap();
    batch
}

fn encoded_page(commit_seq: u64) -> Vec<u8> {
    let mut payload = vec![0u8; PAGE_BYTES - 16];
    let mut state = commit_seq ^ 0x9e37_79b9_7f4a_7c15;
    for chunk in payload.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
    encode_raw_page(&[ReplicationRecord {
        commit_seq,
        payload,
    }])
    .unwrap()
    .bytes
}

fn throughput(bytes: u64, millis: &[f64]) -> f64 {
    let mut sorted = millis.to_vec();
    sorted.sort_by(f64::total_cmp);
    let median = sorted[sorted.len() / 2];
    bytes as f64 / (1024.0 * 1024.0) / (median / 1000.0)
}

fn required_report_path() -> PathBuf {
    PathBuf::from(
        std::env::var("COGNIVIUM_REPLICATION_REPORT")
            .expect("COGNIVIUM_REPLICATION_REPORT is required"),
    )
}

fn filesystem_type(path: &Path) -> Option<String> {
    let mounts = fs::read_to_string("/proc/mounts").ok()?;
    mounts
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let _device = fields.next()?;
            let mount = fields.next()?;
            let filesystem = fields.next()?;
            let mount = Path::new(mount);
            path.starts_with(mount)
                .then_some((mount.as_os_str().len(), filesystem.to_owned()))
        })
        .max_by_key(|(length, _)| *length)
        .map(|(_, filesystem)| filesystem)
}
