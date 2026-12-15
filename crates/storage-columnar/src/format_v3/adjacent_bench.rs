//! Same-file old/new binary experiment; fixtures persist across both programs.
use super::metadata_bench::PersistentSource;
use super::*;
use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, process_io_counters, report_from_env, write_report,
};
use cognivium_types::ResourceId;
use serde_json::json;
use std::fs::OpenOptions;
use std::io::Write;
use std::time::Instant;

#[test]
#[ignore = "requires persistent COGNIVIUM_ADJACENT_IO_ROOT and new COGNIVIUM_ADJACENT_IO_REPORT"]
fn persistent_adjacent_metadata_open() {
    let root =
        std::fs::canonicalize(std::env::var_os("COGNIVIUM_ADJACENT_IO_ROOT").unwrap()).unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_ADJACENT_IO_REPORT").unwrap();
    environment["cache_state"] = json!(
        "warm persistent positioned files; same bytes in both binaries; no physical-HDD claim"
    );
    let mut cases = Vec::new();
    for minor in [0, 1] {
        for groups in [0usize, 1, 16, 128] {
            let limits = ColumnarLimits {
                row_group_rows: 4,
                max_cached_row_group_bytes: 1,
                ..ColumnarLimits::default()
            };
            let rows = (0..groups * 4)
                .map(|i| PhysicalRow {
                    resource_id: ResourceId::parse(format!("io/知识/{i:08}")).unwrap(),
                    commit_seq: CommitSeq(i as u64 + 1),
                    type_url: "type.io".into(),
                    schema_version: 1,
                    operation: RowOperation::Put,
                    payload: vec![42; 8 * 1024],
                })
                .collect::<Vec<_>>();
            let current = crate::codec::encode_sorted(rows.clone(), &limits).unwrap();
            let bytes = if minor == 0 {
                downgrade_to_minor0_fixture(current).unwrap()
            } else {
                current
            };
            let path = root.join(format!("minor{minor}-groups{groups}.cvseg"));
            if path.exists() {
                assert_eq!(std::fs::read(&path).unwrap(), bytes);
            } else {
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)
                    .unwrap();
                file.write_all(&bytes).unwrap();
                file.sync_all().unwrap();
            }
            let expected = crate::ExpectedSegmentIntegrity {
                digest: Digest::blake3(&bytes),
                crc32: cognivium_common::checksum::hash(&bytes),
                row_count: rows.len(),
            };
            let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
            let mut samples = Vec::new();
            for sample in 0..30 {
                let before = process_io_counters();
                let cpu_before = current_thread_schedstat().ok();
                let start = Instant::now();
                for _ in 0..16 {
                    let source = Arc::new(PersistentSource::open(&path));
                    let reader=crate::SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                        source,0..bytes.len() as u64,limits.clone(),
                        crate::RowGroupCachePool::from_limits(&limits).unwrap(),Arc::clone(&codecs),expected.clone(),
                    ).unwrap();
                    std::hint::black_box(reader.row_count());
                }
                let elapsed = start.elapsed().as_nanos();
                let cpu_after = current_thread_schedstat().ok();
                let after = process_io_counters();
                samples.push(json!({"sample":sample,"open_ns":elapsed/16,
                    "cpu_ns":cpu_before.zip(cpu_after).map(|(a,b)|b.execution_ns.saturating_sub(a.execution_ns)/16),
                    "process_io_before":before.map(|v|(v.read_write_calls,v.storage_bytes)),
                    "process_io_after":after.map(|v|(v.read_write_calls,v.storage_bytes))}));
            }
            let source = Arc::new(PersistentSource::open(&path));
            let cache = crate::RowGroupCachePool::from_limits(&limits).unwrap();
            let reader =
                crate::SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                    source.clone(),
                    0..bytes.len() as u64,
                    limits,
                    cache.clone(),
                    codecs,
                    expected.clone(),
                )
                .unwrap();
            let usage = source.usage();
            let integrity = reader.integrity_usage();
            let source_memory_peak = cache.usage().unwrap().source_buffer_memory.peak;
            assert_eq!(reader.all_rows().unwrap(), rows);
            reader.verify().unwrap();
            cases.push(
                json!({"minor":minor,"groups":groups,"digest":expected.digest,
                "file_bytes":bytes.len(),"source_calls":usage.read_calls,
                "source_bytes":usage.read_bytes,"source_errors":usage.read_errors,"integrity":integrity,
                "source_memory_peak":source_memory_peak,
                "samples":samples}),
            );
        }
    }
    write_report(
        report,
        &json!({"format":"cognivium.adjacent-metadata-benchmark.v1",
        "samples":30,"operations_per_sample":16,"environment":environment,
        "cases":cases,"physical_hdd_claim":false}),
    )
    .unwrap();
}
