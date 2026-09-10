//! Filter write/deep-open costs; includes output fsync, never claims cold HDD.
use super::bench::row;
use super::*;
use cognivium_storage_columnar::{
    ByteSource, ColumnarLimits, PayloadCompression, PointFilterPolicy, RowGroupCachePool,
    SortedSegmentEncoder,
};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, report_from_env, write_report,
};
use serde_json::json;
use std::fs::OpenOptions;
use std::time::Instant;

#[test]
#[ignore = "requires new COGNIVIUM_FILTER_BUILD_REPORT and persistent COGNIVIUM_FILTER_BENCH_ROOT"]
fn persistent_partition_filter_build_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_FILTER_BENCH_ROOT").expect("root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_FILTER_BUILD_REPORT").unwrap();
    environment["cache_state"] = json!(
        "New positioned files; build includes file fsync; open immediately after build with warm OS cache; no cold-HDD certification"
    );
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
    let compression = match std::env::var("COGNIVIUM_FILTER_BENCH_COMPRESSION").as_deref() {
        Ok("adaptive") => PayloadCompression::AdaptiveZstdLevel1,
        Err(std::env::VarError::NotPresent) | Ok("raw") => PayloadCompression::Raw,
        _ => panic!("compression must be raw or adaptive"),
    };
    let base = ColumnarLimits {
        row_group_rows: 1024,
        max_cached_row_group_bytes: 1,
        payload_compression: compression,
        ..Default::default()
    };
    let directory = tempfile::Builder::new()
        .prefix("filter-build-ab-")
        .tempdir_in(root)
        .unwrap();
    let rows = (0..1024).map(|id| row(id, 1, false)).collect::<Vec<_>>();
    let mut builds = [Vec::new(), Vec::new()];
    let mut opens = [Vec::new(), Vec::new()];
    let mut statistics = [json!(null), json!(null)];
    for sample in 0..30 {
        for mode in [sample % 2, (sample + 1) % 2] {
            let mut limits = base.clone();
            limits.point_filter = if mode == 0 {
                PointFilterPolicy::Off
            } else {
                PointFilterPolicy::blocked_bloom12()
            };
            let path = directory.path().join(format!("{sample}-{mode}.cvseg"));
            let file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .read(true)
                .open(&path)
                .unwrap();
            let input = rows.clone();
            let start = Instant::now();
            let mut encoder = SortedSegmentEncoder::with_sink(file, limits.clone()).unwrap();
            for row in input {
                encoder.push(row).unwrap();
            }
            let (file, stats) = encoder.finish_into().unwrap();
            file.sync_all().unwrap();
            builds[mode].push(u64::try_from(start.elapsed().as_nanos()).unwrap());
            drop(file);
            let governor =
                cognivium_resource_governor::DeviceIoGovernor::new(Default::default()).unwrap();
            let source =
                Arc::new(crate::file_source::FileByteSource::open(&path, governor).unwrap());
            let start = Instant::now();
            let cache = RowGroupCachePool::from_limits(&limits).unwrap();
            let reader = SegmentReader::open_source_region_with_cache(
                source.clone(),
                0..source.len(),
                limits,
                cache.clone(),
            )
            .unwrap();
            opens[mode].push(u64::try_from(start.elapsed().as_nanos()).unwrap());
            assert_eq!(cache.filter_usage().unwrap().used_bytes, 0);
            let open_bytes = source.usage().read_bytes;
            assert_eq!(reader.all_rows().unwrap(), rows);
            assert!(stats.maximum_filter_scratch_bytes <= 2 * 65536);
            statistics[mode] = json!({"encoded_bytes":stats.encoded_bytes,"filter_encoded_bytes":stats.filter_encoded_bytes,
                "maximum_filter_scratch_bytes":stats.maximum_filter_scratch_bytes,
                "maximum_buffered_estimated_bytes":stats.maximum_buffered_estimated_bytes,
                "open_source_bytes":open_bytes,"filter_cache_bytes_after_open":0});
        }
    }
    write_report(report, &json!({"schema":"cognivium-filter-build-ab-v1", "environment":environment,
        "implementation_revision":command("git", &["rev-parse","HEAD"]).unwrap(),
        "samples":30,"alternating_paired_order":true,"rows":1024,"row_group_rows":1024,"payload_bytes":4096,
        "compression":format!("{compression:?}"),"scope":"single segment component build and deep open, not whole-engine recovery or sustained HDD writes",
        "results":([0,1].map(|i| json!({"mode":if i == 0 {"off"} else {"on"},"build_fsync":distribution(&builds[i]),
            "deep_open":distribution(&opens[i]),"statistics":statistics[i]}))),
        "build_change_ci95":paired_change_ci95(&builds[0], &builds[1]),
        "open_change_ci95":paired_change_ci95(&opens[0], &opens[1])})).unwrap();
}
