//! Manual, persistent-file A/B benchmark using the production positioned reader.
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::Instant;

use cognivium_common::SharedMemoryBudget;
use cognivium_storage_columnar::{
    ColumnarLimits, PayloadCompression, PhysicalRow, RowGroupCachePool, RowOperation,
    SegmentReader, SortedSegmentEncoder,
};
use cognivium_storage_delta::{DeltaSnapshot, visible_row_readers};
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::{Value, json};

const SAMPLES: usize = 30;
const QUERIES: usize = 128;
const RECORDS: usize = 1_024;

fn row(index: usize, seq: usize, payload_bytes: usize, delete: bool) -> PhysicalRow {
    let mut payload = if delete {
        Vec::new()
    } else {
        vec![seq as u8; payload_bytes]
    };
    if !delete {
        payload[..8].copy_from_slice(&(index as u64).to_le_bytes());
        payload[8..16].copy_from_slice(&(seq as u64).to_le_bytes());
    }
    PhysicalRow {
        resource_id: ResourceId::parse(format!("id-{index:08}")).unwrap(),
        commit_seq: CommitSeq(seq as u64),
        type_url: format!("point.bench.type.{}", seq % 3),
        schema_version: 1,
        operation: if delete {
            RowOperation::Delete
        } else {
            RowOperation::Put
        },
        payload,
    }
}

fn readers(
    paths: &[std::path::PathBuf],
    config: &ColumnarLimits,
) -> (Vec<SegmentReader>, SharedMemoryBudget) {
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(config, parent.clone()).unwrap();
    let readers = paths
        .iter()
        .map(|path| {
            let length = fs::metadata(path).unwrap().len();
            let source =
                crate::file_source::open_bounded(path, length, config.max_segment_bytes).unwrap();
            SegmentReader::open_source_region_with_cache(
                source,
                0..length,
                config.clone(),
                cache.clone(),
            )
            .unwrap()
        })
        .collect();
    (readers, parent)
}

fn eager(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Option<PhysicalRow> {
    // Preserve the previous algorithm's memtable lookup and duplicate check.
    // The independently generated row is the result oracle.
    let mut visible: Option<PhysicalRow> = None;
    for candidate in readers
        .iter()
        .map(|reader| reader.visible(id, snapshot).unwrap())
        .chain(std::iter::once_with(|| {
            delta.visible(id, snapshot).cloned()
        }))
        .flatten()
    {
        if let Some(current) = &visible {
            assert_ne!(current.commit_seq, candidate.commit_seq);
            if current.commit_seq > candidate.commit_seq {
                continue;
            }
        }
        visible = Some(candidate);
    }
    visible
}

fn usage(readers: &[SegmentReader]) -> [u64; 7] {
    readers.iter().fold([0; 7], |mut total, reader| {
        let source = reader.source_usage();
        let lazy = reader.lazy_usage();
        for (target, value) in total.iter_mut().zip([
            source.read_calls,
            source.read_bytes,
            lazy.metadata_read_bytes,
            lazy.payload_read_bytes,
            lazy.payload_materializations,
            lazy.payload_read_extents,
            lazy.payload_decoded_bytes,
        ]) {
            *target += value;
        }
        total
    })
}

fn usage_diff(before: [u64; 7], after: [u64; 7]) -> Value {
    let delta = after
        .iter()
        .zip(before)
        .map(|(a, b)| a - b)
        .collect::<Vec<_>>();
    json!({ "source_read_calls": delta[0], "source_read_bytes": delta[1],
        "metadata_read_bytes": delta[2], "payload_read_bytes": delta[3],
        "payload_materializations": delta[4], "payload_extents": delta[5], "payload_decoded_bytes": delta[6] })
}

fn percentile(values: &[u64], percent: usize) -> u64 {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[(sorted.len() * percent).div_ceil(100).saturating_sub(1)]
}

fn io_read_bytes() -> Option<u64> {
    fs::read_to_string("/proc/self/io")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("read_bytes: ")?.trim().parse().ok())
}

fn paired_improvement_interval(samples: &[Vec<u64>; 2]) -> [f64; 2] {
    let mut seed = 0x32f0_693c_25e7_1931u64;
    let mut improvements = Vec::with_capacity(2_000);
    for _ in 0..2_000 {
        let mut sums = [0u64; 2];
        for _ in 0..SAMPLES {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let index = (seed % SAMPLES as u64) as usize;
            sums[0] += samples[0][index];
            sums[1] += samples[1][index];
        }
        improvements.push(100.0 * (1.0 - sums[1] as f64 / sums[0] as f64));
    }
    improvements.sort_by(f64::total_cmp);
    [improvements[49], improvements[1_949]]
}

fn command(program: &str, args: &[&str]) -> String {
    let output = std::process::Command::new(program)
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn run_case(
    root: &Path,
    versions: usize,
    payload_bytes: usize,
    compression: PayloadCompression,
    delete: bool,
    cached: bool,
) -> Value {
    let directory = tempfile::Builder::new()
        .prefix("point-ab-")
        .tempdir_in(root)
        .unwrap();
    let config = ColumnarLimits {
        row_group_rows: 64,
        max_cached_row_group_bytes: if cached { 64 * 1024 * 1024 } else { 1 },
        payload_compression: compression,
        ..Default::default()
    };
    let mut paths = Vec::new();
    let mut digests = Vec::new();
    for seq in 1..=versions {
        let path = directory.path().join(format!("source-{seq}.segment"));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut encoder = SortedSegmentEncoder::with_sink(file, config.clone()).unwrap();
        for index in 0..RECORDS {
            encoder
                .push(row(index, seq, payload_bytes, delete && seq == versions))
                .unwrap();
        }
        let (file, stats) = encoder.finish_into().unwrap();
        file.sync_all().unwrap();
        digests.push(stats.digest.value);
        paths.push(path);
    }
    let (eager_readers, eager_memory) = readers(&paths, &config);
    let (deferred_readers, deferred_memory) = readers(&paths, &config);
    let eager_refs = eager_readers.iter().collect::<Vec<_>>();
    let deferred_refs = deferred_readers.iter().collect::<Vec<_>>();
    let delta = DeltaSnapshot::default();
    let snapshot = CommitSeq(versions as u64);
    // Identical deterministic queries and oracle are outside the timed region.
    let expected = (0..QUERIES)
        .map(|q| row((q * 7919 + 17) % RECORDS, versions, payload_bytes, delete))
        .collect::<Vec<_>>();
    for value in &expected {
        assert_eq!(
            eager(&eager_refs, &delta, &value.resource_id, snapshot).as_ref(),
            Some(value)
        );
        assert_eq!(
            visible_row_readers(&deferred_refs, &delta, &value.resource_id, snapshot)
                .unwrap()
                .as_ref(),
            Some(value)
        );
    }
    let before_eager = usage(&eager_readers);
    let before_deferred = usage(&deferred_readers);
    let physical_before = io_read_bytes();
    let mut elapsed = [Vec::new(), Vec::new()];
    let mut query_latencies = [Vec::new(), Vec::new()];
    let mut result_digests = [blake3::Hasher::new(), blake3::Hasher::new()];
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let mut sample_ns = 0;
            for value in &expected {
                let start = Instant::now();
                let actual = if mode == 0 {
                    eager(&eager_refs, &delta, &value.resource_id, snapshot)
                } else {
                    visible_row_readers(&deferred_refs, &delta, &value.resource_id, snapshot)
                        .unwrap()
                };
                let ns = u64::try_from(start.elapsed().as_nanos()).unwrap();
                sample_ns += ns;
                query_latencies[mode].push(ns);
                assert_eq!(actual.as_ref(), Some(value));
                let actual = actual.unwrap();
                result_digests[mode].update(actual.resource_id.as_str().as_bytes());
                result_digests[mode].update(&actual.commit_seq.0.to_le_bytes());
                result_digests[mode].update(&actual.payload);
            }
            elapsed[mode].push(sample_ns);
        }
    }
    assert_eq!(result_digests[0].finalize(), result_digests[1].finalize());
    let counts = [
        usage_diff(before_eager, usage(&eager_readers)),
        usage_diff(before_deferred, usage(&deferred_readers)),
    ];
    let physical_timed_read_bytes = physical_before
        .zip(io_read_bytes())
        .map(|(before, after)| after - before);
    if !cached {
        assert_eq!(
            counts[1]["payload_materializations"],
            json!((SAMPLES * QUERIES) as u64)
        );
        if delete {
            assert_eq!(counts[1]["payload_read_bytes"], json!(0));
        } else if compression == PayloadCompression::AdaptiveZstdLevel1 {
            assert!(
                counts[1]["payload_read_bytes"].as_u64().unwrap()
                    < counts[1]["payload_decoded_bytes"].as_u64().unwrap(),
                "adaptive workload must actually exercise compressed pages"
            );
        }
    }
    let reports = [0, 1].map(|mode| {
        json!({
        "mode": if mode == 0 { "eager" } else { "planned" },
            "sample_query_ns": elapsed[mode],
            "sample_median_ns": percentile(&elapsed[mode], 50),
            "point_p50_ns": percentile(&query_latencies[mode], 50),
            "point_p95_ns": percentile(&query_latencies[mode], 95),
            "point_p99_ns": percentile(&query_latencies[mode], 99),
            "io": counts[mode],
            "result_digest": result_digests[mode].finalize().to_hex().as_str(),
        })
    });
    let transient_scan = (!cached).then(|| {
        let before = eager_memory.usage();
        let mut cursor = eager_readers[0].cursor();
        let mut rows = 0usize;
        let mut digest = blake3::Hasher::new();
        while let Some(row) = cursor.next_row().unwrap() {
            rows += 1;
            digest.update(row.resource_id.as_str().as_bytes());
            digest.update(&row.commit_seq.0.to_le_bytes());
            digest.update(&row.payload);
        }
        drop(cursor);
        let after = eager_memory.usage();
        assert_eq!(rows, RECORDS);
        assert_eq!(after.used, before.used);
        assert!(after.peak > before.peak);
        json!({"rows": rows, "parent_before": before, "parent_after": after,
            "result_digest": digest.finalize().to_hex().as_str()})
    });
    let eager_read_memory = eager_readers[0].cache_usage().unwrap();
    let planned_read_memory = deferred_readers[0].cache_usage().unwrap();
    assert_eq!(eager_read_memory.source_buffer_memory.used, 0);
    assert_eq!(planned_read_memory.source_buffer_memory.used, 0);
    assert_eq!(eager_read_memory.lazy_decode_memory.used, 0);
    assert_eq!(planned_read_memory.lazy_decode_memory.used, 0);
    assert_eq!(eager_read_memory.lazy_extent_memory.used, 0);
    assert_eq!(planned_read_memory.lazy_extent_memory.used, 0);
    let report = json!({ "sources": versions, "records_per_source": RECORDS, "payload_bytes": payload_bytes,
        "compression": format!("{compression:?}"), "latest_is_delete": delete, "cache_budget_bytes": config.max_cached_row_group_bytes,
        "samples": SAMPLES, "queries_per_sample": QUERIES, "source_digests": digests,
        "payload_pattern": "index/commit little-endian prefixes followed by repeated commit byte",
        "eager_parent_memory": eager_memory.usage(), "planned_parent_memory": deferred_memory.usage(),
        "eager_read_memory": eager_read_memory, "planned_read_memory": planned_read_memory,
        "transient_scan_probe": transient_scan, "physical_read_bytes": physical_timed_read_bytes,
        "paired_query_time_improvement_percent_ci95": paired_improvement_interval(&elapsed), "results": reports });
    eprintln!(
        "point A/B sources={versions} payload={payload_bytes} compression={compression:?} delete={delete} cache={cached}: eager/planned P95={}/{} ns",
        report["results"][0]["point_p95_ns"], report["results"][1]["point_p95_ns"]
    );
    report
}

#[test]
#[ignore = "requires COGNIVIUM_POINT_BENCH_ROOT and COGNIVIUM_POINT_BENCH_REPORT on persistent storage"]
fn persistent_point_history_ab() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_POINT_BENCH_ROOT").expect("persistent benchmark root required"),
    )
    .unwrap();
    assert!(root.is_absolute() && !root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]);
    assert!(
        filesystem != "tmpfs" && filesystem != "ramfs",
        "persistent filesystem required"
    );
    let destination =
        std::env::var_os("COGNIVIUM_POINT_BENCH_REPORT").expect("new raw report path required");
    // Reserve report before costly work. Never overwrite an earlier measurement.
    let mut output = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(destination)
        .unwrap();
    let mut cases = Vec::new();
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for payload in [128, 4096] {
            for sources in [1, 4, 16] {
                cases.push(run_case(&root, sources, payload, compression, false, false));
            }
        }
        cases.push(run_case(&root, 16, 4096, compression, true, false));
    }
    for payload in [128, 4096] {
        for sources in [1, 4, 16] {
            cases.push(run_case(
                &root,
                sources,
                payload,
                PayloadCompression::Raw,
                false,
                true,
            ));
        }
    }
    let report = json!({ "architecture": std::env::consts::ARCH, "kernel": command("uname", &["-r"]),
        "filesystem": filesystem, "mount": command("findmnt", &["-T", root.to_str().unwrap(), "-o", "TARGET,SOURCE,FSTYPE,OPTIONS"]),
        "cpu": command("lscpu", &[]), "devices": command("lsblk", &["-o", "NAME,TYPE,SIZE,ROTA,MODEL"]),
        "cache_state": "warm OS-cache-unknown; application cache budget recorded per case; no global drop-cache", "cases": cases });
    serde_json::to_writer_pretty(&mut output, &report).unwrap();
    output.write_all(b"\n").unwrap();
    output.sync_all().unwrap();
}
