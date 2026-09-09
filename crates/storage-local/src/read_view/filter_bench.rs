//! Same persistent files, same routing, explicit filter policy and cache state.
use super::bench::{io_diff, percentile, physical_read_bytes, publish, row, usage};
use super::*;
use crate::LocalStorage;
use cognivium_storage_api::StorageEngine;
use cognivium_storage_columnar::{
    ColumnarLimits, PayloadCompression, PointFilterPolicy, PointFilterUsage,
};
use cognivium_testkit::benchmark::{command, paired_change_ci95, report_from_env, write_report};
use serde_json::{Value, json};
use std::time::Instant;

const SAMPLES: usize = 30;
const QUERIES: usize = 128;

fn filter_usage(view: &FileReadView) -> PointFilterUsage {
    let mut total = PointFilterUsage::default();
    for reader in view
        .bases
        .iter()
        .map(Arc::as_ref)
        .chain(view.runs.iter().map(|run| run.reader()))
    {
        total.accumulate(reader.point_filter_usage());
    }
    total
}

pub(super) fn measure(
    stores: [&LocalStorage; 2],
    runs: usize,
    kind: &str,
    cold: bool,
    labels: [&str; 2],
) -> Value {
    let views = stores.map(|store| store.read_state().unwrap().file_view.clone());
    let delta = stores[1].read_state().unwrap().delta.snapshot();
    let durable = runs as u64 + 1;
    let seq = CommitSeq(match kind {
        "delta" => durable + 1,
        "old" => (durable / 2).max(1),
        _ => durable,
    });
    let expected = (0..QUERIES)
        .map(|q| {
            let id = match kind {
                "base" => 64,
                "missing" => 100,
                "delete" => 31,
                _ => q * 7 % 16,
            };
            let mut value = row(id, if kind == "base" { 1 } else { seq.0 }, kind == "delete");
            if kind == "missing" {
                value.resource_id = ResourceId::parse("id-00001").unwrap();
            }
            (
                value.resource_id.clone(),
                (kind != "missing").then_some(value),
            )
        })
        .collect::<Vec<_>>();
    let counters = [PointReadCounters::default(), PointReadCounters::default()];
    for mode in 0..2 {
        for (id, expected) in &expected {
            assert_eq!(
                views[mode]
                    .visible(&delta, id, seq, &counters[mode])
                    .unwrap(),
                *expected
            );
        }
    }
    let before = views.each_ref().map(|view| usage(view));
    let filters_before = filter_usage(&views[1]);
    let physical_before = physical_read_bytes();
    let mut elapsed = [Vec::new(), Vec::new()];
    let mut latencies = [Vec::new(), Vec::new()];
    let mut digests = [blake3::Hasher::new(), blake3::Hasher::new()];
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let mut total = 0;
            for (id, expected) in &expected {
                // Evicts only our filter cache, outside timing; OS cache is warm.
                if cold {
                    stores[mode].row_group_cache.clear_filters().unwrap();
                }
                let start = Instant::now();
                let actual = views[mode]
                    .visible(&delta, id, seq, &counters[mode])
                    .unwrap();
                let ns = u64::try_from(start.elapsed().as_nanos()).unwrap();
                latencies[mode].push(ns);
                total += ns;
                assert_eq!(actual, *expected);
                digests[mode].update(id.as_str().as_bytes());
                if let Some(value) = actual {
                    digests[mode].update(&value.commit_seq.0.to_le_bytes());
                    digests[mode].update(&value.payload);
                }
            }
            elapsed[mode].push(total);
        }
    }
    assert_eq!(digests[0].finalize(), digests[1].finalize());
    let io = [0, 1].map(|i| io_diff(before[i], usage(&views[i])));
    if kind == "delta" {
        for usage in &io {
            assert_eq!(usage["source_calls"], 0);
        }
    }
    let filter = filter_usage(&views[1]);
    let cache = stores[1].row_group_cache.filter_usage().unwrap();
    assert!(cache.peak_bytes <= cache.limit_bytes);
    let results = [0, 1].map(|i| {
        json!({
        "mode":labels[i], "sample_query_sum_ns":elapsed[i],
            "p50_ns":percentile(&latencies[i], 50),"p95_ns":percentile(&latencies[i], 95),
            "p99_ns":percentile(&latencies[i], 99),"io":io[i],
            "result_digest":digests[i].finalize().to_hex().as_str()
        })
    });
    eprintln!(
        "point runs={runs} kind={kind} cold={cold} P95={}/{} source_calls={}/{}",
        results[0]["p95_ns"], results[1]["p95_ns"], io[0]["source_calls"], io[1]["source_calls"]
    );
    json!({"kind":kind,"snapshot":seq.0,"results":results,
        "paired_change_ci95":paired_change_ci95(&elapsed[0], &elapsed[1]),
        "physical_read_bytes":physical_before.zip(physical_read_bytes()).map(|(a,b)| b-a),
        "filter":{"partitions":filter.partitions,"encoded_bytes":filter.encoded_bytes,
            "probes":filter.probes-filters_before.probes,"negatives":filter.negatives-filters_before.negatives,
            "bypasses":filter.bypasses-filters_before.bypasses,"read_calls":filter.read_calls-filters_before.read_calls,
            "read_bytes":filter.read_bytes-filters_before.read_bytes},"filter_cache_cumulative":cache})
}

#[test]
#[ignore = "requires new COGNIVIUM_FILTER_BENCH_REPORT and persistent COGNIVIUM_FILTER_BENCH_ROOT"]
fn persistent_partition_filter_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_FILTER_BENCH_ROOT").expect("root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_FILTER_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(
        "Persistent positioned files; warmed OS cache; no device cache mutation or cold-HDD claim"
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
    let runs = std::env::var("COGNIVIUM_FILTER_BENCH_RUNS")
        .unwrap_or_else(|_| "16".into())
        .parse::<usize>()
        .unwrap();
    assert!([1, 4, 16].contains(&runs));
    let cold = std::env::var("COGNIVIUM_FILTER_BENCH_COLD").is_ok_and(|v| v == "1");
    let compression = match std::env::var("COGNIVIUM_FILTER_BENCH_COMPRESSION").as_deref() {
        Ok("adaptive") => PayloadCompression::AdaptiveZstdLevel1,
        Err(std::env::VarError::NotPresent) | Ok("raw") => PayloadCompression::Raw,
        _ => panic!("compression must be raw or adaptive"),
    };
    let row_cache = std::env::var("COGNIVIUM_FILTER_BENCH_ROW_CACHE")
        .unwrap_or_else(|_| "1".into())
        .parse::<usize>()
        .unwrap();
    let filter_cache = std::env::var("COGNIVIUM_FILTER_BENCH_CACHE")
        .unwrap_or_else(|_| "16777216".into())
        .parse::<usize>()
        .unwrap();
    let config = LocalStorageConfig {
        compaction_fan_in: 32,
        l0_hard_runs: 32,
        range_source_soft_limit: 32,
        range_source_hard_limit: 64,
        columnar: ColumnarLimits {
            row_group_rows: 16,
            max_cached_row_groups: 256,
            max_cached_row_group_bytes: row_cache,
            max_filter_cache_bytes: filter_cache,
            point_filter: PointFilterPolicy::blocked_bloom12(),
            payload_compression: compression,
            ..Default::default()
        },
        ..Default::default()
    };
    let directory = tempfile::Builder::new()
        .prefix("filter-ab-")
        .tempdir_in(&root)
        .unwrap();
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    publish(
        &storage,
        1,
        (0..=64).chain([9999]).map(|id| row(id, 1, false)).collect(),
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    for seq in 2..=runs as u64 + 1 {
        publish(
            &storage,
            seq,
            (0..64)
                .chain([9999])
                .map(|id| row(id, seq, id == 31 && seq == runs as u64 + 1))
                .collect(),
        );
        storage.flush_delta().unwrap();
    }
    assert_eq!(storage.read_state().unwrap().file_view.runs.len(), runs);
    let mut off = config.clone();
    off.columnar.point_filter = PointFilterPolicy::Off;
    let baseline = LocalStorage::open_with_config(directory.path(), off).unwrap();
    publish(
        &storage,
        runs as u64 + 2,
        (0..16).map(|id| row(id, runs as u64 + 2, false)).collect(),
    );
    let cases = ["latest", "old", "base", "missing", "delta", "delete"]
        .map(|kind| measure([&baseline, &storage], runs, kind, cold, ["off", "on"]));
    write_report(report, &json!({"schema":"cognivium-partition-filter-ab-v1", "environment":environment,
        "implementation_revision":command("git", &["rev-parse","HEAD"]).unwrap(),
        "samples":SAMPLES,"queries_per_sample":QUERIES,"alternating_paired_order":true,
        "runs":runs,"range_source_soft_limit":32,"range_source_hard_limit":64,
        "base_sources":1,"same_persistent_files":true,"compression":format!("{compression:?}"),
        "decoded_cache_budget_per_arm":row_cache,"filter_cache_budget_per_arm":filter_cache,
        "filter_evicted_before_each_query":cold,"payload_bytes":4096,"row_group_rows":16,
        "key_layout":"even IDs, missing odd ID within first group of every source",
        "scope":"point component only; excludes build/reopen and HTTP SLO; no true-HDD or RSS certification",
        "cases":cases})).unwrap();
}
