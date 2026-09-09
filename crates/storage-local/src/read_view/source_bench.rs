//! Range policy A/B includes formation cost; neither arm discards history.
use super::bench::{io_diff, physical_read_bytes, publish, row, usage};
use super::*;
use crate::LocalStorage;
use cognivium_storage_api::StorageEngine;
use cognivium_storage_columnar::{ColumnarLimits, PayloadCompression, PointFilterPolicy};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, report_from_env, write_report,
};
use serde_json::{Value, json};
use std::time::Instant;

const RUNS: usize = 16;
const LABELS: [&str; 2] = ["high_source_diagnostic", "range_bounded"];

fn process_io() -> Option<[u64; 2]> {
    let text = std::fs::read_to_string("/proc/self/io").ok()?;
    let field = |name| {
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.trim().parse::<u64>().ok())
    };
    Some([field("read_bytes:")?, field("write_bytes:")?])
}

fn form(stores: [&LocalStorage; 2], sparse: bool) -> [Value; 2] {
    let mut times: [Vec<u64>; 2] = [Vec::new(), Vec::new()];
    let mut io_bytes = [[0u64; 2]; 2];
    let mut io_available = true;
    for seq in 1..=RUNS as u64 + u64::from(!sparse) {
        for mode in [seq as usize % 2, (seq as usize + 1) % 2] {
            let rows = if sparse {
                vec![row(seq as usize, seq, false)]
            } else {
                (0..if seq == 1 { 65 } else { 64 })
                    .chain([9999])
                    .map(|id| row(id, seq, id == 31 && seq == RUNS as u64 + 1))
                    .collect()
            };
            let before = process_io();
            let start = Instant::now();
            publish(stores[mode], seq, rows);
            if !sparse && seq == 1 {
                stores[mode].checkpoint(CommitSeq(1)).unwrap();
            } else {
                stores[mode].flush_delta().unwrap();
            }
            times[mode].push(u64::try_from(start.elapsed().as_nanos()).unwrap());
            if let Some((a, b)) = before.zip(process_io()) {
                for i in 0..2 {
                    io_bytes[mode][i] += b[i] - a[i];
                }
            } else {
                io_available = false;
            }
            let metrics = stores[mode].maintenance_snapshot().unwrap().range_sources;
            assert!(metrics.peak <= metrics.hard_limit);
        }
    }
    [0, 1].map(|mode| {
        let stats = stores[mode].maintenance_snapshot().unwrap();
        assert_eq!(stats.range_sources.nonempty_runs, if sparse || mode == 0 { 16 } else { 4 });
        assert_eq!(stats.range_sources.peak, if sparse { 1 } else if mode == 0 { 16 } else { 4 });
        json!({"mode":LABELS[mode],"range_sources":stats.range_sources,
            "active_file_bytes":stats.active_bytes,"managed_file_bytes":stats.managed_bytes,
            "commit_and_flush_ns":times[mode],"total_formation_ns":times[mode].iter().sum::<u64>(),
            "process_io_read_write_bytes":io_available.then_some(io_bytes[mode]),
            "formation_scope":"one fixture per arm, alternating commits; fsync and maintenance included; not 30 independent builds or device write-amplification"})
    })
}

fn sparse_queries(stores: [&LocalStorage; 2]) -> Value {
    let views = stores.map(|store| store.read_state().unwrap().file_view.clone());
    let delta = stores[0].read_state().unwrap().delta.snapshot();
    let counters = [PointReadCounters::default(), PointReadCounters::default()];
    let expected = (0..128)
        .map(|q| {
            let id = q / 2 % RUNS + 1;
            let value = row(id, id as u64, false);
            if q % 2 == 0 {
                (value.resource_id.clone(), Some(value))
            } else {
                (
                    ResourceId::parse(format!("id-{:05}", id * 2 + 1)).unwrap(),
                    None,
                )
            }
        })
        .collect::<Vec<_>>();
    for mode in 0..2 {
        for (id, expected) in &expected {
            assert_eq!(
                views[mode]
                    .visible(&delta, id, CommitSeq(16), &counters[mode])
                    .unwrap(),
                *expected
            );
        }
    }
    let before = views.each_ref().map(|view| usage(view));
    let physical_before = physical_read_bytes();
    let mut sums = [Vec::new(), Vec::new()];
    let mut times = [Vec::new(), Vec::new()];
    for sample in 0..30 {
        for mode in [sample % 2, (sample + 1) % 2] {
            let mut sum = 0;
            for (id, expected) in &expected {
                let start = Instant::now();
                let result = views[mode]
                    .visible(&delta, id, CommitSeq(16), &counters[mode])
                    .unwrap();
                let ns = u64::try_from(start.elapsed().as_nanos()).unwrap();
                sum += ns;
                times[mode].push(ns);
                assert_eq!(result, *expected);
            }
            sums[mode].push(sum);
        }
    }
    let results = [0, 1].map(|i| {
        let mut latency = distribution(&times[i]);
        latency.as_object_mut().unwrap().remove("samples_ns");
        json!({"mode":LABELS[i],"sample_query_sum_ns":sums[i],"latency":latency,
            "io":io_diff(before[i], usage(&views[i]))})
    });
    json!({"kind":"alternating hit/gap-miss across all 16 disjoint ranges",
        "samples":30,"queries_per_sample":128,"results":results,
        "paired_change_ci95":paired_change_ci95(&sums[0], &sums[1]),
        "physical_read_bytes":physical_before.zip(physical_read_bytes()).map(|(a,b)| b-a)})
}

#[test]
#[ignore = "requires new COGNIVIUM_SOURCE_BENCH_REPORT and persistent COGNIVIUM_SOURCE_BENCH_ROOT"]
fn persistent_range_sources_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_SOURCE_BENCH_ROOT").expect("root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_SOURCE_BENCH_REPORT").unwrap();
    environment["cache_state"] =
        json!("Persistent positioned files; warm OS cache; no cold-HDD claim");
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
    let compression = match std::env::var("COGNIVIUM_SOURCE_BENCH_COMPRESSION").as_deref() {
        Ok("adaptive") => PayloadCompression::AdaptiveZstdLevel1,
        Err(std::env::VarError::NotPresent) | Ok("raw") => PayloadCompression::Raw,
        _ => panic!("compression must be raw or adaptive"),
    };
    let configs = [0, 1].map(|mode| LocalStorageConfig {
        compaction_fan_in: 32,
        l0_hard_runs: 32,
        range_source_soft_limit: if mode == 0 { 32 } else { 4 },
        range_source_hard_limit: if mode == 0 { 64 } else { 8 },
        columnar: ColumnarLimits {
            row_group_rows: 16,
            max_cached_row_group_bytes: 1,
            point_filter: PointFilterPolicy::Off,
            payload_compression: compression,
            ..Default::default()
        },
        ..Default::default()
    });
    let mut workloads = Vec::new();
    for sparse in [false, true] {
        let directories = [0, 1].map(|_| {
            tempfile::Builder::new()
                .prefix("range-ab-")
                .tempdir_in(&root)
                .unwrap()
        });
        let stores = [0, 1].map(|i| {
            LocalStorage::open_with_config(directories[i].path(), configs[i].clone()).unwrap()
        });
        let formation = form([&stores[0], &stores[1]], sparse);
        let cases = if sparse {
            vec![sparse_queries([&stores[0], &stores[1]])]
        } else {
            for store in &stores {
                publish(store, 18, (0..16).map(|id| row(id, 18, false)).collect());
            }
            ["latest", "old", "base", "missing", "delta", "delete"]
                .map(|kind| {
                    super::filter_bench::measure(
                        [&stores[0], &stores[1]],
                        RUNS,
                        kind,
                        false,
                        LABELS,
                    )
                })
                .to_vec()
        };
        workloads.push(json!({"sparse":sparse,"formation":formation,"cases":cases}));
    }
    write_report(report, &json!({"schema":"cognivium-range-source-ab-v1","environment":environment,
        "implementation_revision":command("git", &["rev-parse","HEAD"]).unwrap(),
        "samples":30,"queries_per_sample":128,"alternating_paired_order":true,
        "compression":format!("{compression:?}"),"same_logical_history":true,"identical_file_layout":false,
        "point_filter":"off","decoded_cache_budget_per_arm":1,"payload_bytes":4096,"row_group_rows":16,
        "compaction_fan_in":32,"l0_hard_runs":32,"compaction_plan_candidates":256,
        "formation_scope":"local storage only; no WAL/HTTP latency; one formation trace per workload/arm",
        "certification":"component evidence only; not real-HDD, RSS, long-term compaction debt or HTTP SLO",
        "workloads":workloads})).unwrap();
}
