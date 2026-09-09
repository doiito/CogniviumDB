//! Opt-in inter-source A/B. Both paths use the same per-segment algorithm.
use std::path::Path;
use std::time::Instant;

use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::{ColumnarLimits, PayloadCompression, RowOperation};
use cognivium_storage_delta::visible_row_sources;
use cognivium_testkit::benchmark::{command, paired_change_ci95, report_from_env, write_report};
use serde_json::{Value, json};

use super::*;
use crate::LocalStorage;

const SAMPLES: usize = 30;
const QUERIES: usize = 128;

pub(super) fn row(id: usize, seq: u64, deleted: bool) -> PhysicalRow {
    let mut payload = if deleted {
        Vec::new()
    } else {
        vec![seq as u8; 4096]
    };
    if !deleted {
        payload[..8].copy_from_slice(&(id as u64).to_le_bytes());
    }
    PhysicalRow {
        resource_id: ResourceId::parse(format!("id-{:05}", id * 2)).unwrap(),
        commit_seq: CommitSeq(seq),
        type_url: format!("type-{}", seq % 3),
        schema_version: 1,
        operation: if deleted {
            RowOperation::Delete
        } else {
            RowOperation::Put
        },
        payload,
    }
}

pub(super) fn publish(storage: &LocalStorage, seq: u64, rows: Vec<PhysicalRow>) {
    let batch = MutationBatch {
        mutations: rows
            .into_iter()
            .map(|row| Mutation {
                resource_id: row.resource_id,
                type_url: row.type_url,
                schema_version: row.schema_version,
                operation: if row.operation == RowOperation::Delete {
                    MutationOperation::Delete
                } else {
                    MutationOperation::Put
                },
                payload: row.payload,
            })
            .collect(),
    };
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}

fn old_point(
    view: &FileReadView,
    delta: &DeltaSnapshot,
    id: &ResourceId,
    seq: CommitSeq,
    counters: &PointReadCounters,
) -> Option<PhysicalRow> {
    // The pre-ADR-0049 LocalSnapshot algorithm, including per-call run Vec and
    // base route accounting. Generic overlap/duplicate validation is unmodified.
    counters.gets.fetch_add(1, Ordering::Relaxed);
    let index = view.bases.partition_point(|base| {
        base.resource_range()
            .is_some_and(|(_, max)| max < id.as_str())
    });
    let base = view
        .bases
        .get(index)
        .filter(|reader| contains(reader, id))
        .map(Arc::as_ref);
    if base.is_some() {
        counters.bases.fetch_add(1, Ordering::Relaxed);
    }
    let runs = view.runs.iter().map(|run| run.reader()).collect::<Vec<_>>();
    visible_row_sources(base, &runs, delta, id, seq).unwrap()
}

pub(super) fn usage(view: &FileReadView) -> [u64; 7] {
    view.bases
        .iter()
        .map(Arc::as_ref)
        .chain(view.runs.iter().map(|run| run.reader()))
        .fold([0; 7], |mut total, reader| {
            let source = reader.source_usage();
            let lazy = reader.lazy_usage();
            for (target, value) in total.iter_mut().zip([
                source.read_calls,
                source.read_bytes,
                lazy.metadata_read_calls,
                lazy.metadata_read_bytes,
                lazy.payload_read_bytes,
                lazy.payload_read_extents,
                lazy.payload_materializations,
            ]) {
                *target += value;
            }
            total
        })
}

pub(super) fn io_diff(before: [u64; 7], after: [u64; 7]) -> Value {
    let delta = std::array::from_fn::<_, 7, _>(|i| after[i] - before[i]);
    json!({"source_calls":delta[0],"source_bytes":delta[1],"metadata_calls":delta[2],
        "metadata_bytes":delta[3],"payload_bytes":delta[4],"payload_extents":delta[5],"materializations":delta[6]})
}

pub(super) fn physical_read_bytes() -> Option<u64> {
    std::fs::read_to_string("/proc/self/io")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("read_bytes:")?.trim().parse().ok())
}

pub(super) fn percentile(values: &[u64], percent: usize) -> u64 {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[(sorted.len() * percent).div_ceil(100) - 1]
}

fn measure(views: [&FileReadView; 2], delta: &DeltaSnapshot, runs: usize, kind: &str) -> Value {
    let durable = runs as u64 + 1;
    let snapshot = CommitSeq(match kind {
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
            let version = if kind == "base" { 1 } else { snapshot.0 };
            let mut row = row(id, version, kind == "delete");
            if kind == "missing" {
                // An absent odd ID inside every first group, not an easy
                // directory gap. This forces the negative lookup's worst fan-out.
                row.resource_id = ResourceId::parse("id-00001").unwrap();
            }
            (row.resource_id.clone(), (kind != "missing").then_some(row))
        })
        .collect::<Vec<_>>();
    let counters = [PointReadCounters::default(), PointReadCounters::default()];
    // Independent reader/cache pools, identical deterministic oracle warming.
    for (id, expected) in &expected {
        assert_eq!(
            old_point(views[0], delta, id, snapshot, &counters[0]),
            *expected
        );
        assert_eq!(
            views[1].visible(delta, id, snapshot, &counters[1]).unwrap(),
            *expected
        );
    }
    let before = views.map(usage);
    let physical_before = physical_read_bytes();
    let mut elapsed = [Vec::new(), Vec::new()];
    let mut latencies = [Vec::new(), Vec::new()];
    let mut digests = [blake3::Hasher::new(), blake3::Hasher::new()];
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let mut total = 0;
            for (id, expected) in &expected {
                let start = Instant::now();
                let actual = if mode == 0 {
                    old_point(views[0], delta, id, snapshot, &counters[0])
                } else {
                    views[1].visible(delta, id, snapshot, &counters[1]).unwrap()
                };
                let ns = u64::try_from(start.elapsed().as_nanos()).unwrap();
                total += ns;
                latencies[mode].push(ns);
                assert_eq!(actual, *expected);
                digests[mode].update(id.as_str().as_bytes());
                if let Some(row) = actual {
                    digests[mode].update(&row.commit_seq.0.to_le_bytes());
                    digests[mode].update(&row.payload);
                }
            }
            elapsed[mode].push(total);
        }
    }
    assert_eq!(digests[0].finalize(), digests[1].finalize());
    let io = [0, 1].map(|i| io_diff(before[i], usage(views[i])));
    if kind == "delta" {
        assert_eq!(io[1]["source_calls"], 0);
        assert_eq!(io[1]["source_bytes"], 0);
    }
    if matches!(kind, "latest" | "delete")
        && !views[1].runs[0].reader().point_working_set_fits_cache()
    {
        assert_eq!(io[1]["metadata_calls"], json!(SAMPLES * QUERIES));
        assert_eq!(
            io[0]["metadata_calls"],
            json!((runs + 1) * SAMPLES * QUERIES)
        );
        if kind == "delete" {
            assert_eq!(io[1]["payload_bytes"], 0);
        }
    }
    if kind == "missing" && !views[1].runs[0].reader().point_working_set_fits_cache() {
        assert_eq!(
            io[1]["metadata_calls"],
            json!((runs + 1) * SAMPLES * QUERIES)
        );
        assert_eq!(io[0]["metadata_calls"], io[1]["metadata_calls"]);
    }
    let results = [0, 1].map(|i| {
        json!({"mode":if i == 0 {"generic_before"} else {"certified"},
        "sample_query_sum_ns":elapsed[i],"p50_ns":percentile(&latencies[i], 50),
        "p95_ns":percentile(&latencies[i], 95),"p99_ns":percentile(&latencies[i], 99),
        "io":io[i],"result_digest":digests[i].finalize().to_hex().as_str()})
    });
    eprintln!(
        "routing runs={runs} kind={kind}: old/new P95={}/{} ns; read calls={}/{}",
        results[0]["p95_ns"], results[1]["p95_ns"], io[0]["source_calls"], io[1]["source_calls"]
    );
    json!({"runs":runs,"base_sources":1,"kind":kind,"snapshot":snapshot.0,
        "paired_change_ci95":paired_change_ci95(&elapsed[0], &elapsed[1]),
        "physical_read_bytes":physical_before.zip(physical_read_bytes()).map(|(a,b)| b - a),"results":results})
}

fn fixture(root: &Path, runs: usize, config: &LocalStorageConfig) -> Vec<Value> {
    let directory = tempfile::Builder::new()
        .prefix("routing-ab-")
        .tempdir_in(root)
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
    // Reopen the same durable files into a separate cache and source counters.
    let baseline = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    publish(
        &storage,
        runs as u64 + 2,
        (0..16).map(|id| row(id, runs as u64 + 2, false)).collect(),
    );
    let state = storage.read_state().unwrap();
    let old = baseline.read_state().unwrap().file_view.clone();
    let new = state.file_view.clone();
    let delta = state.delta.snapshot();
    drop(state);
    ["latest", "old", "base", "missing", "delta", "delete"]
        .map(|kind| measure([&old, &new], &delta, runs, kind))
        .into_iter()
        .collect()
}

#[test]
#[ignore = "requires new COGNIVIUM_ROUTING_BENCH_REPORT and persistent COGNIVIUM_ROUTING_BENCH_ROOT"]
fn persistent_temporal_routing_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_ROUTING_BENCH_ROOT").expect("benchmark root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_ROUTING_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(
        "Persistent positioned files; oracle warmed OS cache; separate bounded decoded pools; no cold-HDD claim"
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
    let compression = match std::env::var("COGNIVIUM_ROUTING_BENCH_COMPRESSION").as_deref() {
        Ok("adaptive") => PayloadCompression::AdaptiveZstdLevel1,
        Err(std::env::VarError::NotPresent) | Ok("raw") => PayloadCompression::Raw,
        _ => panic!("compression must be raw or adaptive"),
    };
    let cached = std::env::var("COGNIVIUM_ROUTING_BENCH_CACHE")
        .unwrap_or_else(|_| "1".into())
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
            max_cached_row_group_bytes: cached,
            payload_compression: compression,
            ..Default::default()
        },
        ..Default::default()
    };
    let cases = [1, 4, 16]
        .into_iter()
        .flat_map(|runs| fixture(&root, runs, &config))
        .collect::<Vec<_>>();
    write_report(report, &json!({"schema":"cognivium-certified-point-ab-v1", "environment":environment,
        "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
        "samples":SAMPLES,"queries_per_sample":QUERIES,"alternating_paired_order":true,
        "payload_bytes":4096,"payload_pattern":"LE ID prefix, repeated commit byte",
        "key_layout":"even IDs; missing odd ID is inside every first row-group range",
        "row_group_rows":config.columnar.row_group_rows,
        "range_source_soft_limit":config.range_source_soft_limit,"range_source_hard_limit":config.range_source_hard_limit,
        "compression":format!("{compression:?}"),"decoded_cache_budget":cached,
        "decoded_cache_group_budget":config.columnar.max_cached_row_groups,
        "scope":"inter-source routing only; both arms use current intra-segment point reader; not full HTTP/SLO/physical HDD certification",
        "cases":cases})).unwrap();
}
