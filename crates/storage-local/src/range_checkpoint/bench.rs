//! Maintenance A/B: independent identical fixtures, all publication/sync costs.
use crate::{LocalStorage, LocalStorageConfig};
use cognivium_storage_api::{
    CheckpointRange, CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::{ColumnarLimits, PayloadCompression};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_storage_bytes, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::{Value, json};
use std::time::Instant;

const ROWS: usize = 256;
const SAMPLES: usize = 30;

fn key(id: usize) -> ResourceId {
    ResourceId::parse(format!("key-{id:05}")).unwrap()
}

fn commit(storage: &LocalStorage, seq: u64, ids: impl Iterator<Item = usize>) {
    let batch = MutationBatch {
        mutations: ids
            .map(|id| Mutation {
                resource_id: key(id),
                type_url: "bench".into(),
                schema_version: 1,
                operation: if seq == 3 {
                    MutationOperation::Delete
                } else {
                    MutationOperation::Put
                },
                payload: if seq == 3 {
                    Vec::new()
                } else {
                    vec![seq as u8; 1024]
                },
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

fn form(storage: &LocalStorage, dense: bool) {
    commit(storage, 1, 0..ROWS);
    storage.checkpoint(CommitSeq(1)).unwrap();
    for seq in 2..=4 {
        if dense {
            commit(storage, seq, 0..ROWS);
        } else {
            commit(storage, seq, (64..72).chain([ROWS - 1]));
        }
    }
    storage.flush_delta().unwrap();
}

fn verify(stores: [&LocalStorage; 2], dense: bool) {
    for seq in 0..=4 {
        let views = stores.map(|store| store.snapshot(CommitSeq(seq)).unwrap());
        for id in 0..ROWS {
            let changed = dense || (64..72).contains(&id) || id == ROWS - 1;
            let expected = match (seq, changed) {
                (0, _) | (3, true) => None,
                (_, false) => Some(vec![1; 1024]),
                (seq, true) => Some(vec![seq as u8; 1024]),
            };
            for view in &views {
                assert_eq!(view.get(&key(id)).unwrap(), expected);
            }
        }
    }
    // Total physical history, including tombstones, is independently conserved.
    for storage in stores {
        let state = storage.read_state().unwrap();
        let rows: usize = state
            .file_view
            .bases
            .iter()
            .map(|base| base.row_count())
            .sum::<usize>()
            + state
                .file_view
                .runs
                .iter()
                .map(|run| run.row_count())
                .sum::<usize>();
        assert_eq!(rows, ROWS + 3 * if dense { ROWS } else { 9 });
    }
}

#[test]
#[ignore = "requires new COGNIVIUM_LOCAL_CHECKPOINT_REPORT and persistent COGNIVIUM_LOCAL_CHECKPOINT_ROOT"]
fn persistent_local_checkpoint_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_LOCAL_CHECKPOINT_ROOT").expect("root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_LOCAL_CHECKPOINT_REPORT").unwrap();
    let dirty = command("git", &["status", "--porcelain"]).unwrap();
    assert!(
        dirty.is_empty(),
        "benchmark requires a committed clean source tree"
    );
    let revision = command("git", &["rev-parse", "HEAD"]).unwrap();
    environment["cache_state"] =
        json!("Persistent files freshly formed; warm OS cache; no eviction or cold-HDD claim");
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
    let compression = match std::env::var("COGNIVIUM_LOCAL_CHECKPOINT_COMPRESSION").as_deref() {
        Ok("adaptive") => PayloadCompression::AdaptiveZstdLevel1,
        Err(std::env::VarError::NotPresent) | Ok("raw") => PayloadCompression::Raw,
        _ => panic!("compression must be raw or adaptive"),
    };
    let mut cases = Vec::new();
    for case in [
        "localized_hot_range",
        "single_base_boundary",
        "dense_all_ranges",
    ] {
        let dense = case == "dense_all_ranges";
        let config = LocalStorageConfig {
            base_segment_target_rows: if case == "single_base_boundary" {
                ROWS
            } else {
                32
            },
            columnar: ColumnarLimits {
                row_group_rows: 16,
                max_cached_row_group_bytes: 1,
                payload_compression: compression,
                ..Default::default()
            },
            ..Default::default()
        };
        let range = if dense {
            CheckpointRange {
                start: None,
                end: None,
            }
        } else {
            CheckpointRange {
                start: Some(key(64)),
                end: Some(key(72)),
            }
        };
        let mut times: [Vec<u64>; 2] = [Vec::new(), Vec::new()];
        let mut io: [Vec<Option<[u64; 2]>>; 2] = [Vec::new(), Vec::new()];
        let mut accounting: [Option<Value>; 2] = [None, None];
        for sample in 0..SAMPLES {
            let directories = [0, 1].map(|_| {
                tempfile::Builder::new()
                    .prefix("local-checkpoint-ab-")
                    .tempdir_in(&root)
                    .unwrap()
            });
            let stores = [0, 1].map(|i| {
                LocalStorage::open_with_config(directories[i].path(), config.clone()).unwrap()
            });
            for store in &stores {
                form(store, dense);
            }
            for mode in [sample % 2, (sample + 1) % 2] {
                let store = &stores[mode];
                let old = store.read_state().unwrap().file_view.manifest.clone();
                let before = process_storage_bytes();
                let started = Instant::now();
                let local = if mode == 0 {
                    store.checkpoint(CommitSeq(4)).unwrap();
                    None
                } else {
                    Some(store.checkpoint_range(&range, CommitSeq(4)).unwrap())
                };
                times[mode].push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                io[mode].push(before.zip(process_storage_bytes()).map(|(a, b)| {
                    [
                        b[0].checked_sub(a[0]).unwrap(),
                        b[1].checked_sub(a[1]).unwrap(),
                    ]
                }));
                let metrics = store.maintenance_snapshot().unwrap();
                let next = store.read_state().unwrap().file_view.manifest.clone();
                let reused = old
                    .bases
                    .iter()
                    .filter(|old| next.bases.iter().any(|new| old == &new))
                    .count();
                let details = if let Some(receipt) = local {
                    assert!(!receipt.preparation_freeze && receipt.prefix_checkpoint.is_none());
                    let mut stats = serde_json::to_value(&receipt.stats).unwrap();
                    stats.as_object_mut().unwrap().remove("elapsed_micros");
                    json!({"stats":stats,"reused_base_identity_count":reused,"global_base_anchor":receipt.global_base_watermark.0,"durable_frontier":receipt.durable_delta_watermark.0})
                } else {
                    json!({"input_rows":metrics.last_checkpoint_input_rows,"output_encoded_bytes":metrics.last_checkpoint_encoded_bytes,
                        "maximum_buffered_rows":metrics.last_checkpoint_max_buffered_rows,"maximum_buffered_bytes":metrics.last_checkpoint_max_buffered_bytes,
                        "reused_base_identity_count":reused,"global_base_anchor":metrics.base_watermark.0,"durable_frontier":metrics.durable_delta_watermark.0})
                };
                if let Some(expected) = &accounting[mode] {
                    assert_eq!(expected, &details);
                } else {
                    accounting[mode] = Some(details);
                }
            }
            verify([&stores[0], &stores[1]], dense);
        }
        cases.push(json!({"case":case,"samples":SAMPLES,"initial_ids":ROWS,"initial_base_target_rows":config.base_segment_target_rows,
            "updated_ids_per_commit":if dense {ROWS} else {9},"update_commits":3,"payload_bytes":1024,
            "mode_order":"alternating global/local, fresh independent identical fixtures per pair",
            "global":{"latency":distribution(&times[0]),"process_read_write_bytes":io[0],"accounting":accounting[0]},
            "local":{"latency":distribution(&times[1]),"process_read_write_bytes":io[1],"accounting":accounting[1]},
            "paired_change_ci95":paired_change_ci95(&times[0],&times[1])}));
    }
    write_report(report, &json!({"schema":1,"kind":"range-local-checkpoint-maintenance-ab","revision":revision,"environment":environment,
        "compression":format!("{compression:?}"),"point_filter":"off","decoded_cache_limit_bytes":1,
        "scope":"storage SPI, no WAL/HTTP; inputs already durable; time includes selection, residual rewrite, codec/CRC/deep verification, fsync/Manifest/reclaim; formation and oracle outside interval; no old reader pins, no foreground concurrency",
        "counter_scope":"logical encoded file accounting and Linux process I/O; not whole-device or media amplification; CPU/RSS/hardware counters not collected",
        "cases":cases})).unwrap();
}
