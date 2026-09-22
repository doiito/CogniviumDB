use std::collections::BTreeMap;

use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::{
    ColumnCodecRegistry, ColumnarLimits, PayloadCompression, RowOperation,
};

use super::*;
use crate::LocalStorage;

fn write(storage: &LocalStorage, seq: u64, id: &str, deleted: bool) {
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse(id).unwrap(),
            type_url: format!("type-{}", seq % 3),
            schema_version: (seq % 2 + 1) as u32,
            operation: if deleted {
                MutationOperation::Delete
            } else {
                MutationOperation::Put
            },
            payload: if deleted {
                Vec::new()
            } else {
                vec![seq as u8; 4097]
            },
        }],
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

fn config(compression: PayloadCompression) -> LocalStorageConfig {
    LocalStorageConfig {
        compaction_fan_in: 16,
        columnar: ColumnarLimits {
            row_group_rows: 2,
            max_cached_row_group_bytes: 1,
            payload_compression: compression,
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn delta_and_newest_run_hits_do_not_touch_older_files() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open_with_config(dir.path(), config(compression)).unwrap();
        let id = ResourceId::parse("a").unwrap();
        write(&storage, 1, "a", false);
        storage.checkpoint(CommitSeq(1)).unwrap();
        write(&storage, 2, "b", false);
        storage.flush_delta().unwrap();
        write(&storage, 3, "a", false);
        storage.flush_delta().unwrap();
        write(&storage, 4, "a", true);
        storage.flush_delta().unwrap();
        let before = storage.maintenance_snapshot().unwrap();
        assert!(
            storage
                .snapshot(CommitSeq(4))
                .unwrap()
                .get(&id)
                .unwrap()
                .is_none()
        );
        let deleted = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            deleted.point_run_readers_touched_total - before.point_run_readers_touched_total,
            1
        );
        assert_eq!(
            deleted.point_base_readers_touched_total,
            before.point_base_readers_touched_total
        );
        assert_eq!(
            deleted.lazy_metadata_read_calls - before.lazy_metadata_read_calls,
            1
        );
        assert_eq!(
            deleted.lazy_payload_read_bytes,
            before.lazy_payload_read_bytes
        );
        write(&storage, 5, "a", false);
        assert_eq!(
            storage.snapshot(CommitSeq(5)).unwrap().get(&id).unwrap(),
            Some(vec![5; 4097])
        );
        let memory = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            memory.point_delta_hits_total - deleted.point_delta_hits_total,
            1
        );
        assert_eq!(memory.source_read_calls, deleted.source_read_calls);
        assert_eq!(memory.source_read_bytes, deleted.source_read_bytes);
        assert_eq!(
            memory.lazy_metadata_read_calls,
            deleted.lazy_metadata_read_calls
        );
        assert_eq!(
            memory.lazy_payload_read_bytes,
            deleted.lazy_payload_read_bytes
        );
        assert_eq!(
            storage.snapshot(CommitSeq(3)).unwrap().get(&id).unwrap(),
            Some(vec![3; 4097])
        );
        let past = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            past.point_run_readers_touched_total - memory.point_run_readers_touched_total,
            1
        );
        assert_eq!(
            past.point_future_runs_pruned_total - memory.point_future_runs_pruned_total,
            1
        );
        assert_eq!(
            storage.snapshot(CommitSeq(2)).unwrap().get(&id).unwrap(),
            Some(vec![1; 4097])
        );
        let base = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            base.point_base_readers_touched_total - past.point_base_readers_touched_total,
            1
        );
        assert_eq!(
            base.point_run_readers_touched_total,
            past.point_run_readers_touched_total
        );
        assert_eq!(
            base.point_range_runs_pruned_total - past.point_range_runs_pruned_total,
            1
        );
        assert!(
            storage
                .snapshot(CommitSeq(5))
                .unwrap()
                .get(&ResourceId::parse("z").unwrap())
                .unwrap()
                .is_none()
        );
        let missing = storage.maintenance_snapshot().unwrap();
        assert_eq!(missing.source_read_bytes, base.source_read_bytes);
    }
}

#[test]
fn immutable_view_and_full_history_survive_every_publication_kind() {
    for policy in [
        cognivium_storage_columnar::PointFilterPolicy::Off,
        cognivium_storage_columnar::PointFilterPolicy::blocked_bloom12(),
    ] {
        check_publication_history(policy);
    }
}

fn check_publication_history(policy: cognivium_storage_columnar::PointFilterPolicy) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(PayloadCompression::Raw);
    config.compaction_fan_in = 2;
    config.columnar.point_filter = policy;
    config.columnar.max_filter_cache_bytes = 4096;
    let storage = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
    let mut oracle: BTreeMap<(String, u64), bool> = BTreeMap::new();
    let mut pinned = Vec::new();
    for seq in 1..=40 {
        let id = format!("id-{}", (seq * 7) % 9);
        let deleted = seq % 5 == 0;
        write(&storage, seq, &id, deleted);
        oracle.insert((id, seq), deleted);
        if seq % 4 == 0 {
            storage.flush_delta().unwrap();
            storage.compact_delta().unwrap();
            pinned.push((seq, storage.snapshot(CommitSeq(seq)).unwrap()));
        }
        if seq == 17 || seq == 33 {
            storage.checkpoint(CommitSeq(seq - 3)).unwrap();
        }
    }
    let check = |seq, snapshot: &dyn cognivium_storage_api::SnapshotReader| {
        for ordinal in 0..10 {
            let id = format!("id-{ordinal}");
            let expected = oracle
                .range((id.clone(), 0)..=(id.clone(), seq))
                .next_back()
                .and_then(|((_, version), deleted)| (!deleted).then(|| vec![*version as u8; 4097]));
            assert_eq!(
                snapshot.get(&ResourceId::parse(id).unwrap()).unwrap(),
                expected
            );
        }
    };
    for seq in 0..=40 {
        check(seq, &*storage.snapshot(CommitSeq(seq)).unwrap());
    }
    let old = storage.read_state().unwrap().file_view.clone();
    let again = storage.read_state().unwrap().file_view.clone();
    assert!(Arc::ptr_eq(&old, &again));
    storage
        .augment_history(CommitSeq(40), std::iter::empty())
        .unwrap();
    assert!(!Arc::ptr_eq(&old, &storage.read_state().unwrap().file_view));
    storage.reclaim_storage().unwrap();
    for (seq, snapshot) in &pinned {
        check(*seq, &**snapshot);
    }
    check(40, &*storage.snapshot(CommitSeq(40)).unwrap());
    let metrics = storage.maintenance_snapshot().unwrap();
    assert!(metrics.filter_cache.peak_bytes <= 4096);
    if policy != cognivium_storage_columnar::PointFilterPolicy::Off {
        assert!(metrics.filter.partitions > 0);
        assert!(metrics.filter.probes > 0);
    }
    drop(storage);
    let reopened = LocalStorage::open_with_config(dir.path(), config).unwrap();
    for seq in 0..=40 {
        check(seq, &*reopened.snapshot(CommitSeq(seq)).unwrap());
    }
    for (seq, snapshot) in &pinned {
        check(*seq, &**snapshot);
    }
}

#[test]
fn view_rejects_mismatched_bindings_and_overlapping_memory() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(PayloadCompression::Raw);
    let storage = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
    write(&storage, 1, "a", false);
    storage.checkpoint(CommitSeq(1)).unwrap();
    for seq in 2..=3 {
        write(&storage, seq, "a", false);
        storage.flush_delta().unwrap();
    }
    let view = storage.read_state().unwrap().file_view.clone();
    let check = |manifest, bases, runs| {
        assert!(FileReadView::new(manifest, bases, runs, &config).is_err());
    };
    let mut wrong = view.manifest.clone();
    wrong.runs[0].coverage_start = CommitSeq(1);
    check(wrong, view.bases.clone(), view.runs.clone());
    let mut reversed = view.runs.clone();
    reversed.reverse();
    check(view.manifest.clone(), view.bases.clone(), reversed);
    let mut wrong = view.manifest.clone();
    wrong.bases[0].min_resource_id = Some(ResourceId::parse("0").unwrap());
    check(wrong, view.bases.clone(), view.runs.clone());
    let mut wrong = view.manifest.clone();
    wrong.runs[1].file.min_commit = CommitSeq(2);
    check(wrong, view.bases.clone(), view.runs.clone());
    let mut wrong = view.manifest.clone();
    wrong.runs[1].file.crc32 ^= 1;
    check(wrong, view.bases.clone(), view.runs.clone());
    let mut wrong = view.manifest.clone();
    wrong.bases[0].file.digest.value.push('0');
    check(wrong, view.bases.clone(), view.runs.clone());
    check(view.manifest.clone(), Vec::new(), view.runs.clone());
    let mut memory = cognivium_storage_delta::DeltaMemTable::new(Default::default()).unwrap();
    memory
        .apply(&[PhysicalRow {
            resource_id: ResourceId::parse("a").unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![1],
        }])
        .unwrap();
    assert!(
        view.visible(
            &memory.snapshot(),
            &ResourceId::parse("a").unwrap(),
            CommitSeq(3),
            &PointReadCounters::default()
        )
        .is_err()
    );
}

#[test]
fn covered_file_fault_is_not_a_point_dependency_but_backup_and_open_reject_it() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(PayloadCompression::Raw);
    let storage = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
    write(&storage, 1, "a", false);
    storage.checkpoint(CommitSeq(1)).unwrap();
    write(&storage, 2, "a", false);
    storage.flush_delta().unwrap();
    let view = storage.read_state().unwrap().file_view.clone();
    let truncate = |name: &str| {
        std::fs::OpenOptions::new()
            .write(true)
            .open(storage.directory.join(name))
            .unwrap()
            .set_len(0)
            .unwrap();
    };
    truncate(&view.manifest.bases[0].file.name);
    let id = ResourceId::parse("a").unwrap();
    assert_eq!(
        storage.snapshot(CommitSeq(2)).unwrap().get(&id).unwrap(),
        Some(vec![2; 4097])
    );
    assert!(storage.snapshot(CommitSeq(1)).unwrap().get(&id).is_err());
    assert!(storage.backup_view().is_err());
    truncate(&view.manifest.runs[0].file.name);
    let before_runs = storage.point.runs.load(Ordering::Relaxed);
    assert!(storage.snapshot(CommitSeq(2)).unwrap().get(&id).is_err());
    assert_eq!(storage.point.runs.load(Ordering::Relaxed), before_runs + 1);
    drop(storage);
    assert!(LocalStorage::open_with_config(dir.path(), config).is_err());
}

#[test]
fn empty_commits_and_maximum_temporal_coverage_do_not_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(PayloadCompression::Raw);
    let storage = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
    let id = ResourceId::parse("edge").unwrap();
    assert!(
        storage
            .snapshot(CommitSeq(0))
            .unwrap()
            .get(&id)
            .unwrap()
            .is_none()
    );
    let prepared = storage
        .prepare(&MutationBatch {
            mutations: Vec::new(),
        })
        .unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    storage.flush_delta().unwrap();
    assert!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&id)
            .unwrap()
            .is_none()
    );
    drop(storage);
    let storage = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert!(
        storage
            .snapshot(CommitSeq(0))
            .unwrap()
            .get(&id)
            .unwrap()
            .is_none()
    );

    for empty in [true, false] {
        let expected = PhysicalRow {
            resource_id: id.clone(),
            commit_seq: CommitSeq(u64::MAX),
            type_url: "edge".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![7],
        };
        let rows = if empty {
            Vec::new()
        } else {
            vec![expected.clone()]
        };
        let (bytes, run) = ImmutableRun::build(
            rows,
            CommitSeq(1),
            CommitSeq(u64::MAX),
            0,
            config.columnar.clone(),
        )
        .unwrap();
        let binding = manifest::bind_run(
            "edge".into(),
            "delta-00000000000000000001.run".into(),
            bytes.len(),
            run.file_digest().clone(),
            run.file_crc32(),
            &run,
            &ColumnCodecRegistry::with_builtins(),
        )
        .unwrap();
        let view = FileReadView::new(
            manifest::Manifest {
                generation: 1,
                durable_delta_watermark: CommitSeq(u64::MAX),
                runs: vec![binding],
                ..manifest::Manifest::empty()
            },
            Vec::new(),
            vec![Arc::new(run)],
            &config,
        )
        .unwrap();
        let counters = PointReadCounters::default();
        for seq in [0, 1, u64::MAX - 1, u64::MAX] {
            assert_eq!(
                view.visible(&DeltaSnapshot::default(), &id, CommitSeq(seq), &counters)
                    .unwrap(),
                (!empty && seq == u64::MAX).then(|| expected.clone())
            );
        }
    }
}

#[test]
fn concurrent_readers_capture_one_generation_during_file_publication() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(PayloadCompression::Raw);
    config.compaction_fan_in = 2;
    let storage = Arc::new(LocalStorage::open_with_config(dir.path(), config).unwrap());
    write(&storage, 1, "a", false);
    storage.checkpoint(CommitSeq(1)).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(4));
    std::thread::scope(|scope| {
        for _ in 0..3 {
            let barrier = barrier.clone();
            let storage = storage.clone();
            scope.spawn(move || {
                let pinned = storage.snapshot(CommitSeq(1)).unwrap();
                let id = ResourceId::parse("a").unwrap();
                for _ in 2..=17 {
                    barrier.wait();
                    for _ in 0..12 {
                        let head = storage.head().unwrap();
                        let current = storage.snapshot(head).unwrap().get(&id).unwrap();
                        assert_eq!(
                            current,
                            (!head.0.is_multiple_of(5)).then(|| vec![head.0 as u8; 4097])
                        );
                        assert_eq!(pinned.get(&id).unwrap(), Some(vec![1; 4097]));
                    }
                    barrier.wait();
                }
            });
        }
        for seq in 2..=17 {
            barrier.wait();
            write(&storage, seq, "a", seq % 5 == 0);
            storage.flush_delta().unwrap();
            storage.compact_delta().unwrap();
            if seq % 4 == 0 {
                storage.checkpoint(CommitSeq(seq - 1)).unwrap();
            }
            barrier.wait();
        }
    });
}
