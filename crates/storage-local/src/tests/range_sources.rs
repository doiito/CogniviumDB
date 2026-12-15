use super::*;
use cognivium_storage_columnar::{PayloadCompression, PointFilterPolicy};

#[test]
fn concurrent_readers_never_capture_an_over_limit_or_partial_merge_view() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let dir = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        range_source_soft_limit: 2,
        range_source_hard_limit: 4,
        compaction_fan_in: 32,
        l0_hard_runs: 32,
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(dir.path(), config).unwrap();
    let barrier = std::sync::Barrier::new(4);
    let done = std::sync::atomic::AtomicBool::new(false);
    struct Complete<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Complete<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    std::thread::scope(|scope| {
        let mut readers = Vec::new();
        for _ in 0..3 {
            readers.push(scope.spawn(|| {
                barrier.wait();
                let mut reads = 0;
                while !done.load(Ordering::Acquire) {
                    let head = storage.head().unwrap();
                    let view = storage.snapshot(head).unwrap();
                    let expected = if head.0 == 0 || head.0.is_multiple_of(5) {
                        None
                    } else {
                        Some(vec![head.0 as u8; 64])
                    };
                    assert_eq!(
                        view.get(&ResourceId::parse("shared").unwrap()).unwrap(),
                        expected
                    );
                    assert!(storage.read_state().unwrap().file_view.range_sources.peak <= 4);
                    reads += 1;
                    std::thread::yield_now();
                }
                reads
            }));
        }
        barrier.wait();
        let completion = Complete(&done);
        for seq in 1..=20 {
            write(&storage, seq);
            storage.flush_delta().unwrap();
        }
        drop(completion);
        assert!(readers.into_iter().all(|reader| reader.join().unwrap() > 0));
    });
    assert_history(&storage, 20);
}

#[test]
fn many_disjoint_durable_files_do_not_consume_the_same_range_budget() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let dir = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        range_source_soft_limit: 1,
        range_source_hard_limit: 2,
        compaction_fan_in: 32,
        l0_hard_runs: 32,
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
    for seq in 1..=12 {
        let id = ResourceId::parse(format!("unique-{seq:02}")).unwrap();
        publish(
            &storage,
            seq,
            &id,
            "type",
            MutationOperation::Put,
            &[seq as u8],
        );
        storage.flush_delta().unwrap();
    }
    let metrics = storage.maintenance_snapshot().unwrap().range_sources;
    assert_eq!(
        (metrics.peak, metrics.nonempty_runs, metrics.coalesces),
        (1, 12, 0)
    );
    drop(storage);
    let reopened = LocalStorage::open_with_config(dir.path(), config).unwrap();
    for seq in 1..=12 {
        let id = ResourceId::parse(format!("unique-{seq:02}")).unwrap();
        assert_eq!(
            reopened
                .snapshot(CommitSeq(seq - 1))
                .unwrap()
                .get(&id)
                .unwrap(),
            None
        );
        assert_eq!(
            reopened.snapshot(CommitSeq(12)).unwrap().get(&id).unwrap(),
            Some(vec![seq as u8])
        );
    }
}

fn assert_history(storage: &LocalStorage, through: u64) {
    let id = ResourceId::parse("shared").unwrap();
    for seq in 0..=through {
        let expected = if seq == 0 || seq % 5 == 0 {
            None
        } else {
            Some(vec![seq as u8; 64])
        };
        assert_eq!(
            storage.snapshot(CommitSeq(seq)).unwrap().get(&id).unwrap(),
            expected
        );
    }
}

fn write(storage: &LocalStorage, seq: u64) {
    publish(
        storage,
        seq,
        &ResourceId::parse("shared").unwrap(),
        &format!("type-{seq}"),
        if seq.is_multiple_of(5) {
            MutationOperation::Delete
        } else {
            MutationOperation::Put
        },
        &if seq.is_multiple_of(5) {
            Vec::new()
        } else {
            vec![seq as u8; 64]
        },
    );
}

#[test]
fn bounded_sources_preserve_history_pins_checkpoint_and_reopen() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for filter in [PointFilterPolicy::Off, PointFilterPolicy::blocked_bloom12()] {
            let dir = tempfile::tempdir().unwrap();
            let config = LocalStorageConfig {
                range_source_soft_limit: 2,
                range_source_hard_limit: 4,
                compaction_fan_in: 32,
                l0_hard_runs: 32,
                columnar: cognivium_storage_columnar::ColumnarLimits {
                    row_group_rows: 3,
                    max_cached_row_group_bytes: 1,
                    point_filter: filter,
                    payload_compression: compression,
                    ..Default::default()
                },
                ..Default::default()
            };
            let storage = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
            let mut pinned = Vec::new();
            for seq in 1..=24 {
                write(&storage, seq);
                storage.flush_delta().unwrap();
                assert!(storage.maintenance_snapshot().unwrap().range_sources.peak <= 4);
                if seq % 3 == 0 {
                    pinned.push((seq, storage.snapshot(CommitSeq(seq)).unwrap()));
                }
            }
            assert_history(&storage, 24);
            assert!(
                storage
                    .maintenance_snapshot()
                    .unwrap()
                    .range_sources
                    .coalesces
                    > 0
            );
            storage.checkpoint(CommitSeq(12)).unwrap();
            storage.reclaim_storage().unwrap();
            assert_history(&storage, 24);
            for (seq, snapshot) in &pinned {
                assert_eq!(
                    snapshot.get(&ResourceId::parse("shared").unwrap()).unwrap(),
                    if seq % 5 == 0 {
                        None
                    } else {
                        Some(vec![*seq as u8; 64])
                    }
                );
            }
            drop(storage);
            let reopened = LocalStorage::open_with_config(dir.path(), config).unwrap();
            assert_history(&reopened, 24);
        }
    }
}

#[test]
fn real_multilevel_runs_coalesce_without_level_promotion_or_coverage_loss() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let dir = tempfile::tempdir().unwrap();
    let mut config = LocalStorageConfig {
        compaction_fan_in: 2,
        range_source_soft_limit: 32,
        range_source_hard_limit: 64,
        ..Default::default()
    };
    let initial = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
    for seq in 1..=15 {
        write(&initial, seq);
        initial.flush_delta().unwrap();
    }
    assert_eq!(
        initial
            .read_state()
            .unwrap()
            .file_view
            .runs
            .iter()
            .map(|run| run.level())
            .collect::<Vec<_>>(),
        vec![3, 2, 1, 0]
    );
    drop(initial);
    config.range_source_soft_limit = 2;
    config.range_source_hard_limit = 4;
    let storage = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
    let pinned = storage.snapshot(CommitSeq(9)).unwrap();
    assert_eq!(
        storage.maintenance_snapshot().unwrap().range_sources.peak,
        4
    );
    assert!(storage.compact_delta().unwrap() > 0);
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.range_sources.peak, 2);
    assert_eq!(metrics.range_sources.coalesces, 2);
    assert_eq!(metrics.durable_delta_watermark, CommitSeq(15));
    assert_history(&storage, 15);
    storage.reclaim_storage().unwrap();
    assert_eq!(
        pinned.get(&ResourceId::parse("shared").unwrap()).unwrap(),
        Some(vec![9; 64])
    );
    assert!(storage.maintenance_snapshot().unwrap().retired_pending > 0);
    drop(pinned);
    storage.reclaim_storage().unwrap();
    drop(storage);
    assert_history(
        &LocalStorage::open_with_config(dir.path(), config).unwrap(),
        15,
    );
}

#[test]
fn unmergeable_freeze_and_prepared_admission_fail_without_losing_committed_rows() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let dir = tempfile::tempdir().unwrap();
    let mut config = maintenance_config(1);
    config.max_batch_rows = 1;
    config.memtable_hard_rows = 2;
    config.compaction_fan_in = 4;
    config.max_compaction_bytes = 1;
    config.range_source_soft_limit = 1;
    config.range_source_hard_limit = 2;
    let storage = LocalStorage::open_with_config(dir.path(), config).unwrap();
    for seq in 1..=4 {
        write(&storage, seq);
    }
    let before = fs::read(dir.path().join("base/MANIFEST.json")).unwrap();
    let files = storage.backup_files().unwrap();
    let head = storage.head().unwrap();
    let failure = storage.flush_delta().unwrap_err();
    assert_eq!(failure.code, "STORAGE_BACKPRESSURE");
    assert!(failure.retryable);
    assert_eq!(
        fs::read(dir.path().join("base/MANIFEST.json")).unwrap(),
        before
    );
    assert_eq!(storage.backup_files().unwrap(), files);
    assert_eq!(storage.head().unwrap(), head);
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("shared").unwrap(),
            type_url: "type".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![5; 64],
        }],
    };
    assert_eq!(
        storage.prepare(&batch).unwrap_err().code,
        "STORAGE_BACKPRESSURE"
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
    assert_history(&storage, 4);
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.range_sources.peak, 2);
    assert_eq!(metrics.memtable_rows, 2);
    assert!(metrics.range_sources.freeze_rejections > 0);
    storage.checkpoint(CommitSeq(4)).unwrap();
    let prepared = storage.prepare(&batch).unwrap();
    drop(prepared);
    assert!(
        !storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    assert_history(&storage, 4);
}

#[test]
fn tightening_source_limit_rejects_open_without_orphan_reconciliation() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let dir = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        compaction_fan_in: 32,
        l0_hard_runs: 32,
        range_source_soft_limit: 32,
        range_source_hard_limit: 64,
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(dir.path(), config.clone()).unwrap();
    for seq in 1..=3 {
        write(&storage, seq);
        storage.flush_delta().unwrap();
    }
    drop(storage);
    let before = fs::read(dir.path().join("base/MANIFEST.json")).unwrap();
    let names = || {
        let mut names = fs::read_dir(dir.path().join("base"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect::<Vec<_>>();
        names.sort();
        names
    };
    let original = names();
    let strict = LocalStorageConfig {
        range_source_soft_limit: 1,
        range_source_hard_limit: 2,
        ..config.clone()
    };
    assert_eq!(
        LocalStorage::open_with_config(dir.path(), strict.clone())
            .unwrap_err()
            .code,
        "STORAGE_BACKPRESSURE"
    );
    assert_eq!(names(), original);
    assert_eq!(
        fs::read(dir.path().join("base/MANIFEST.json")).unwrap(),
        before
    );
    let maintenance = LocalStorage::open_with_config(dir.path(), config).unwrap();
    maintenance.checkpoint(CommitSeq(3)).unwrap();
    drop(maintenance);
    assert_history(
        &LocalStorage::open_with_config(dir.path(), strict).unwrap(),
        3,
    );
}
