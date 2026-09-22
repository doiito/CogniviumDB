use super::*;
use cognivium_storage_api::{HistoryMutation, SnapshotRow};
use cognivium_storage_columnar::{ColumnarLimits, PayloadCompression, PointFilterPolicy};
use cognivium_storage_delta::PhysicalMergeCursor;

fn range(start: Option<&str>, end: Option<&str>) -> CheckpointRange {
    CheckpointRange {
        start: start.map(|key| ResourceId::parse(key).unwrap()),
        end: end.map(|key| ResourceId::parse(key).unwrap()),
    }
}

fn config() -> LocalStorageConfig {
    LocalStorageConfig {
        base_segment_target_rows: 1,
        compaction_fan_in: 16,
        columnar: ColumnarLimits {
            row_group_rows: 2,
            max_cached_row_group_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn range_checkpoint_publication_is_classified_as_maintenance_io() {
    let directory = tempfile::tempdir().unwrap();
    let (storage, device_io) = open_with_device_io(directory.path(), config());
    let mut oracle = Vec::new();
    write(&storage, 1, &["a"], &mut oracle);
    let before_inventory = storage.maintenance_snapshot().unwrap();
    let before = device_io.snapshot().unwrap();
    let receipt = storage
        .checkpoint_range(&range(Some("a"), Some("b")), CommitSeq(1))
        .unwrap();
    let after_inventory = storage.maintenance_snapshot().unwrap();
    let after = device_io.snapshot().unwrap();
    let before_maintenance = &before.classes[&cognivium_resource_governor::IoClass::Maintenance];
    let after_maintenance = &after.classes[&cognivium_resource_governor::IoClass::Maintenance];
    assert!(after_maintenance.data_admitted_total > before_maintenance.data_admitted_total);
    assert!(after_maintenance.metadata_admitted_total > before_maintenance.metadata_admitted_total);
    assert_eq!(
        after.classes[&cognivium_resource_governor::IoClass::Interactive].admitted_total,
        before.classes[&cognivium_resource_governor::IoClass::Interactive].admitted_total
    );
    assert_eq!(after.inflight_operations, 0);
    assert_eq!(after.inflight_bytes, 0);
    assert!(receipt.preparation_freeze);
    assert_eq!(
        after_inventory.output_inventory_scans_total
            - before_inventory.output_inventory_scans_total,
        2
    );
    assert_eq!(
        after_inventory.output_inventory_admissions_total
            - before_inventory.output_inventory_admissions_total,
        5
    );
    assert_eq!(
        after_inventory.output_inventory_reused_admissions_total
            - before_inventory.output_inventory_reused_admissions_total,
        3
    );
    assert_history(&storage, &oracle);
}

pub(super) fn write(storage: &LocalStorage, seq: u64, ids: &[&str], oracle: &mut Vec<PhysicalRow>) {
    let rows: Vec<_> = ids
        .iter()
        .map(|id| PhysicalRow {
            resource_id: ResourceId::parse(*id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: format!("type-{}", seq % 3),
            schema_version: (seq % 2 + 1) as u32,
            operation: if seq.is_multiple_of(4) {
                RowOperation::Delete
            } else {
                RowOperation::Put
            },
            payload: if seq.is_multiple_of(4) {
                Vec::new()
            } else {
                vec![seq as u8; 4097]
            },
        })
        .collect();
    let batch = MutationBatch {
        mutations: rows
            .iter()
            .map(|row| Mutation {
                resource_id: row.resource_id.clone(),
                type_url: row.type_url.clone(),
                schema_version: row.schema_version,
                operation: if row.operation == RowOperation::Delete {
                    MutationOperation::Delete
                } else {
                    MutationOperation::Put
                },
                payload: row.payload.clone(),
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
    oracle.extend(rows);
}

pub(super) fn assert_history(storage: &LocalStorage, oracle: &[PhysicalRow]) {
    let state = storage.read_state().unwrap();
    let readers: Vec<_> = state
        .file_view
        .bases
        .iter()
        .map(Arc::as_ref)
        .chain(state.file_view.runs.iter().map(|run| run.reader()))
        .collect();
    let mut cursor =
        PhysicalMergeCursor::through_delta(&readers, state.delta.snapshot().cursor(), state.head)
            .unwrap();
    let mut physical = Vec::new();
    while let Some(row) = cursor.next_row().unwrap() {
        physical.push(row);
    }
    let mut sorted = oracle.to_vec();
    sorted.sort_by(|a, b| (&a.resource_id, a.commit_seq).cmp(&(&b.resource_id, b.commit_seq)));
    assert_eq!(
        physical, sorted,
        "every physical version has one conserved owner"
    );
    let head = state.head.0;
    drop(state);
    for seq in 0..=head {
        let mut visible = BTreeMap::new();
        for row in oracle.iter().filter(|row| row.commit_seq.0 <= seq) {
            visible.insert(row.resource_id.clone(), row);
        }
        let snapshot = storage.snapshot(CommitSeq(seq)).unwrap();
        for id in ["a", "m", "z", "absent"] {
            let id = ResourceId::parse(id).unwrap();
            let expected = visible
                .get(&id)
                .filter(|row| row.operation == RowOperation::Put)
                .map(|row| SnapshotRow {
                    resource_id: row.resource_id.clone(),
                    commit_seq: row.commit_seq,
                    type_url: row.type_url.clone(),
                    schema_version: row.schema_version,
                    payload: row.payload.clone(),
                });
            assert_eq!(
                snapshot.get_row(&id).unwrap(),
                expected,
                "id={id:?}, seq={seq}"
            );
        }
        for kind in ["type-0", "type-1", "type-2", "missing-type"] {
            let expected: Vec<_> = visible
                .values()
                .filter(|row| row.operation == RowOperation::Put && row.type_url == kind)
                .map(|row| (row.resource_id.clone(), row.payload.clone()))
                .collect();
            assert_eq!(snapshot.scan_type(kind).unwrap(), expected);
        }
    }
}

#[test]
fn local_relocation_conserves_history_cold_files_empty_coverage_pins_and_backup() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for filter in [PointFilterPolicy::Off, PointFilterPolicy::blocked_bloom12()] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config();
            cfg.columnar.payload_compression = compression;
            cfg.columnar.point_filter = filter;
            let storage = LocalStorage::open_with_config(dir.path(), cfg.clone()).unwrap();
            let mut oracle = Vec::new();
            write(&storage, 1, &["a", "m", "z"], &mut oracle);
            storage.checkpoint(CommitSeq(1)).unwrap();
            for seq in 2..=6 {
                write(&storage, seq, &["a", "m", "z"], &mut oracle);
            }
            storage.flush_delta().unwrap();
            let before = storage.read_state().unwrap().file_view.clone();
            let pinned = storage.snapshot(CommitSeq(3)).unwrap();
            let receipt = storage
                .checkpoint_range(&range(Some("m"), Some("n")), CommitSeq(4))
                .unwrap();
            assert_eq!(
                (
                    receipt.global_base_watermark,
                    receipt.durable_delta_watermark
                ),
                (CommitSeq(1), CommitSeq(6))
            );
            assert_eq!(
                (
                    receipt.stats.moved_rows,
                    receipt.stats.rewritten_bases,
                    receipt.stats.reused_bases,
                    receipt.stats.rewritten_runs
                ),
                (3, 1, 2, 1)
            );
            assert!(!receipt.preparation_freeze);
            let after = storage.read_state().unwrap().file_view.clone();
            for index in [0, 2] {
                assert_eq!(before.manifest.bases[index], after.manifest.bases[index]);
                assert!(Arc::ptr_eq(&before.bases[index], &after.bases[index]));
            }
            assert_eq!(after.runs[0].row_count(), 12);
            assert_eq!(
                (after.runs[0].coverage_start(), after.runs[0].coverage_end()),
                (CommitSeq(2), CommitSeq(6))
            );
            assert_history(&storage, &oracle);
            let reads = storage.maintenance_snapshot().unwrap();
            assert_eq!(
                storage
                    .snapshot(CommitSeq(3))
                    .unwrap()
                    .get(&ResourceId::parse("m").unwrap())
                    .unwrap(),
                Some(vec![3; 4097])
            );
            let reads_after = storage.maintenance_snapshot().unwrap();
            assert_eq!(
                reads.point_run_readers_touched_total,
                reads_after.point_run_readers_touched_total
            );
            assert!(
                reads_after.point_checkpoint_runs_pruned_total
                    > reads.point_checkpoint_runs_pruned_total
            );
            // Fully relocate every row but retain the independent empty coverage Run.
            let all = storage
                .checkpoint_range(&range(None, None), CommitSeq(6))
                .unwrap();
            assert_eq!(all.global_base_watermark, CommitSeq(1));
            assert_eq!(
                storage.read_state().unwrap().file_view.runs[0].row_count(),
                0
            );
            assert_eq!(
                storage.maintenance_snapshot().unwrap().range_sources.peak,
                0
            );
            assert_history(&storage, &oracle);
            let reads = storage.maintenance_snapshot().unwrap();
            storage
                .snapshot(CommitSeq(6))
                .unwrap()
                .get(&ResourceId::parse("m").unwrap())
                .unwrap();
            let pruned = storage.maintenance_snapshot().unwrap();
            assert_eq!(
                pruned.point_run_readers_touched_total,
                reads.point_run_readers_touched_total
            );
            assert!(
                pruned.point_checkpoint_runs_pruned_total
                    > reads.point_checkpoint_runs_pruned_total
            );
            storage.reclaim_storage().unwrap();
            assert_eq!(
                pinned.get(&ResourceId::parse("m").unwrap()).unwrap(),
                Some(vec![3; 4097])
            );
            let backup = tempfile::tempdir().unwrap();
            fs::create_dir(backup.path().join("base")).unwrap();
            let lease = storage.backup_view().unwrap();
            for file in lease.files() {
                fs::copy(
                    file,
                    backup.path().join("base").join(file.file_name().unwrap()),
                )
                .unwrap();
            }
            drop(lease);
            let restored = LocalStorage::open_with_config(backup.path(), cfg.clone()).unwrap();
            assert_history(&restored, &oracle);
            drop(storage);
            let reopened = LocalStorage::open_with_config(dir.path(), cfg).unwrap();
            assert_history(&reopened, &oracle);
            assert_eq!(
                reopened
                    .read_state()
                    .unwrap()
                    .file_view
                    .manifest
                    .format_version,
                6
            );
        }
    }
}

#[test]
fn boundary_base_keeps_newer_outside_versions_and_global_paths_normalize_v6() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config();
    cfg.base_segment_target_rows = 100;
    cfg.compaction_fan_in = 2;
    let storage = LocalStorage::open_with_config(dir.path(), cfg.clone()).unwrap();
    let mut oracle = Vec::new();
    write(&storage, 1, &["a", "m", "z"], &mut oracle);
    storage.checkpoint(CommitSeq(1)).unwrap();
    for seq in 2..=6 {
        write(&storage, seq, &["a", "m", "z"], &mut oracle);
    }
    // Public entry first makes the entire commit prefix durable.
    let receipt = storage
        .checkpoint_range(&range(Some("m"), None), CommitSeq(6))
        .unwrap();
    assert!(receipt.preparation_freeze);
    storage
        .checkpoint_range(&range(None, Some("b")), CommitSeq(4))
        .unwrap();
    assert_history(&storage, &oracle);
    assert_eq!(
        storage.checkpoint(CommitSeq(5)).unwrap_err().code,
        "CHECKPOINT_REGRESSION"
    );
    for seq in 7..=10 {
        write(&storage, seq, &["a", "m", "z"], &mut oracle);
        storage.flush_delta().unwrap();
    }
    assert!(storage.maintenance_snapshot().unwrap().compactions_total > 0);
    assert_history(&storage, &oracle);
    storage.checkpoint(CommitSeq(8)).unwrap();
    assert_eq!(
        storage
            .read_state()
            .unwrap()
            .file_view
            .coverage
            .bands()
            .len(),
        1
    );
    assert_history(&storage, &oracle);
    storage
        .augment_history(CommitSeq(10), Vec::<Result<HistoryMutation>>::new())
        .unwrap();
    assert_eq!(
        storage
            .read_state()
            .unwrap()
            .file_view
            .manifest
            .format_version,
        6
    );
    assert_history(&storage, &oracle);
    drop(storage);
    assert_history(
        &LocalStorage::open_with_config(dir.path(), cfg).unwrap(),
        &oracle,
    );
}

#[test]
fn invalid_ranges_limits_and_pending_writes_do_not_publish() {
    for budget in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config();
        match budget {
            0 => cfg.max_range_watermark_bands = 2,
            1 => cfg.max_range_checkpoint_input_files = 1,
            2 => cfg.max_range_checkpoint_input_bytes = 1,
            3 => cfg.max_range_checkpoint_input_rows = 1,
            _ => cfg.max_active_base_rows = cfg.max_base_segment_rows,
        }
        let mut storage = LocalStorage::open_with_config(dir.path(), cfg).unwrap();
        let mut oracle = Vec::new();
        write(&storage, 1, &["a", "m", "z"], &mut oracle);
        storage.checkpoint(CommitSeq(1)).unwrap();
        write(&storage, 2, &["a", "m", "z"], &mut oracle);
        storage.flush_delta().unwrap();
        let path = storage.directory.join("MANIFEST.json");
        let original = fs::read(&path).unwrap();
        for (requested, seq, error) in [
            (range(Some("m"), Some("m")), 2, "INVALID_CHECKPOINT_RANGE"),
            (range(Some("z"), Some("a")), 2, "INVALID_CHECKPOINT_RANGE"),
            (range(None, None), 3, "SNAPSHOT_TOO_NEW"),
            (range(None, None), 0, "CHECKPOINT_REGRESSION"),
        ] {
            assert_eq!(
                storage
                    .checkpoint_range(&requested, CommitSeq(seq))
                    .unwrap_err()
                    .code,
                error
            );
            assert_eq!(fs::read(&path).unwrap(), original);
        }
        let prepared = storage.prepare(&MutationBatch::default()).unwrap();
        assert_eq!(
            storage
                .checkpoint_range(&range(None, None), CommitSeq(2))
                .unwrap_err()
                .code,
            "STORAGE_WRITE_PENDING"
        );
        drop(prepared);
        if budget == 4 {
            // Force an output/Manifest admission failure after immutable output;
            // the old manifest and every visible version must remain authoritative.
            storage.config.max_active_base_rows = 3;
        }
        assert!(
            storage
                .checkpoint_range(&range(Some("m"), Some("n")), CommitSeq(2))
                .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), original);
        assert_eq!(
            storage
                .maintenance_snapshot()
                .unwrap()
                .range_checkpoints_total,
            0
        );
        assert_history(&storage, &oracle);
        drop(storage);
        assert_history(
            &LocalStorage::open_with_config(dir.path(), config()).unwrap(),
            &oracle,
        );
    }
}

#[test]
fn prefix_checkpoint_can_relieve_source_pressure_without_advancing_global_anchor() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = LocalStorageConfig {
        range_source_soft_limit: 1,
        range_source_hard_limit: 2,
        max_compaction_bytes: 1,
        ..config()
    };
    let storage = LocalStorage::open_with_config(dir.path(), cfg).unwrap();
    let mut oracle = Vec::new();
    for seq in 1..=2 {
        write(&storage, seq, &["m"], &mut oracle);
        storage.flush_delta().unwrap();
    }
    write(&storage, 3, &["m"], &mut oracle);
    let receipt = storage
        .checkpoint_range(&range(Some("m"), Some("n")), CommitSeq(3))
        .unwrap();
    assert_eq!(receipt.prefix_checkpoint.as_ref().unwrap().moved_rows, 2);
    assert!(
        receipt.total_elapsed_micros
            >= receipt.stats.elapsed_micros
                + receipt.prefix_checkpoint.as_ref().unwrap().elapsed_micros
    );
    assert!(receipt.preparation_freeze);
    assert_eq!(
        (
            receipt.global_base_watermark,
            receipt.durable_delta_watermark
        ),
        (CommitSeq(0), CommitSeq(3))
    );
    assert_eq!(
        storage
            .maintenance_snapshot()
            .unwrap()
            .range_checkpoints_total,
        2
    );
    assert_history(&storage, &oracle);
}

#[test]
fn empty_commits_and_unchanged_ranges_reuse_every_file() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(dir.path(), config()).unwrap();
    let mut oracle = Vec::new();
    write(&storage, 1, &["a"], &mut oracle);
    storage.flush_delta().unwrap();
    write(&storage, 2, &[], &mut oracle);
    let receipt = storage
        .checkpoint_range(&range(Some("m"), None), CommitSeq(2))
        .unwrap();
    assert_eq!(receipt.stats.moved_rows, 0);
    assert_eq!(receipt.stats.output_encoded_bytes, 0);
    let before = storage.read_state().unwrap().file_view.clone();
    let receipt = storage
        .checkpoint_range(&range(Some("m"), None), CommitSeq(2))
        .unwrap();
    assert_eq!(receipt.stats.candidate_input_files, 0);
    let after = storage.read_state().unwrap().file_view.clone();
    assert!(
        before
            .runs
            .iter()
            .zip(&after.runs)
            .all(|(a, b)| Arc::ptr_eq(a, b))
    );
    assert_eq!(after.manifest.durable_delta_watermark, CommitSeq(2));
    assert_history(&storage, &oracle);
}

#[test]
fn unsuccessful_freeze_retry_keeps_only_the_valid_prefix_maintenance_committed() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = LocalStorageConfig {
        range_source_soft_limit: 1,
        range_source_hard_limit: 2,
        max_compaction_bytes: 1,
        ..config()
    };
    let storage = LocalStorage::open_with_config(dir.path(), cfg).unwrap();
    let mut oracle = Vec::new();
    for seq in 1..=2 {
        write(&storage, seq, &["a", "m"], &mut oracle);
        storage.flush_delta().unwrap();
    }
    write(&storage, 3, &["a", "m"], &mut oracle);
    let error = storage
        .checkpoint_range(&range(Some("m"), Some("n")), CommitSeq(3))
        .unwrap_err();
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable);
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(
        (
            metrics.logical_head,
            metrics.durable_delta_watermark,
            metrics.base_watermark
        ),
        (CommitSeq(3), CommitSeq(2), CommitSeq(0))
    );
    assert_eq!(metrics.range_checkpoints_total, 1);
    assert_eq!(metrics.maximum_range_watermark, CommitSeq(2));
    assert_eq!(metrics.memtable_rows, 2);
    assert_history(&storage, &oracle);
}

#[test]
fn concurrent_readers_observe_complete_generations_during_local_publication() {
    use std::sync::atomic::AtomicBool;
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(dir.path(), config()).unwrap();
    let ready = std::sync::Barrier::new(2);
    let done = AtomicBool::new(false);
    struct Complete<'a>(&'a AtomicBool);
    impl Drop for Complete<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            ready.wait();
            let mut checks = 0;
            while !done.load(Ordering::Acquire) {
                let seq = storage.head().unwrap();
                let view = storage.snapshot(seq).unwrap();
                let expected = if seq.0 == 0 || seq.0.is_multiple_of(4) {
                    None
                } else {
                    Some(vec![seq.0 as u8; 4097])
                };
                for id in ["a", "m", "z"] {
                    assert_eq!(view.get(&ResourceId::parse(id).unwrap()).unwrap(), expected);
                }
                checks += 1;
                std::thread::yield_now();
            }
            checks
        });
        ready.wait();
        let completion = Complete(&done);
        let mut oracle = Vec::new();
        for seq in 1..=12 {
            write(&storage, seq, &["a", "m", "z"], &mut oracle);
            storage
                .checkpoint_range(&range(Some("m"), Some("n")), CommitSeq(seq))
                .unwrap();
        }
        drop(completion);
        assert!(reader.join().unwrap() > 0);
        assert_history(&storage, &oracle);
    });
}

#[test]
fn manifest_rename_failure_does_not_install_prepared_range_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(dir.path(), config()).unwrap();
    let mut oracle = Vec::new();
    write(&storage, 1, &["a", "m", "z"], &mut oracle);
    storage.flush_delta().unwrap();
    let original = storage.read_state().unwrap().file_view.clone();
    let path = storage.directory.join("MANIFEST.json");
    let saved = dir.path().join("saved-manifest.json");
    fs::rename(&path, &saved).unwrap();
    fs::create_dir(&path).unwrap(); // deterministic rename-to-directory failure
    assert!(
        storage
            .checkpoint_range(&range(Some("m"), Some("n")), CommitSeq(1))
            .is_err()
    );
    assert!(Arc::ptr_eq(
        &original,
        &storage.read_state().unwrap().file_view
    ));
    fs::remove_dir(&path).unwrap();
    fs::rename(saved, path).unwrap();
    assert_history(&storage, &oracle);
    drop(storage);
    let reopened = LocalStorage::open_with_config(dir.path(), config()).unwrap();
    assert_history(&reopened, &oracle);
    assert_eq!(
        reopened
            .read_state()
            .unwrap()
            .file_view
            .manifest
            .format_version,
        6
    );
}
