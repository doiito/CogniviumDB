use super::range_checkpoint::{assert_history, write};
use super::*;
use cognivium_common::publication::PublicationPhase;
use cognivium_storage_columnar::{PayloadCompression, PointFilterPolicy};

#[derive(Debug, Clone, Copy)]
enum Operation {
    Checkpoint,
    Range,
    Freeze,
    Compact,
    History,
}

const OPERATIONS: [Operation; 5] = [
    Operation::Checkpoint,
    Operation::Range,
    Operation::Freeze,
    Operation::Compact,
    Operation::History,
];
const POINTS: [FaultPoint; 9] = [
    FaultPoint::ManifestCreated,
    FaultPoint::ManifestWritten,
    FaultPoint::BeforeFileSync,
    FaultPoint::FileSynced,
    FaultPoint::BeforeReplace,
    FaultPoint::ManifestReplaced,
    FaultPoint::DirectorySynced,
    FaultPoint::BeforeInstall,
    FaultPoint::Installed,
];

fn config(adaptive: bool, filtered: bool) -> LocalStorageConfig {
    let mut config = LocalStorageConfig {
        compaction_fan_in: 16,
        base_segment_target_rows: 2,
        ..Default::default()
    };
    config.columnar.max_cached_row_group_bytes = 1;
    config.columnar.row_group_rows = 2;
    config.columnar.payload_compression = if adaptive {
        PayloadCompression::AdaptiveZstdLevel1
    } else {
        PayloadCompression::Raw
    };
    config.columnar.point_filter = if filtered {
        PointFilterPolicy::blocked_bloom12()
    } else {
        PointFilterPolicy::Off
    };
    config
}

fn fixture(
    path: &std::path::Path,
    operation: Operation,
    config: LocalStorageConfig,
) -> (LocalStorage, Vec<PhysicalRow>) {
    let mut storage = LocalStorage::open_with_config(path, config).unwrap();
    let mut oracle = Vec::new();
    write(&storage, 1, &["a", "m", "z"], &mut oracle);
    storage.checkpoint(CommitSeq(1)).unwrap();
    write(&storage, 2, &["a", "m", "z"], &mut oracle);
    storage.flush_delta().unwrap();
    write(&storage, 3, &["a", "m", "z"], &mut oracle);
    if !matches!(operation, Operation::Freeze) {
        storage.flush_delta().unwrap();
    }
    if matches!(operation, Operation::Compact) {
        storage.config.compaction_fan_in = 2;
    }
    (storage, oracle)
}

fn operate(storage: &LocalStorage, operation: Operation) -> Result<()> {
    match operation {
        Operation::Checkpoint => storage.checkpoint(CommitSeq(3)).map(|_| ()),
        Operation::Range => storage.checkpoint_range(&range(), CommitSeq(3)).map(|_| ()),
        Operation::Freeze => storage.flush_delta().map(|_| ()),
        Operation::Compact => storage.compact_delta().map(|_| ()),
        Operation::History => storage.augment_history(CommitSeq(3), []).map(|_| ()),
    }
}

fn range() -> CheckpointRange {
    CheckpointRange {
        start: Some(ResourceId::parse("m").unwrap()),
        end: Some(ResourceId::parse("n").unwrap()),
    }
}

fn phase(point: FaultPoint) -> Option<PublicationPhase> {
    match point {
        FaultPoint::BeforeReplace => Some(PublicationPhase::PointerReplace),
        FaultPoint::ManifestReplaced => Some(PublicationPhase::DirectorySync),
        FaultPoint::DirectorySynced | FaultPoint::BeforeInstall | FaultPoint::Installed => {
            Some(PublicationPhase::MemoryInstall)
        }
        _ => None,
    }
}

fn inventory(path: &std::path::Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(inventory(&path));
        } else {
            files.insert(path.clone(), fs::read(path).unwrap());
        }
    }
    files
}

fn assert_fenced(storage: &LocalStorage) {
    let before = inventory(&storage.directory);
    let batch = MutationBatch {
        mutations: Vec::new(),
    };
    let errors = [
        storage.prepare(&batch).unwrap_err(),
        storage.checkpoint(CommitSeq(3)).unwrap_err(),
        storage
            .checkpoint_range(&range(), CommitSeq(3))
            .unwrap_err(),
        storage.flush_delta().unwrap_err(),
        storage.compact_delta().unwrap_err(),
        storage.augment_history(CommitSeq(3), []).unwrap_err(),
        storage.reclaim_storage().unwrap_err(),
        storage.backup_view().unwrap_err(),
    ];
    for error in errors {
        assert_eq!(error.code, "STORAGE_RECOVERY_REQUIRED");
        assert!(!error.retryable);
    }
    assert_eq!(
        inventory(&storage.directory),
        before,
        "fenced calls must not change the namespace or file bytes"
    );
}

#[test]
fn publication_error_matrix_preserves_history_and_sticks_until_reopen() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for adaptive in [false, true] {
        for filtered in [false, true] {
            for operation in OPERATIONS {
                for point in POINTS {
                    let directory = tempfile::tempdir().unwrap();
                    let config = config(adaptive, filtered);
                    let (storage, oracle) = fixture(directory.path(), operation, config.clone());
                    let pinned = storage.snapshot(CommitSeq(2)).unwrap();
                    let old_manifest = fs::read(storage.directory.join("MANIFEST.json")).unwrap();
                    let old_generation =
                        storage.read_state().unwrap().file_view.manifest.generation;
                    let hooks = storage.fault_controller();
                    hooks.arm(point, 1, FaultAction::Error).unwrap();
                    let error = operate(&storage, operation).unwrap_err();
                    assert_eq!(
                        storage
                            .device_io
                            .snapshot()
                            .unwrap()
                            .capacity
                            .reserved_bytes,
                        0,
                        "capacity permit leaked for {operation:?} {point:?}"
                    );
                    assert!(hooks.was_triggered(), "{operation:?} {point:?}");
                    assert_eq!(
                        storage.publication_status().first_failed_phase,
                        phase(point),
                        "{operation:?} {point:?}"
                    );
                    assert_history(&storage, &oracle);
                    assert_eq!(
                        pinned.get(&ResourceId::parse("m").unwrap()).unwrap(),
                        Some(vec![2; 4097])
                    );
                    let new_generation =
                        storage.read_state().unwrap().file_view.manifest.generation;
                    assert_eq!(
                        new_generation > old_generation,
                        point == FaultPoint::Installed
                    );
                    let changed =
                        fs::read(storage.directory.join("MANIFEST.json")).unwrap() != old_manifest;
                    assert_eq!(
                        changed,
                        matches!(
                            point,
                            FaultPoint::ManifestReplaced
                                | FaultPoint::DirectorySynced
                                | FaultPoint::BeforeInstall
                                | FaultPoint::Installed
                        )
                    );
                    if phase(point).is_some() {
                        assert_eq!(error.code, "STORAGE_RECOVERY_REQUIRED");
                        assert_fenced(&storage);
                        assert!(
                            storage
                                .maintenance_snapshot()
                                .unwrap()
                                .publication
                                .recovery_required
                        );
                    } else {
                        assert_eq!(error.code, "INJECTED_IO_ERROR");
                        assert!(storage.is_write_healthy());
                        operate(&storage, operation).unwrap();
                    }
                    drop(pinned);
                    drop(storage);
                    let reopened =
                        LocalStorage::open_with_config(directory.path(), config).unwrap();
                    assert!(reopened.is_write_healthy());
                    let recovered_head = reopened.head().unwrap();
                    let recovered: Vec<_> = oracle
                        .into_iter()
                        .filter(|row| row.commit_seq <= recovered_head)
                        .collect();
                    assert_history(&reopened, &recovered);
                }
            }
        }
    }
}

#[test]
fn publication_unwind_fences_despite_poisoned_locks_and_keeps_owned_readers() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for operation in OPERATIONS {
        for point in [
            FaultPoint::BeforeReplace,
            FaultPoint::ManifestReplaced,
            FaultPoint::BeforeInstall,
            FaultPoint::Installed,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let (storage, _) = fixture(directory.path(), operation, config(false, false));
            let pinned = storage.snapshot(CommitSeq(2)).unwrap();
            storage
                .fault_controller()
                .arm(point, 1, FaultAction::Panic)
                .unwrap();
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| operate(
                    &storage, operation
                )))
                .is_err()
            );
            assert_eq!(
                storage
                    .device_io
                    .snapshot()
                    .unwrap()
                    .capacity
                    .reserved_bytes,
                0,
                "capacity permit leaked after unwind for {operation:?} {point:?}"
            );
            assert_eq!(
                storage.publication_status().first_failed_phase,
                phase(point)
            );
            assert_fenced(&storage);
            assert_eq!(
                pinned.get(&ResourceId::parse("m").unwrap()).unwrap(),
                Some(vec![2; 4097])
            );
        }
    }
}

#[test]
fn publication_recovery_seal_failure_precedes_all_startup_namespace_gc() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for has_manifest in [false, true] {
        for point in [FaultPoint::OpenFileSync, FaultPoint::OpenDirectorySync] {
            if !has_manifest && point == FaultPoint::OpenFileSync {
                continue;
            }
            let directory = tempfile::tempdir().unwrap();
            let storage = LocalStorage::open(directory.path()).unwrap();
            if has_manifest {
                storage.checkpoint(CommitSeq(0)).unwrap();
            }
            // Recognized abandoned staging output, eligible for startup cleanup.
            fs::write(
                storage.directory.join(".MANIFEST.json.tmp-999999"),
                b"abandoned",
            )
            .unwrap();
            let before = inventory(directory.path());
            drop(storage);
            let hooks = FaultController::default();
            hooks.arm(point, 1, FaultAction::Error).unwrap();
            let error =
                LocalStorage::open_with_faults(directory.path(), Default::default(), hooks.clone())
                    .unwrap_err();
            assert_eq!(error.code, "INJECTED_IO_ERROR");
            assert!(hooks.was_triggered());
            assert_eq!(inventory(directory.path()), before);
            let reopened = LocalStorage::open(directory.path()).unwrap();
            assert!(reopened.is_write_healthy());
            assert!(
                !reopened
                    .directory
                    .join(".MANIFEST.json.tmp-999999")
                    .exists()
            );
        }
    }
}

#[test]
fn publication_counter_overflow_is_rejected_before_pointer_replace() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for operation in [Operation::Freeze, Operation::Compact, Operation::Range] {
        let directory = tempfile::tempdir().unwrap();
        let (storage, _) = fixture(directory.path(), operation, config(false, false));
        {
            let mut state = storage.state.write().unwrap();
            match operation {
                Operation::Freeze => state.freezes_total = u64::MAX,
                Operation::Compact => state.compactions_total = u64::MAX,
                Operation::Range => state.range_checkpoints_total = u64::MAX,
                _ => unreachable!(),
            }
        }
        let manifest = fs::read(storage.directory.join("MANIFEST.json")).unwrap();
        assert!(operate(&storage, operation).is_err());
        assert!(storage.is_write_healthy());
        assert_eq!(
            fs::read(storage.directory.join("MANIFEST.json")).unwrap(),
            manifest
        );
    }
}

#[test]
fn publication_history_addition_keeps_pre_operation_snapshot_and_reopens_visible_branch() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    use cognivium_storage_api::HistoryMutation;
    for point in [
        FaultPoint::BeforeReplace,
        FaultPoint::BeforeInstall,
        FaultPoint::Installed,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let (storage, _) = fixture(directory.path(), Operation::History, config(true, true));
        let pinned = storage.snapshot(CommitSeq(3)).unwrap();
        let id = ResourceId::parse("new-history").unwrap();
        storage
            .fault_controller()
            .arm(point, 1, FaultAction::Error)
            .unwrap();
        let addition = HistoryMutation {
            commit_seq: CommitSeq(1),
            mutation: Mutation {
                resource_id: id.clone(),
                type_url: "added".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: b"added".to_vec(),
            },
        };
        assert_eq!(
            storage
                .augment_history(CommitSeq(3), [Ok(addition)])
                .unwrap_err()
                .code,
            "STORAGE_RECOVERY_REQUIRED"
        );
        assert_eq!(pinned.get(&id).unwrap(), None);
        assert_eq!(
            storage.snapshot(CommitSeq(3)).unwrap().get(&id).unwrap(),
            (point == FaultPoint::Installed).then(|| b"added".to_vec())
        );
        assert_fenced(&storage);
        drop(pinned);
        drop(storage);
        let reopened = LocalStorage::open(directory.path()).unwrap();
        assert_eq!(
            reopened.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
            (point != FaultPoint::BeforeReplace).then(|| b"added".to_vec())
        );
    }
}
