use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_resource_governor::{DeviceIoGovernor, DeviceIoOperationLimits};

use super::*;
use crate::ArtifactLoadMemory;

#[test]
fn writable_cleanup_admits_parent_peak_before_inspection_or_deletion() {
    let root = persistent_root();
    drop(LocalArtifactStore::open(root.path()).unwrap());
    let orphan = candidate(root.path());
    fs::create_dir(&orphan).unwrap();
    fs::write(orphan.join("data.bin"), b"owned").unwrap();
    let required = super::super::reconcile::RECONCILE_MEMORY_BYTES;
    let parent = SharedMemoryBudget::new(required - 1);
    let memory = ArtifactLoadMemory::new(parent.clone());
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let error =
        LocalArtifactStore::open_with_resources(root.path(), governor.clone(), memory.clone())
            .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_MEMORY");
    assert!(orphan.exists());
    assert_eq!(memory.snapshot().reconcile_admissions, 0);
    assert_eq!(memory.snapshot().rejections, 1);
    assert_eq!(parent.usage().used, 0);
    let parent = SharedMemoryBudget::new(required);
    let memory = ArtifactLoadMemory::new(parent.clone());
    let store =
        LocalArtifactStore::open_with_resources(root.path(), governor, memory.clone()).unwrap();
    assert!(!orphan.exists());
    assert_eq!(memory.snapshot().reconcile_admissions, 1);
    assert_eq!(memory.snapshot().manifest_admissions, 0);
    assert_eq!(parent.usage().peak, required);
    assert_eq!(parent.usage().used, 0);
    drop(store);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn multi_batch_validation_exhaustion_deletes_nothing_and_fresh_budget_can_recover() {
    let root = persistent_root();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        root.path(),
        governor.clone(),
        ArtifactLoadMemory::new(memory.clone()),
    )
    .unwrap();
    let mut owned = Vec::new();
    for _ in 0..130 {
        let path = candidate(root.path());
        fs::create_dir(&path).unwrap();
        fs::write(path.join("data.bin"), b"owned").unwrap();
        owned.push(path);
    }
    let limited = governor
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 20,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(
        limited.run(|| store.initialize_staging()).unwrap_err().code,
        "IO_OPERATION_LIMIT"
    );
    let original = limited.seal().unwrap();
    assert_eq!(original.metadata_operations, 20);
    assert!(owned.iter().all(|path| path.join("data.bin").is_file()));
    let recovery = governor
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 10_000,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    recovery.run(|| store.initialize_staging()).unwrap();
    assert!(recovery.seal().unwrap().metadata_operations > 130);
    assert!(owned.iter().all(|path| !path.exists()));
    assert_eq!(limited.receipt().unwrap(), original);
    drop((store, limited, recovery));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn foreign_entries_after_many_candidates_still_cause_zero_deletion() {
    let root = persistent_root();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let mut owned = Vec::new();
    for _ in 0..70 {
        let path = candidate(root.path());
        fs::create_dir(&path).unwrap();
        owned.push(path);
    }
    fs::write(root.path().join(DIRECTORY).join("foreign"), b"not-owned").unwrap();
    assert_eq!(
        store.initialize_staging().unwrap_err().code,
        "ARTIFACT_STAGING_CORRUPT"
    );
    assert!(owned.iter().all(|path| path.is_dir()));
    assert_eq!(
        fs::read(root.path().join(DIRECTORY).join("foreign")).unwrap(),
        b"not-owned"
    );
}

#[test]
fn unknown_legacy_members_are_streamed_without_retaining_them_or_deleting_them() {
    let root = persistent_root();
    for name in ["generations", "quarantine", DIRECTORY] {
        fs::create_dir(root.path().join(name)).unwrap();
    }
    for entry in 0..130 {
        fs::write(
            root.path()
                .join("generations")
                .join(format!("published-{entry}")),
            b"keep",
        )
        .unwrap();
    }
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let operation = governor
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 100,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let store = operation
        .run(|| {
            LocalArtifactStore::open_with_resources(
                root.path(),
                governor.clone(),
                ArtifactLoadMemory::new(memory.clone()),
            )
        })
        .unwrap();
    assert!(operation.seal().unwrap().metadata_operations >= 3);
    assert_eq!(
        fs::read_dir(root.path().join("generations"))
            .unwrap()
            .count(),
        130
    );
    for entry in 0..130 {
        assert_eq!(
            fs::read(
                root.path()
                    .join("generations")
                    .join(format!("published-{entry}"))
            )
            .unwrap(),
            b"keep"
        );
    }
    drop((store, operation));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn candidate_count_limit_rejects_before_any_validated_directory_is_deleted() {
    let root = persistent_root();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let mut owned = Vec::new();
    for _ in 0..=MAX_STAGING_DIRECTORIES {
        let path = candidate(root.path());
        fs::create_dir(&path).unwrap();
        owned.push(path);
    }
    assert_eq!(
        store.initialize_staging().unwrap_err().code,
        "ARTIFACT_STAGING_CORRUPT"
    );
    assert!(owned.iter().all(|path| path.is_dir()));
    assert_eq!(store.load_memory_snapshot().memory.used, 0);
}

#[test]
fn cleanup_interrupted_during_mutation_can_retry_only_the_remaining_debt() {
    let mut full_metadata = 0;
    for interrupted in [false, true] {
        let root = persistent_root();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let store = LocalArtifactStore::open_with_resources(
            root.path(),
            governor.clone(),
            ArtifactLoadMemory::new(memory.clone()),
        )
        .unwrap();
        let mut owned = Vec::new();
        for _ in 0..4 {
            let path = candidate(root.path());
            fs::create_dir(&path).unwrap();
            fs::write(path.join("data.bin"), b"owned").unwrap();
            owned.push(path);
        }
        let operation = governor
            .observe_scoped_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1,
                    // Last child sync fails before rmdir; later parent-sync-only
                    // cutoffs can legitimately have no directory debt remaining.
                    maximum_metadata_operations: if interrupted { full_metadata - 5 } else { 1000 },
                },
                Deadline::unbounded(),
            )
            .unwrap();
        let result = operation.run(|| store.initialize_staging());
        let receipt = operation.seal().unwrap();
        if interrupted {
            assert_eq!(result.unwrap_err().code, "IO_OPERATION_LIMIT");
            assert_eq!(receipt.metadata_operations, full_metadata - 5);
            assert_eq!(owned.iter().filter(|path| path.exists()).count(), 1);
            let retry = governor
                .observe_scoped_operation(
                    &memory,
                    DeviceIoOperationLimits {
                        maximum_admitted_data_bytes: 1,
                        maximum_metadata_operations: full_metadata,
                    },
                    Deadline::unbounded(),
                )
                .unwrap();
            retry.run(|| store.initialize_staging()).unwrap();
            assert!(retry.seal().unwrap().metadata_operations < full_metadata);
            assert!(owned.iter().all(|path| !path.exists()));
            assert_eq!(operation.receipt().unwrap(), receipt);
        } else {
            result.unwrap();
            full_metadata = receipt.metadata_operations;
            assert!(full_metadata > 6);
        }
        drop((store, operation));
        assert_eq!(memory.usage().used, 0);
    }
}
