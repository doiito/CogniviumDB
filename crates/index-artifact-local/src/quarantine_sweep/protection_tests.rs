use std::fs::{File, TryLockError};
use std::panic::{AssertUnwindSafe, catch_unwind};

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::ArtifactQuarantineSweep;
use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::{DeviceIoOperationLimits, tree_cleanup::TreeCleanupEvent};
use cognivium_testkit::fault::FaultAction;

use super::{
    SweepOwner,
    tests::{fixture, work},
};

fn partial(owner: &mut SweepOwner<'_>) -> std::path::PathBuf {
    for _ in 0..1000 {
        owner.advance(&mut work(1)).unwrap();
        if let Some(active) = &owner.active
            && active.cleanup.progress().removed_members != 0
        {
            return active.path.clone();
        }
    }
    panic!("partial mutation was not observed");
}

fn finish(owner: &mut SweepOwner<'_>) {
    for _ in 0..1000 {
        let progress = owner.advance(&mut work(1)).unwrap();
        if progress.complete {
            assert_eq!(
                (progress.report.purged, progress.report.purged_bytes),
                (2, 10)
            );
            return;
        }
    }
    panic!("protected background cycle did not complete");
}

#[test]
fn error_and_unwind_keep_the_original_pin_and_only_credit_completed_trees() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        let (_root, store, parent) = fixture(2);
        let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(1)).unwrap();
        store
            .tree_cleanup_fault
            .arm(TreeCleanupEvent::MemberRemoved, 1, action)
            .unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| owner.advance(&mut work(1000))));
        match action {
            FaultAction::Error => assert_eq!(result.unwrap().unwrap_err().code, "ARTIFACT_IO"),
            FaultAction::Panic => assert!(result.is_err()),
            _ => unreachable!(),
        }
        let active = owner.active.as_ref().unwrap();
        assert_eq!(active.cleanup.progress().removed_bytes, 5);
        let file = File::open(&active.path).unwrap();
        assert!(matches!(
            file.try_lock_shared(),
            Err(TryLockError::WouldBlock)
        ));
        assert!(matches!(file.try_lock(), Err(TryLockError::WouldBlock)));
        assert_eq!(
            (
                owner.progress().report.purged,
                owner.progress().report.purged_bytes
            ),
            (0, 0)
        );
        finish(&mut owner);
        drop(owner);
        drop(file);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn retained_inode_does_not_hold_namespace_and_drop_releases_original_parent() {
    let (_root, store, parent) = fixture(2);
    let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(1)).unwrap();
    let path = partial(&mut owner);
    let file = File::open(&path).unwrap();
    assert!(matches!(file.try_lock(), Err(TryLockError::WouldBlock)));
    // A different generation can still use the original namespace protocol.
    store
        .publish(crate::tests::seed(1), crate::tests::files())
        .unwrap();
    store
        .quarantine(&crate::tests::artifact_key(1), "independent")
        .unwrap();
    assert!(!store.contains(&crate::tests::artifact_key(1)).unwrap());
    assert!(parent.usage().used > owner.reserved_memory_bytes());
    drop(owner);
    file.try_lock_shared().unwrap();
    drop(file);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn retained_protection_never_authorizes_a_replacement_inode() {
    let (_root, store, parent) = fixture(2);
    let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(1)).unwrap();
    let path = partial(&mut owner);
    let old = store.root.join("original-partial-tree");
    std::fs::rename(&path, &old).unwrap();
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("data"), b"replacement preserved").unwrap();
    assert_eq!(
        owner.advance(&mut work(1000)).unwrap_err().code,
        "ARTIFACT_GENERATION_CHANGED"
    );
    assert_eq!(
        std::fs::read(path.join("data")).unwrap(),
        b"replacement preserved"
    );
    assert_eq!(owner.progress().report.purged, 0);
    let file = File::open(&old).unwrap();
    assert!(matches!(
        file.try_lock_shared(),
        Err(TryLockError::WouldBlock)
    ));
    drop(owner);
    file.try_lock_shared().unwrap();
    drop(file);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn retained_pin_does_not_extend_expired_windows_or_escape_a_sealed_scope() {
    let (_root, store, parent) = fixture(2);
    let memory = SharedMemoryBudget::new(4096);
    let scope = store
        .device_io
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 100_000,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let mut owner = scope
        .run(|| SweepOwner::begin_background(&store, 100, 1, &mut work(1)))
        .unwrap();
    let path = partial(&mut owner);
    let before = store.device_io.snapshot();
    let mut expired = ResourceBudget::new(1, 17, Deadline::after(std::time::Duration::ZERO));
    assert_eq!(
        owner.advance(&mut expired).unwrap_err().code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(store.device_io.snapshot(), before);
    let receipt = scope.seal().unwrap();
    let mut later = work(1000);
    assert_eq!(
        owner.advance(&mut later).unwrap_err().code,
        "IO_OPERATION_SEALED"
    );
    assert_eq!(later.remaining_candidates(), 1000);
    assert_eq!(scope.receipt().unwrap(), receipt);
    let file = File::open(&path).unwrap();
    assert!(matches!(
        file.try_lock_shared(),
        Err(TryLockError::WouldBlock)
    ));
    drop(owner);
    file.try_lock_shared().unwrap();
    drop(file);
    drop(scope);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn shared_reader_cannot_enter_a_partially_deleted_background_tree() {
    let (_root, store, parent) = fixture(2);
    let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(1)).unwrap();
    for _ in 0..1000 {
        owner.advance(&mut work(1)).unwrap();
        if owner
            .active
            .as_ref()
            .is_some_and(|active| active.cleanup.progress().removed_members != 0)
        {
            let path = owner.active.as_ref().unwrap().path.clone();
            let file = File::open(&path).unwrap();
            assert!(
                matches!(file.try_lock_shared(), Err(TryLockError::WouldBlock)),
                "an already modified tree must not admit a new reader between windows"
            );
            drop(file);
            let mut completed = false;
            for _ in 0..1000 {
                let progress = owner.advance(&mut work(1)).unwrap();
                if progress.complete {
                    assert_eq!(
                        (progress.report.purged, progress.report.purged_bytes),
                        (2, 10)
                    );
                    completed = true;
                    break;
                }
            }
            assert!(completed);
            drop(owner);
            assert_eq!(parent.usage().used, 0);
            return;
        }
    }
    panic!("did not observe a partial deletion window");
}
