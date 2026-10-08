use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use cognivium_file_lock::FileLockMode;
use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::tree_cleanup::TreeCleanupEvent;
use cognivium_resource_governor::{DeviceIoGovernor, DeviceIoOperationLimits};
use cognivium_testkit::fault::FaultAction;

use super::*;
use crate::{ArtifactLoadMemory, generation_lock::GenerationProtection};

pub(super) fn work(n: usize) -> ResourceBudget {
    ResourceBudget::new(n, 17, Deadline::unbounded())
}

pub(super) fn name(id: u64, age: u64) -> String {
    format!(
        "q-{}-g-{id:020}-{}-t-{age:020}",
        "a".repeat(64),
        "b".repeat(16)
    )
}

pub(super) fn fixture(n: u64) -> (tempfile::TempDir, LocalArtifactStore, SharedMemoryBudget) {
    let root = tempfile::tempdir().unwrap();
    let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        root.path(),
        DeviceIoGovernor::new(Default::default()).unwrap(),
        ArtifactLoadMemory::new(parent.child(4 * 1024 * 1024)),
    )
    .unwrap();
    for id in (1..=n).rev() {
        let path = root.path().join("quarantine").join(name(id, 100));
        fs::create_dir(&path).unwrap();
        fs::write(path.join("data"), b"bytes").unwrap();
    }
    (root, store, parent)
}

fn finish(owner: &mut SweepOwner<'_>, allowance: usize) -> ArtifactSweepProgress {
    for _ in 0..10_000 {
        let mut budget = work(allowance);
        let progress = owner.advance(&mut budget).unwrap();
        assert_eq!(budget.remaining_io_bytes(), 17);
        assert!(owner.heap.len() <= owner.limit);
        if progress.complete {
            return progress;
        }
    }
    panic!("bounded windows did not complete");
}

#[test]
fn single_work_windows_retain_the_root_position_and_oldest_name_order() {
    let (root, store, parent) = fixture(130);
    let mut initial = work(1);
    let mut owner = SweepOwner::begin(&store, 100, 3, &mut initial).unwrap();
    assert_eq!(
        initial.remaining_candidates(),
        1,
        "creation does no FS work"
    );
    let progress = finish(&mut owner, 1);
    assert_eq!(
        (
            progress.report.scanned,
            progress.report.purged,
            progress.report.purged_bytes
        ),
        (130, 3, 15)
    );
    for id in 1..=130 {
        assert_eq!(
            root.path().join("quarantine").join(name(id, 100)).exists(),
            id > 3
        );
    }
    let held = parent.usage().used;
    assert_eq!(held, owner.reserved_memory_bytes());
    let before = store.device_io.snapshot();
    assert_eq!(owner.advance(&mut work(1)).unwrap(), progress);
    assert_eq!(
        store.device_io.snapshot(),
        before,
        "complete owner makes no FS calls"
    );
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn candidate_memory_is_bounded_by_limit_not_root_cardinality() {
    let mut peaks = Vec::new();
    for count in [32, 2048] {
        let (_root, store, parent) = fixture(count);
        let mut owner = SweepOwner::begin(&store, 100, 2, &mut work(128)).unwrap();
        let progress = finish(&mut owner, 128);
        assert_eq!(
            (progress.report.scanned, progress.report.purged),
            (count as u32, 2)
        );
        assert!(parent.usage().peak < 1024 * 1024);
        peaks.push(parent.usage().peak);
        drop(owner);
        assert_eq!(parent.usage().used, 0);
    }
    assert_eq!(
        peaks[0], peaks[1],
        "same paths and limit, same original parent peak"
    );
}

#[test]
fn bounded_heap_matches_a_full_age_and_name_oracle_across_window_sizes() {
    for allowance in [1, 7, 64] {
        let (_root, store, parent) = fixture(0);
        let mut oracle = Vec::new();
        for id in (1..=256).rev() {
            let age = id * 37 % 11 + 1;
            let name = name(id, age);
            let path = store.root.join("quarantine").join(&name);
            fs::create_dir(&path).unwrap();
            fs::write(path.join("data"), b"bytes").unwrap();
            if age <= 7 {
                oracle.push((age, name));
            }
        }
        oracle.sort();
        let expected = oracle
            .into_iter()
            .take(9)
            .map(|(_, name)| name)
            .collect::<std::collections::BTreeSet<_>>();
        let mut owner = SweepOwner::begin(&store, 7, 9, &mut work(allowance)).unwrap();
        let progress = finish(&mut owner, allowance);
        assert_eq!(
            (
                progress.report.scanned,
                progress.report.purged,
                progress.report.purged_bytes
            ),
            (256, 9, 45)
        );
        for id in 1..=256 {
            let name = name(id, id * 37 % 11 + 1);
            assert_eq!(
                store.root.join("quarantine").join(&name).exists(),
                !expected.contains(&name)
            );
        }
        drop(owner);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn preflight_refusals_do_not_allocate_or_admit_metadata() {
    let (_root, store, parent) = fixture(1);
    let peak_before = parent.usage().peak;
    let account_memory = SharedMemoryBudget::new(4096);
    let scope = store
        .device_io
        .observe_scoped_operation(
            &account_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 100,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    scope
        .run(|| {
            for limit in [0, MAX_SWEEP_ENTRIES + 1] {
                assert_eq!(
                    store
                        .begin_quarantine_sweep(100, limit, &mut work(1))
                        .unwrap_err()
                        .code,
                    "INVALID_SWEEP_LIMIT"
                );
            }
            assert_eq!(
                store
                    .begin_quarantine_sweep(u64::MAX, 1, &mut work(1))
                    .unwrap_err()
                    .code,
                "INVALID_SWEEP_TIME"
            );
            assert_eq!(
                store
                    .begin_quarantine_sweep(100, 1, &mut work(0))
                    .unwrap_err()
                    .code,
                "BUDGET_EXCEEDED"
            );
            let mut expired = ResourceBudget::new(1, 17, Deadline::after(Duration::ZERO));
            assert_eq!(
                store
                    .begin_quarantine_sweep(100, 1, &mut expired)
                    .unwrap_err()
                    .code,
                "DEADLINE_EXCEEDED"
            );
            assert_eq!(parent.usage().used, 0);
            assert_eq!(parent.usage().peak, peak_before);
            let pressure = parent.reserve(parent.usage().limit)?;
            assert_eq!(
                store
                    .begin_quarantine_sweep(100, 1, &mut work(1))
                    .unwrap_err()
                    .code,
                "ARTIFACT_MEMORY"
            );
            drop(pressure);
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.seal().unwrap().metadata_operations, 0);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn zero_and_expired_advances_never_move_or_fence_a_live_cursor() {
    let (_root, store, parent) = fixture(1);
    let mut owner = SweepOwner::begin(&store, 100, 1, &mut work(1)).unwrap();
    let before = store.device_io.snapshot();
    assert_eq!(
        owner.advance(&mut work(0)).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    let mut expired = ResourceBudget::new(1, 17, Deadline::after(Duration::ZERO));
    assert_eq!(
        owner.advance(&mut expired).unwrap_err().code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(expired.remaining_candidates(), 1);
    assert_eq!(store.device_io.snapshot(), before);
    assert_eq!(owner.phase, Phase::Opening);
    assert!(!owner.fenced);
    assert_eq!(finish(&mut owner, 1).report.purged, 1);
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn root_validation_finishes_before_any_candidate_deletion_and_fences_errors() {
    let (root, store, parent) = fixture(130);
    fs::write(root.path().join("quarantine/unsafe-file"), b"keep").unwrap();
    let mut owner = SweepOwner::begin(&store, 100, 3, &mut work(128)).unwrap();
    let error = loop {
        match owner.advance(&mut work(7)) {
            Ok(progress) => assert_eq!(progress.report.purged, 0),
            Err(error) => break error,
        }
    };
    assert_eq!(error.code, "ARTIFACT_CORRUPT");
    assert!(owner.fenced);
    assert_eq!(
        fs::read_dir(root.path().join("quarantine"))
            .unwrap()
            .count(),
        131
    );
    let before = store.device_io.snapshot();
    assert_eq!(
        owner.advance(&mut work(1000)).unwrap_err().code,
        "ARTIFACT_SWEEP_FENCED"
    );
    assert_eq!(store.device_io.snapshot(), before);
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn windows_release_namespace_protection_and_preserve_new_grace() {
    let (_root, store, parent) = fixture(20);
    let mut owner = SweepOwner::begin(&store, 100, 2, &mut work(2)).unwrap();
    assert!(!owner.advance(&mut work(2)).unwrap().scan_complete);
    // Real publication and quarantine between windows must not self-deadlock.
    store
        .publish(crate::tests::seed(99), crate::tests::files())
        .unwrap();
    store
        .quarantine(&crate::tests::artifact_key(99), "new between windows")
        .unwrap();
    let progress = finish(&mut owner, 3);
    assert_eq!(progress.report.purged, 2);
    assert!(progress.report.scanned >= 20 && progress.report.scanned <= 21);
    assert_eq!(
        fs::read_dir(store.root.join("quarantine")).unwrap().count(),
        19
    );
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

fn scanned(owner: &mut SweepOwner<'_>) {
    while owner.phase != Phase::Deleting {
        assert_eq!(owner.advance(&mut work(1)).unwrap().report.purged, 0);
    }
}

#[test]
fn candidate_replacement_is_rejected_without_deleting_either_inode() {
    let (root, store, parent) = fixture(1);
    let path = root.path().join("quarantine").join(name(1, 100));
    let old = root.path().join("original");
    let mut owner = SweepOwner::begin(&store, 100, 1, &mut work(1)).unwrap();
    scanned(&mut owner);
    fs::rename(&path, &old).unwrap();
    fs::create_dir(&path).unwrap();
    fs::write(path.join("data"), b"replacement").unwrap();
    assert_eq!(
        owner.advance(&mut work(1000)).unwrap_err().code,
        "ARTIFACT_GENERATION_CHANGED"
    );
    assert_eq!(fs::read(old.join("data")).unwrap(), b"bytes");
    assert_eq!(fs::read(path.join("data")).unwrap(), b"replacement");
    assert_eq!(owner.report.purged, 0);
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn a_replaced_root_cannot_resume_a_reader_from_the_original_inode() {
    let (root, store, parent) = fixture(1);
    let mut owner = SweepOwner::begin(&store, 100, 1, &mut work(1)).unwrap();
    owner.advance(&mut work(1)).unwrap();
    let old = root.path().join("old-quarantine");
    fs::rename(root.path().join("quarantine"), &old).unwrap();
    fs::create_dir(root.path().join("quarantine")).unwrap();
    let mut budget = work(1000);
    assert_eq!(
        owner.advance(&mut budget).unwrap_err().code,
        "ARTIFACT_NAMESPACE_CHANGED"
    );
    assert_eq!(budget.remaining_candidates(), 1000);
    assert!(old.join(name(1, 100)).join("data").is_file());
    assert!(owner.fenced);
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn reader_lease_busy_keeps_the_active_tree_and_retry_does_not_refill_work() {
    let (root, store, parent) = fixture(1);
    let path = root.path().join("quarantine").join(name(1, 100));
    let mut owner = SweepOwner::begin(&store, 100, 1, &mut work(1)).unwrap();
    scanned(&mut owner);
    let lease =
        GenerationProtection::acquire(&store, &path, FileLockMode::Shared, store.io_context())
            .unwrap();
    let mut budget = work(100);
    assert_eq!(
        owner.advance(&mut budget).unwrap_err().code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert_eq!(budget.remaining_candidates(), 99);
    assert!(owner.active.is_some());
    assert!(path.join("data").is_file());
    drop(lease);
    let report = finish(&mut owner, 1);
    assert_eq!((report.report.purged, report.report.purged_bytes), (1, 5));
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn root_removed_error_and_panic_retain_the_original_parent_barrier_and_receipt() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        let (root, store, parent) = fixture(1);
        let mut owner = SweepOwner::begin(&store, 100, 1, &mut work(128)).unwrap();
        store
            .tree_cleanup_fault
            .arm(TreeCleanupEvent::RootRemoved, 1, action)
            .unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| owner.advance(&mut work(1000))));
        match action {
            FaultAction::Error => assert_eq!(result.unwrap().unwrap_err().code, "ARTIFACT_IO"),
            FaultAction::Panic => assert!(result.is_err()),
            _ => unreachable!(),
        }
        assert!(!root.path().join("quarantine").join(name(1, 100)).exists());
        assert_eq!(owner.report.purged, 0, "no receipt before parent sync");
        assert!(owner.active.is_some());
        let report = finish(&mut owner, 1);
        assert_eq!((report.report.purged, report.report.purged_bytes), (1, 5));
        assert_eq!(owner.advance(&mut work(1)).unwrap(), report);
        drop(owner);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn captured_account_sealing_cannot_be_escaped_by_a_later_window() {
    let (_root, store, parent) = fixture(1);
    let scope_memory = SharedMemoryBudget::new(4096);
    let scope = store
        .device_io
        .observe_scoped_operation(
            &scope_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 100,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let mut owner = scope
        .run(|| SweepOwner::begin(&store, 100, 1, &mut work(1)))
        .unwrap();
    scope.run(|| owner.advance(&mut work(1))).unwrap();
    let receipt = scope.seal().unwrap();
    let mut later = work(1000);
    assert_eq!(
        owner.advance(&mut later).unwrap_err().code,
        "IO_OPERATION_SEALED"
    );
    assert_eq!(later.remaining_candidates(), 1000);
    assert_eq!(scope.receipt().unwrap(), receipt);
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}
