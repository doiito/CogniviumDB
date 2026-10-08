use std::fs;

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_file_lock::FileLockMode;
use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::DeviceIoOperationLimits;

use super::tests::{fixture, name, work};
use super::*;
use crate::generation_lock::GenerationProtection;

fn finish(owner: &mut SweepOwner<'_>, allowance: usize) -> ArtifactSweepProgress {
    for _ in 0..100_000 {
        let mut budget = work(allowance);
        let progress = owner.advance(&mut budget).unwrap();
        assert_eq!(budget.remaining_io_bytes(), 17);
        assert!(owner.heap.len() <= owner.limit && owner.selected.len() <= owner.limit);
        if progress.complete {
            return progress;
        }
    }
    panic!("background cycle did not finish");
}

#[test]
fn single_root_cycles_process_all_batches_across_small_windows_and_preserve_future_age() {
    for allowance in [1, 7, 64] {
        let (root, store, parent) = fixture(130);
        let future = root.path().join("quarantine").join(name(999, 101));
        fs::create_dir(&future).unwrap();
        fs::write(future.join("data"), b"preserve").unwrap();
        let mut owner = SweepOwner::begin_background(&store, 100, 2, &mut work(allowance)).unwrap();
        let complete = finish(&mut owner, allowance);
        assert!(complete.scan_complete);
        assert_eq!(
            (
                complete.report.scanned,
                complete.report.purged,
                complete.report.purged_bytes
            ),
            (131, 130, 650)
        );
        assert_eq!(complete.deferred_busy, 0);
        assert_eq!(fs::read(future.join("data")).unwrap(), b"preserve");
        assert_eq!(
            fs::read_dir(store.root.join("quarantine")).unwrap().count(),
            1
        );
        let before = store.device_io.snapshot();
        assert_eq!(owner.progress(), complete);
        assert_eq!(owner.advance(&mut work(1)).unwrap(), complete);
        assert_eq!(store.device_io.snapshot(), before);
        drop(owner);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn busy_candidates_do_not_block_later_batches_and_next_cycle_retries_them() {
    let (root, store, parent) = fixture(130);
    let busy = root.path().join("quarantine").join(name(1, 100));
    let lease =
        GenerationProtection::acquire(&store, &busy, FileLockMode::Shared, store.io_context())
            .unwrap();
    let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(7)).unwrap();
    let complete = finish(&mut owner, 7);
    assert_eq!(
        (
            complete.report.scanned,
            complete.report.purged,
            complete.report.purged_bytes,
            complete.deferred_busy
        ),
        (130, 129, 645, 1)
    );
    assert_eq!(fs::read(busy.join("data")).unwrap(), b"bytes");
    drop(owner);
    drop(lease);
    let mut next = SweepOwner::begin_background(&store, 100, 1, &mut work(1)).unwrap();
    let complete = finish(&mut next, 1);
    assert_eq!(
        (
            complete.report.scanned,
            complete.report.purged,
            complete.report.purged_bytes,
            complete.deferred_busy
        ),
        (1, 1, 5, 0)
    );
    drop(next);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn busy_new_candidate_does_not_allocate_a_full_tree_plan() {
    let (_root, store, parent) = fixture(1);
    let path = store.root.join("quarantine").join(name(1, 100));
    let lease =
        GenerationProtection::acquire(&store, &path, FileLockMode::Shared, store.io_context())
            .unwrap();
    let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(7)).unwrap();
    let peak = parent.usage().peak;
    let complete = finish(&mut owner, 7);
    assert_eq!((complete.report.purged, complete.deferred_busy), (0, 1));
    assert_eq!(
        parent.usage().peak,
        peak,
        "no speculative maximum tree plan behind a lease"
    );
    assert!(owner.active.is_none());
    drop(owner);
    drop(lease);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn unmutated_active_plan_can_defer_after_lease_is_acquired_between_windows() {
    let (_root, store, parent) = fixture(2);
    let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(1)).unwrap();
    while owner.active.is_none() {
        owner.advance(&mut work(1)).unwrap();
    }
    let active = owner.active.as_ref().unwrap();
    assert_eq!(active.cleanup.progress().removed_members, 0);
    let path = active.path.clone();
    let lease =
        GenerationProtection::acquire(&store, &path, FileLockMode::Shared, store.io_context())
            .unwrap();
    let complete = finish(&mut owner, 7);
    assert_eq!((complete.report.purged, complete.deferred_busy), (1, 1));
    assert!(path.join("data").is_file());
    drop(owner);
    drop(lease);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn mutated_active_plan_is_never_discarded_when_a_later_lease_is_busy() {
    let (_root, store, parent) = fixture(1);
    let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(1)).unwrap();
    loop {
        owner.advance(&mut work(1)).unwrap();
        if owner
            .active
            .as_ref()
            .is_some_and(|active| active.cleanup.progress().removed_members != 0)
        {
            break;
        }
    }
    let active = owner.active.as_ref().unwrap();
    let path = active.path.clone();
    assert_eq!(active.cleanup.progress().removed_bytes, 5);
    let lease =
        GenerationProtection::acquire(&store, &path, FileLockMode::Shared, store.io_context())
            .unwrap();
    assert_eq!(
        owner.advance(&mut work(100)).unwrap_err().code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert!(owner.active.is_some());
    assert_eq!(
        (
            owner.progress().report.purged,
            owner.progress().deferred_busy
        ),
        (0, 0)
    );
    drop(lease);
    let complete = finish(&mut owner, 1);
    assert_eq!(
        (complete.report.purged, complete.report.purged_bytes),
        (1, 5)
    );
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn late_root_error_keeps_the_completed_prefix_and_fences_the_remaining_reader() {
    let (_root, store, parent) = fixture(20);
    let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(1)).unwrap();
    owner.advance(&mut work(1)).unwrap(); // Open, without reading any entry.
    owner.advance(&mut work(20)).unwrap(); // Explicitly retain a paid root batch.
    assert_eq!(owner.pending.as_ref().unwrap().entries().len(), 20);
    while owner.report.purged == 0 {
        owner.advance(&mut work(1)).unwrap();
    }
    assert!(
        !owner.progress().scan_complete,
        "batch completion is not root EOF"
    );
    let entry = &owner.pending.as_ref().unwrap().entries()[owner.pending_index];
    let path = store.root.join("quarantine").join(entry.name());
    fs::rename(&path, store.root.join("outside-original")).unwrap();
    fs::write(&path, b"unsafe replacement").unwrap();
    assert_eq!(
        owner.advance(&mut work(1000)).unwrap_err().code,
        "ARTIFACT_CORRUPT"
    );
    assert!(owner.fenced);
    assert_eq!(
        (
            owner.progress().report.purged,
            owner.progress().report.purged_bytes
        ),
        (1, 5)
    );
    let before = store.device_io.snapshot();
    assert_eq!(
        owner.advance(&mut work(1000)).unwrap_err().code,
        "ARTIFACT_SWEEP_FENCED"
    );
    assert_eq!(store.device_io.snapshot(), before);
    assert_eq!(fs::read(path).unwrap(), b"unsafe replacement");
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn cycle_memory_stays_bounded_by_batch_limit_not_number_of_processed_trees() {
    let mut peaks = Vec::new();
    for n in [32, 2048] {
        let (_root, store, parent) = fixture(n);
        let mut owner = SweepOwner::begin_background(&store, 100, 2, &mut work(128)).unwrap();
        assert_eq!(finish(&mut owner, 128).report.purged, n as u32);
        assert!(parent.usage().peak < 1024 * 1024);
        peaks.push(parent.usage().peak);
        drop(owner);
        assert_eq!(parent.usage().used, 0);
    }
    assert_eq!(peaks[0], peaks[1]);
}

#[test]
fn background_factory_never_escapes_zero_work_or_a_sealed_captured_account() {
    let (_root, store, parent) = fixture(1);
    let before = store.device_io.snapshot();
    assert_eq!(
        store
            .begin_background_quarantine_sweep(100, 1, &mut work(0))
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(store.device_io.snapshot(), before);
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
        .run(|| store.begin_background_quarantine_sweep(100, 1, &mut work(1)))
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
