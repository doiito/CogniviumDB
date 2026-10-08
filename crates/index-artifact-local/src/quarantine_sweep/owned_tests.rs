use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::{ArtifactQuarantineSweep, ArtifactStore, ArtifactSweepProgress};
use cognivium_resource_governor::{DeviceIoOperationLimits, tree_cleanup::TreeCleanupEvent};
use cognivium_testkit::fault::FaultAction;

use super::tests::{fixture, name, work};
use super::{SweepOwner, owned::StoreOwner};

fn finish(owner: &mut dyn ArtifactQuarantineSweep, allowance: usize) -> ArtifactSweepProgress {
    for _ in 0..10_000 {
        let mut budget = work(allowance);
        let progress = owner.advance(&mut budget).unwrap();
        assert_eq!(budget.remaining_io_bytes(), 17);
        assert_eq!(owner.progress(), progress);
        if progress.complete {
            return progress;
        }
    }
    panic!("owned sweep did not finish bounded windows");
}

#[test]
fn owned_handle_is_prepaid_and_shares_original_resource_domains_without_io() {
    let (_root, store, parent) = fixture(1);
    let borrowed = SweepOwner::begin(&store, 100, 1, &mut work(1)).unwrap();
    let borrowed_charge = borrowed.reserved_memory_bytes();
    drop(borrowed);
    let before = store.device_io.snapshot();
    let mut budget = work(1);
    let owner = SweepOwner::begin_owned(&store, 100, 1, &mut budget).unwrap();
    assert!(matches!(owner.store, StoreOwner::Owned(_)));
    assert!(owner.reserved_memory_bytes() > borrowed_charge);
    assert_eq!(parent.usage().used, owner.reserved_memory_bytes());
    assert_eq!(budget.remaining_candidates(), 1);
    assert_eq!(store.device_io.snapshot(), before);
    assert!(owner.store.device_io.shares_domain(&store.device_io));
    assert!(std::sync::Arc::ptr_eq(
        &owner.store.capacity_counters,
        &store.capacity_counters
    ));
    assert_eq!(
        owner.store.load_memory_snapshot(),
        store.load_memory_snapshot()
    );
    drop(store);
    assert_eq!(parent.usage().used, owner.reserved_memory_bytes());
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn owned_public_spi_survives_store_drop_and_cross_thread_small_windows() {
    let (root, store, parent) = fixture(130);
    let mut owner = store
        .begin_owned_quarantine_sweep(100, 4, &mut work(1))
        .unwrap();
    assert!(!owner.advance(&mut work(1)).unwrap().scan_complete);
    drop(store);
    let progress = std::thread::spawn(move || {
        let progress = finish(owner.as_mut(), 1);
        assert_eq!(owner.advance(&mut work(1)).unwrap(), progress);
        progress
    })
    .join()
    .unwrap();
    assert_eq!(
        (
            progress.report.scanned,
            progress.report.purged,
            progress.report.purged_bytes
        ),
        (130, 4, 20)
    );
    for id in 1..=130 {
        assert_eq!(
            root.path().join("quarantine").join(name(id, 100)).exists(),
            id > 4
        );
    }
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn extra_handle_charge_refusal_rolls_back_before_copy_or_filesystem_work() {
    let (_root, store, parent) = fixture(1);
    let borrowed = SweepOwner::begin(&store, 100, 1, &mut work(1)).unwrap();
    let charge = borrowed.reserved_memory_bytes();
    drop(borrowed);
    let pressure = parent.reserve(parent.usage().limit - charge).unwrap();
    let before = store.device_io.snapshot();
    let mut budget = work(1);
    assert_eq!(
        store
            .begin_owned_quarantine_sweep(100, 1, &mut budget)
            .unwrap_err()
            .code,
        "ARTIFACT_MEMORY"
    );
    assert_eq!(budget.remaining_candidates(), 1);
    assert_eq!(store.device_io.snapshot(), before);
    assert_eq!(parent.usage().used, pressure.bytes());
    drop(pressure);
    let owner = store
        .begin_owned_quarantine_sweep(100, 1, &mut work(1))
        .unwrap();
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn progress_is_pure_after_preflight_refusal_and_root_fencing() {
    let (root, store, parent) = fixture(1);
    let mut owner = store
        .begin_owned_quarantine_sweep(100, 1, &mut work(1))
        .unwrap();
    let initial = owner.progress();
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
    assert_eq!(owner.progress(), initial);
    assert_eq!(store.device_io.snapshot(), before);
    owner.advance(&mut work(1)).unwrap();
    fs::rename(root.path().join("quarantine"), root.path().join("old")).unwrap();
    fs::create_dir(root.path().join("quarantine")).unwrap();
    assert_eq!(
        owner.advance(&mut work(1)).unwrap_err().code,
        "ARTIFACT_NAMESPACE_CHANGED"
    );
    let fenced = owner.progress();
    let before = store.device_io.snapshot();
    for _ in 0..3 {
        assert_eq!(owner.progress(), fenced);
    }
    assert_eq!(
        owner.advance(&mut work(1)).unwrap_err().code,
        "ARTIFACT_SWEEP_FENCED"
    );
    assert_eq!(store.device_io.snapshot(), before);
    assert!(
        root.path()
            .join("old")
            .join(name(1, 100))
            .join("data")
            .is_file()
    );
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn shared_fault_hooks_survive_store_drop_and_resume_error_or_unwind_barriers() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        let (root, store, parent) = fixture(1);
        let mut owner = store
            .begin_owned_quarantine_sweep(100, 1, &mut work(1))
            .unwrap();
        store
            .tree_cleanup_fault
            .arm(TreeCleanupEvent::RootRemoved, 1, action)
            .unwrap();
        let governor = store.device_io.clone();
        drop(store);
        let result = catch_unwind(AssertUnwindSafe(|| owner.advance(&mut work(1000))));
        match action {
            FaultAction::Error => assert_eq!(result.unwrap().unwrap_err().code, "ARTIFACT_IO"),
            FaultAction::Panic => assert!(result.is_err()),
            _ => unreachable!(),
        }
        assert!(!root.path().join("quarantine").join(name(1, 100)).exists());
        let before = governor.snapshot();
        let partial = owner.progress();
        assert!(partial.scan_complete && !partial.complete);
        assert_eq!((partial.report.purged, partial.report.purged_bytes), (0, 0));
        assert_eq!(governor.snapshot(), before);
        let complete = finish(owner.as_mut(), 1);
        assert_eq!(
            (complete.report.purged, complete.report.purged_bytes),
            (1, 5)
        );
        drop(owner);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn late_error_observation_preserves_only_the_completed_prefix_without_double_counting() {
    let (_root, store, parent) = fixture(2);
    let mut owner = store
        .begin_owned_quarantine_sweep(100, 2, &mut work(1))
        .unwrap();
    store
        .tree_cleanup_fault
        .arm(TreeCleanupEvent::RootRemoved, 2, FaultAction::Error)
        .unwrap();
    assert_eq!(
        owner.advance(&mut work(1000)).unwrap_err().code,
        "ARTIFACT_IO"
    );
    let partial = owner.progress();
    assert_eq!((partial.report.purged, partial.report.purged_bytes), (1, 5));
    let before = store.device_io.snapshot();
    assert_eq!(owner.progress(), partial);
    assert_eq!(store.device_io.snapshot(), before);
    let complete = finish(owner.as_mut(), 1);
    assert_eq!(
        (complete.report.purged, complete.report.purged_bytes),
        (2, 10)
    );
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn original_captured_account_remains_sealed_after_store_drop() {
    let (root, store, parent) = fixture(1);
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
        .run(|| store.begin_owned_quarantine_sweep(100, 1, &mut work(1)))
        .unwrap();
    scope.run(|| owner.advance(&mut work(1))).unwrap();
    drop(store);
    let receipt = scope.seal().unwrap();
    let before = owner.progress();
    let mut later = work(1000);
    assert_eq!(
        owner.advance(&mut later).unwrap_err().code,
        "IO_OPERATION_SEALED"
    );
    assert_eq!(later.remaining_candidates(), 1000);
    assert_eq!(owner.progress(), before);
    assert_eq!(scope.receipt().unwrap(), receipt);
    assert!(
        root.path()
            .join("quarantine")
            .join(name(1, 100))
            .join("data")
            .is_file()
    );
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn unbound_owned_handle_uses_each_legitimate_window_account_without_refill() {
    let (_root, store, parent) = fixture(1);
    let mut owner = store
        .begin_owned_quarantine_sweep(100, 1, &mut work(1))
        .unwrap();
    let governor = store.device_io.clone();
    drop(store);
    let account_memory = SharedMemoryBudget::new(4096);
    let limits = DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 1,
        maximum_metadata_operations: 1000,
    };
    let first = governor
        .observe_scoped_operation(&account_memory, limits, Deadline::unbounded())
        .unwrap();
    first.run(|| owner.advance(&mut work(1))).unwrap();
    let first_receipt = first.seal().unwrap();
    assert!(first_receipt.metadata_operations > 0);
    let second = governor
        .observe_scoped_operation(&account_memory, limits, Deadline::unbounded())
        .unwrap();
    let completed = second.run(|| Ok(finish(owner.as_mut(), 7))).unwrap();
    assert_eq!(completed.report.purged, 1);
    assert!(second.seal().unwrap().metadata_operations > 0);
    assert_eq!(first.receipt().unwrap(), first_receipt);
    drop(owner);
    assert_eq!(parent.usage().used, 0);
}
