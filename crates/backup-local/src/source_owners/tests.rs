use super::*;
use crate::{BackupLimits, BackupPlan};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug)]
struct Probe(Arc<AtomicUsize>);
impl Drop for Probe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn owner(counter: &Arc<AtomicUsize>) -> SourceOwner {
    Arc::new(Probe(counter.clone()))
}

#[test]
fn missing_parent_and_invalid_owner_limits_fail_without_implicit_budget() {
    let parent = SharedMemoryBudget::new(4096);
    assert!(SourceOwners::new(&parent, 0).is_err());
    assert!(SourceOwners::new(&parent, 65_537).is_err());
    let counter = Arc::new(AtomicUsize::new(0));
    let mut plan = BackupPlan::new(BackupLimits::default()).unwrap();
    assert_eq!(
        plan.retain_source_owner(owner(&counter)).unwrap_err().code,
        "BACKUP_LIMIT"
    );
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn growing_array_admits_overlap_and_keeps_old_pins_when_parent_refuses() {
    let parent = SharedMemoryBudget::new(4096);
    let counter = Arc::new(AtomicUsize::new(0));
    let mut set = SourceOwners::new(&parent, 9).unwrap();
    for _ in 0..8 {
        set.push(owner(&counter)).unwrap();
    }
    let before = set.memory.bytes();
    let pressure = parent
        .reserve(parent.usage().limit - parent.usage().used - size_of::<SourceOwner>())
        .unwrap();
    let rejected = set.push(owner(&counter)).unwrap_err();
    assert_eq!(rejected.code, "MEMORY_BUDGET_EXCEEDED");
    assert!(rejected.retryable);
    assert_eq!(set.owners.len(), 8);
    assert_eq!(set.memory.bytes(), before);
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    drop(pressure);
    set.push(owner(&counter)).unwrap();
    assert_eq!(
        set.memory.bytes(),
        size_of::<SourceOwners>() + set.owners.capacity() * size_of::<SourceOwner>()
    );
    assert_eq!(set.owners.len(), 9);
    assert_eq!(set.push(owner(&counter)).unwrap_err().code, "BACKUP_LIMIT");
    assert_eq!(set.owners.len(), 9);
    drop(set);
    assert_eq!(counter.load(Ordering::SeqCst), 11);
    assert_eq!(parent.usage().used, 0);
    assert!(parent.usage().peak <= parent.usage().limit);
}

#[test]
fn owning_plan_releases_parent_and_all_source_owners_during_unwind() {
    let parent = SharedMemoryBudget::new(4096);
    let counter = Arc::new(AtomicUsize::new(0));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut plan = BackupPlan::new(BackupLimits::default())
            .unwrap()
            .with_source_owner_memory(&parent)
            .unwrap();
        plan.retain_source_owner(owner(&counter)).unwrap();
        assert_eq!(counter.load(Ordering::SeqCst), 0);
        panic!("intentional source owner unwind");
    }));
    assert!(outcome.is_err());
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert_eq!(parent.usage().used, 0);
}

fn plan(
    root: &std::path::Path,
    parent: &SharedMemoryBudget,
    counter: &Arc<AtomicUsize>,
) -> BackupPlan {
    let mut plan = crate::tests::plan(root)
        .with_source_owner_memory(parent)
        .unwrap();
    plan.retain_source_owner(owner(counter)).unwrap();
    plan
}

#[test]
fn actual_publisher_keeps_source_owners_through_validation_and_publication() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let parent = SharedMemoryBudget::new(4096);
    let counter = Arc::new(AtomicUsize::new(0));
    crate::publish(
        plan(root.path(), &parent, &counter),
        &root.path().join("backup"),
        7,
        1,
        |_| {
            assert_eq!(counter.load(Ordering::SeqCst), 0);
            assert!(parent.usage().used > 0);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn actual_publisher_error_releases_owners_without_publishing_marker() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let parent = SharedMemoryBudget::new(4096);
    let counter = Arc::new(AtomicUsize::new(0));
    let controller = crate::FaultController::default();
    controller
        .arm(crate::FaultPoint::FileCopied, 1, crate::FaultAction::Error)
        .unwrap();
    let output = root.path().join("failed");
    assert!(
        crate::publish_with_faults(
            plan(root.path(), &parent, &counter),
            &output,
            7,
            1,
            |_| Ok(()),
            controller.clone()
        )
        .is_err()
    );
    assert!(controller.was_triggered());
    assert!(!output.join(crate::MANIFEST).exists());
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn actual_publisher_validation_unwind_releases_owners_before_marker() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let parent = SharedMemoryBudget::new(4096);
    let counter = Arc::new(AtomicUsize::new(0));
    let output = root.path().join("panic");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = crate::publish(plan(root.path(), &parent, &counter), &output, 7, 1, |_| {
            assert_eq!(counter.load(Ordering::SeqCst), 0);
            panic!("intentional backup validation unwind");
        });
    }));
    assert!(result.is_err());
    assert!(!output.join(crate::MANIFEST).exists());
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert_eq!(parent.usage().used, 0);
}
