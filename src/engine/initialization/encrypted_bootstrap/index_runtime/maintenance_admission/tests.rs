use super::*;

#[test]
fn original_catalog_refusal_leaves_no_thread_registration_or_read_lease() {
    let memory =
        SharedMemoryBudget::new(size_of::<MaintenanceAdmission>() + BACKUP_THREAD_BYTES - 1);
    let admission = MaintenanceAdmission::new(&memory).unwrap();
    let baseline = memory.usage().used;
    let error = admission.try_backup().err().unwrap();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "MEMORY_BUDGET_EXCEEDED")
    );
    assert_eq!(memory.usage().used, baseline);
    admission.reject_checkpoint_reentry().unwrap();
    drop(admission.try_write().unwrap_or_else(|error| {
        drop(error);
        panic!("refused backup retained the read lease");
    }));
    drop(admission);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn nested_backup_non_lifo_release_refunds_last_owner_and_keeps_database_scope() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let first = MaintenanceAdmission::new(&memory).unwrap();
    let other = MaintenanceAdmission::new(&memory).unwrap();
    let baseline = memory.usage().used;
    let (outer, poison) = first.try_backup().unwrap();
    assert!(!poison);
    let (inner, poison) = first.try_backup().unwrap();
    assert!(!poison);
    assert_eq!(memory.usage().used, baseline + BACKUP_THREAD_BYTES);
    assert!(first.reject_checkpoint_reentry().is_err());
    other.reject_checkpoint_reentry().unwrap();
    let writer = other.try_write().ok().unwrap();
    assert!(other.reject_checkpoint_reentry().is_err());
    drop(writer);
    other.reject_checkpoint_reentry().unwrap();
    drop(outer);
    assert!(first.reject_checkpoint_reentry().is_err());
    assert!(matches!(first.try_write(), Err(TryLockError::WouldBlock)));
    assert_eq!(memory.usage().used, baseline + BACKUP_THREAD_BYTES);
    drop(inner);
    first.reject_checkpoint_reentry().unwrap();
    assert_eq!(memory.usage().used, baseline);
    drop(first.try_write().ok().unwrap());
    drop(first);
    drop(other);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn write_unwind_releases_thread_registration_without_clearing_physical_health_poison() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let admission = MaintenanceAdmission::new(&memory).unwrap();
    let baseline = memory.usage().used;
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _writer = admission.try_write().ok().unwrap();
        assert!(admission.reject_checkpoint_reentry().is_err());
        panic!("expected maintenance-owner unwind");
    }));
    assert!(panic.is_err());
    admission.reject_checkpoint_reentry().unwrap();
    let (reader, poisoned) = admission.try_backup().unwrap();
    assert!(poisoned && admission.gate.is_poisoned());
    drop(reader);
    assert!(admission.gate.is_poisoned());
    assert_eq!(memory.usage().used, baseline);
    let writer = match admission.try_write() {
        Err(TryLockError::Poisoned(error)) => error.into_inner(),
        _ => panic!("write poison was not preserved for physical-owner validation"),
    };
    assert!(admission.reject_checkpoint_reentry().is_err());
    admission.clear_poison();
    drop(writer);
    admission.reject_checkpoint_reentry().unwrap();
    drop(admission.try_write().ok().unwrap());
    drop(admission);
    assert_eq!(memory.usage().used, 0);
}
