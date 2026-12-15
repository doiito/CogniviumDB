use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_resource_governor::{
    DeviceIoOperationLimits, DeviceIoOperationReceipt, IoGovernorConfig,
};

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
}
fn entry(first: u64, last: u64, historical_objects: u64) -> Entry {
    Entry {
        serial: 0,
        first,
        last,
        historical_objects,
    }
}
fn register(
    pins: &Arc<HistoryPins>,
    gov: &DeviceIoGovernor,
    e: Entry,
) -> Result<EncryptedWalHistoryLease> {
    pins.register(e, 9, WalIo::unbounded(gov, IoContext::maintenance()))
}

#[test]
fn original_account_exact_and_one_byte_short_refund_without_installing_a_pin() {
    let exact =
        registry_charge() + size_of::<EncryptedWalHistoryLease>() + capacity_charge(1).unwrap();
    for short in [true, false] {
        let memory = WalRecoveryMemory::standalone(exact - usize::from(short));
        let pins = HistoryPins::new(&memory).unwrap();
        let result = register(&pins, &governor(), entry(1, 2, 4));
        if short {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert!(!pins.contains(1));
            assert_eq!(memory.snapshot().memory.used, registry_charge());
        } else {
            let lease = result.unwrap();
            assert_eq!(memory.snapshot().memory.used, exact);
            drop(lease);
            assert_eq!(memory.snapshot().memory.used, registry_charge());
        }
        drop(pins);
        assert_eq!(memory.snapshot().memory.used, 0);
    }
}

#[test]
fn growth_admits_old_and_new_capacity_together_and_rejection_keeps_original_range() {
    let exact = registry_charge()
        + 2 * size_of::<EncryptedWalHistoryLease>()
        + capacity_charge(1).unwrap()
        + capacity_charge(2).unwrap();
    for short in [true, false] {
        let memory = WalRecoveryMemory::standalone(exact - usize::from(short));
        let pins = HistoryPins::new(&memory).unwrap();
        let gov = governor();
        let first = register(&pins, &gov, entry(1, 2, 4)).unwrap();
        let before = memory.snapshot().memory.used;
        let second = register(&pins, &gov, entry(5, 6, 2));
        if short {
            assert_eq!(second.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert!(pins.contains(1));
            assert!(!pins.contains(5));
            assert_eq!(memory.snapshot().memory.used, before);
        } else {
            let second = second.unwrap();
            assert_eq!(memory.snapshot().memory.peak, exact);
            assert!(pins.contains(5));
            assert_eq!(pins.historical_objects().unwrap(), 4);
            drop(first);
            assert_eq!(pins.historical_objects().unwrap(), 2);
            drop(second);
            drop(pins);
            assert_eq!(memory.snapshot().memory.used, 0);
            continue;
        }
        drop(first);
        drop(pins);
        assert_eq!(memory.snapshot().memory.used, 0);
    }
}

#[test]
fn ordered_intervals_keep_holes_and_out_of_order_release_exact() {
    let memory = WalRecoveryMemory::standalone(1024 * 1024);
    let pins = HistoryPins::new(&memory).unwrap();
    let gov = governor();
    let a = register(&pins, &gov, entry(1, 3, 6)).unwrap();
    let b = register(&pins, &gov, entry(2, 5, 4)).unwrap();
    let c = register(&pins, &gov, entry(10, 12, 2)).unwrap();
    for id in [1, 2, 3, 4, 5, 10, 11, 12] {
        assert!(pins.contains(id));
    }
    for id in [0, 6, 9, 13, u64::MAX] {
        assert!(!pins.contains(id));
    }
    drop(b);
    assert!(!pins.contains(4));
    assert!(pins.contains(3));
    assert_eq!(pins.historical_objects().unwrap(), 6);
    drop(a);
    assert_eq!(pins.historical_objects().unwrap(), 2);
    drop(c);
    assert!(!pins.contains(10));
    assert_eq!(memory.snapshot().memory.used, registry_charge());
    drop(pins);
    assert_eq!(memory.snapshot().memory.used, 0);
}

#[test]
fn regression_and_serial_exhaustion_do_not_replace_original_owners() {
    let memory = WalRecoveryMemory::standalone(1024 * 1024);
    let pins = HistoryPins::new(&memory).unwrap();
    let gov = governor();
    let old = register(&pins, &gov, entry(5, 10, 4)).unwrap();
    let before = memory.snapshot().memory.used;
    for invalid in [
        entry(0, 10, 4),
        entry(4, 11, 4),
        entry(6, 9, 4),
        entry(6, 11, 6),
    ] {
        assert_eq!(
            register(&pins, &gov, invalid).unwrap_err().code,
            "WAL_CORRUPT"
        );
        assert_eq!(memory.snapshot().memory.used, before);
        assert!(pins.contains(5));
    }
    pins.entries.lock().unwrap().next_serial = u64::MAX;
    assert!(register(&pins, &gov, entry(6, 11, 2)).is_err());
    assert_eq!(memory.snapshot().memory.used, before);
    drop(old);
    drop(pins);
    assert_eq!(memory.snapshot().memory.used, 0);
}

#[test]
fn poison_preserves_deletion_protection_and_refuses_dependency_readiness() {
    let memory = WalRecoveryMemory::standalone(1024 * 1024);
    let pins = HistoryPins::new(&memory).unwrap();
    let lease = register(&pins, &governor(), entry(1, 2, 4)).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = pins.entries.lock().unwrap();
        panic!("actual snapshot registry poison");
    }));
    assert!(result.is_err());
    assert!(pins.contains(u64::MAX));
    assert_eq!(
        pins.historical_objects().unwrap_err().code,
        "WAL_SNAPSHOT_LEASE_POISONED"
    );
    assert_eq!(
        register(&pins, &governor(), entry(3, 4, 2))
            .unwrap_err()
            .code,
        "WAL_SNAPSHOT_LEASE_POISONED"
    );
    drop(lease);
    assert!(pins.contains(1));
    assert!(memory.snapshot().memory.used > registry_charge());
    drop(pins);
    assert_eq!(memory.snapshot().memory.used, 0);
}

#[test]
fn expired_and_foreign_original_accounts_admit_no_registry_work() {
    let memory = WalRecoveryMemory::standalone(1024 * 1024);
    let pins = HistoryPins::new(&memory).unwrap();
    let gov = governor();
    let error = pins
        .register(
            entry(1, 2, 4),
            9,
            WalIo::until(
                &gov,
                IoContext::maintenance(),
                Deadline::after(std::time::Duration::ZERO),
            ),
        )
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    let parent = SharedMemoryBudget::new(4096);
    let foreign = governor();
    let scope = foreign
        .observe_scoped_operation(
            &parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(
        scope
            .run(|| register(&pins, &gov, entry(1, 2, 4)))
            .unwrap_err()
            .code,
        "IO_OPERATION_DOMAIN"
    );
    assert_eq!(
        scope.receipt().unwrap(),
        DeviceIoOperationReceipt::default()
    );
    assert_eq!(memory.snapshot().memory.used, registry_charge());
    assert!(!pins.contains(1));
    drop(scope);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn readonly_original_account_keeps_zero_io_and_its_original_permissions() {
    let memory = WalRecoveryMemory::standalone(1024 * 1024);
    let pins = HistoryPins::new(&memory).unwrap();
    let gov = governor();
    let parent = SharedMemoryBudget::new(4096);
    let scope = gov
        .observe_scoped_read_operation(
            &parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let lease = scope.run(|| register(&pins, &gov, entry(1, 2, 4))).unwrap();
    scope
        .run(|| {
            assert_eq!(
                gov.capture_required_write_operation().unwrap_err().code,
                "IO_OPERATION_READ_ONLY"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        scope.receipt().unwrap(),
        DeviceIoOperationReceipt::default()
    );
    drop(lease);
    drop(scope);
    assert_eq!(parent.usage().used, 0);
}
