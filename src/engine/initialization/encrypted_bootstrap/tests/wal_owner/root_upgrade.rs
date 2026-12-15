//! Actual root/WAL ownership, original accounts and unchanged physical state.
use super::*;
use cognivium_common::Deadline;
use std::{mem::size_of_val, os::fd::AsRawFd, time::Duration};

fn snapshot(f: &Fixture) -> (String, usize, usize, [Vec<u8>; 4]) {
    (
        format!("{:?}", f.io.snapshot()),
        f.provider.generates.load(Ordering::SeqCst),
        f.provider.decrypts.load(Ordering::SeqCst),
        ["LOCK", "FORMAT", "DATABASE_ID", "wal/MANIFEST.head"]
            .map(|name| std::fs::read(f.root.path().join(name)).unwrap()),
    )
}

#[test]
fn original_registration_is_single_cancelable_and_has_no_key_io_or_marker_effect() {
    let f = Fixture::new();
    let before = snapshot(&f);
    let used = f.catalog.usage().used;
    let lease = f
        .slot
        .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
        .unwrap();
    assert_eq!(f.catalog.usage().used - used, size_of_val(&lease) + 128);
    assert_eq!(
        lease.directory().as_raw_fd(),
        f.slot.original_root_directory().as_raw_fd()
    );
    lease.require_current(&f.slot, &f.catalog, 0).unwrap();
    assert!(matches!(
        f.slot.capture_root_upgrade(0, &f.catalog, Deadline::unbounded()),
        Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_ROOT_UPGRADE_BUSY"
    ));
    assert_eq!(snapshot(&f), before);
    assert_eq!(f.slot.head(), 0);
    assert!(!f.slot.is_fenced());
    drop(lease);
    assert_eq!(f.catalog.usage().used, used);
    drop(
        f.slot
            .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
            .unwrap(),
    );
    assert_eq!(f.catalog.usage().used, used);
}

#[test]
fn exact_original_fee_passes_and_one_byte_short_refuses_without_registration() {
    let f = Fixture::new();
    let before = snapshot(&f);
    let used = f.catalog.usage().used;
    let lease = f
        .slot
        .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
        .unwrap();
    let fee = size_of_val(&lease) + 128;
    assert_eq!(f.catalog.usage().used, used + fee);
    drop(lease);
    for available in [fee - 1, fee] {
        let pressure = f
            .catalog
            .reserve(f.catalog.usage().limit - used - available)
            .unwrap();
        let result = f
            .slot
            .capture_root_upgrade(0, &f.catalog, Deadline::unbounded());
        if available == fee {
            let lease = result.unwrap();
            assert_eq!(f.catalog.usage().used, f.catalog.usage().limit);
            lease.require_current(&f.slot, &f.catalog, 0).unwrap();
            drop(lease);
        } else {
            assert!(
                matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED")
            );
        }
        drop(pressure);
        assert_eq!(f.catalog.usage().used, used);
    }
    assert_eq!(snapshot(&f), before);
    drop(
        f.slot
            .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
            .unwrap(),
    );
}

#[test]
fn ancestor_pressure_and_foreign_equal_capacity_account_never_create_authority() {
    let ancestor = SharedMemoryBudget::new(4 * 1024 * 1024);
    let catalog = ancestor.child(1024 * 1024);
    let (root, io, provider, wal, mut lock) = unowned();
    let slot = WalOwnerSlot::new(wal, &catalog, &mut lock).unwrap();
    let f = Fixture {
        slot,
        lock,
        io,
        provider,
        catalog,
        work: SharedMemoryBudget::new(1024 * 1024),
        root,
    };
    let before = snapshot(&f);
    let used = f.catalog.usage().used;
    let pressure = ancestor.reserve(ancestor.available_bytes()).unwrap();
    assert!(matches!(
        f.slot.capture_root_upgrade(0, &f.catalog, Deadline::unbounded()),
        Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"
    ));
    assert_eq!(f.catalog.usage().used, used);
    drop(pressure);
    let foreign = SharedMemoryBudget::new(f.catalog.usage().limit);
    assert!(matches!(
        f.slot.capture_root_upgrade(0, &foreign, Deadline::unbounded()),
        Err(Error::CodedConflict { ref code, .. }) if code == "ENCRYPTED_ROOT_UPGRADE_ACCOUNT"
    ));
    assert_eq!(foreign.usage().used, 0);
    let lease = f
        .slot
        .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
        .unwrap();
    assert!(
        matches!(lease.require_current(&f.slot, &foreign, 0), Err(Error::CodedConflict { ref code, .. }) if code == "ENCRYPTED_ROOT_UPGRADE_ACCOUNT")
    );
    drop(lease);
    assert_eq!(f.catalog.usage().used, used);
    assert_eq!(snapshot(&f), before);
}

#[test]
fn actual_foreign_owner_head_and_expiry_refuse_without_losing_registration() {
    let f = Fixture::new();
    let foreign = Fixture::new();
    let before = snapshot(&f);
    let used = f.catalog.usage().used;
    assert!(
        matches!(f.slot.capture_root_upgrade(1, &f.catalog, Deadline::unbounded()), Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_ROOT_UPGRADE_STALE")
    );
    assert!(matches!(
        f.slot
            .capture_root_upgrade(0, &f.catalog, Deadline::after(Duration::ZERO)),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(f.catalog.usage().used, used);
    let lease = f
        .slot
        .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
        .unwrap();
    assert!(
        matches!(lease.require_current(&foreign.slot, &f.catalog, 0), Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_ROOT_UPGRADE_STALE")
    );
    assert!(
        matches!(lease.require_current(&f.slot, &f.catalog, 1), Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_ROOT_UPGRADE_STALE")
    );
    lease.require_current(&f.slot, &f.catalog, 0).unwrap();
    drop(lease);
    let endpoint = Deadline::after(Duration::from_secs(1));
    let lease = f
        .slot
        .capture_root_upgrade(0, &f.catalog, endpoint)
        .unwrap();
    std::thread::sleep(endpoint.remaining());
    assert!(matches!(
        lease.require_current(&f.slot, &f.catalog, 0),
        Err(Error::DeadlineExceeded)
    ));
    drop(lease);
    assert_eq!(f.catalog.usage().used, used);
    assert_eq!(snapshot(&f), before);
    drop(
        f.slot
            .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
            .unwrap(),
    );
}

#[test]
fn original_wal_busy_and_durable_fence_cannot_capture_or_validate_upgrade() {
    for durable in [false, true] {
        let f = Fixture::new();
        let used = f.catalog.usage().used;
        let lease = f
            .slot
            .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
            .unwrap();
        let mut task = f.slot.reserve(0, &f.work).unwrap();
        assert!(
            matches!(lease.require_current(&f.slot, &f.catalog, 0), Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_WAL_OWNER_BUSY")
        );
        drop(lease);
        assert_eq!(f.catalog.usage().used, used);
        assert!(
            matches!(f.slot.capture_root_upgrade(0, &f.catalog, Deadline::unbounded()), Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_WAL_OWNER_BUSY")
        );
        if durable {
            task.run(|wal| {
                wal.append_without_rotation(b"original-unconsumed-upgrade-peer")
                    .map(|_| ())
                    .map_err(crate::wal::map_error)
            })
            .unwrap();
        }
        drop(task);
        if durable {
            assert!(matches!(
                f.slot
                    .capture_root_upgrade(1, &f.catalog, Deadline::unbounded()),
                Err(Error::RecoveryRequired { .. })
            ));
        } else {
            drop(
                f.slot
                    .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
                    .unwrap(),
            );
        }
        assert_eq!(f.catalog.usage().used, used);
    }
}

#[test]
fn simultaneous_original_captures_have_one_winner_and_unwind_refunds_registration() {
    let f = Fixture::new();
    let before = snapshot(&f);
    let used = f.catalog.usage().used;
    let start = std::sync::Barrier::new(3);
    let captures = std::thread::scope(|scope| {
        let a = scope.spawn(|| {
            start.wait();
            f.slot
                .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
        });
        let b = scope.spawn(|| {
            start.wait();
            f.slot
                .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
        });
        start.wait();
        [a.join().unwrap(), b.join().unwrap()]
    });
    assert_eq!(captures.iter().filter(|r| r.is_ok()).count(), 1);
    for refused in captures.iter().filter_map(|r| r.as_ref().err()) {
        assert!(matches!(refused, Error::Backpressure { code, .. }
            if code == "ENCRYPTED_ROOT_UPGRADE_BUSY" || code == "ENCRYPTED_WAL_OWNER_BUSY"));
    }
    assert!(f.catalog.usage().used > used);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _captures = captures;
            panic!("actual root registration owner unwind");
        }))
        .is_err()
    );
    assert_eq!(f.catalog.usage().used, used);
    assert_eq!(snapshot(&f), before);
    drop(
        f.slot
            .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
            .unwrap(),
    );
}

#[test]
fn ordinary_write_progresses_while_upgrade_is_owned_and_makes_old_ticket_stale() {
    let f = Fixture::new();
    let lease = f
        .slot
        .capture_root_upgrade(0, &f.catalog, Deadline::unbounded())
        .unwrap();
    let mut task = f.slot.reserve(0, &f.work).unwrap();
    task.run(|wal| {
        wal.append_without_rotation(b"ordinary-write-during-root-upgrade")
            .map(|_| ())
            .map_err(crate::wal::map_error)
    })
    .unwrap();
    task.complete(&f.slot, |_| Ok(())).unwrap();
    assert_eq!(f.slot.head(), 1);
    assert!(
        matches!(lease.require_current(&f.slot, &f.catalog, 0), Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_ROOT_UPGRADE_STALE")
    );
    assert!(
        matches!(f.slot.capture_root_upgrade(1, &f.catalog, Deadline::unbounded()), Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_ROOT_UPGRADE_BUSY")
    );
    drop(lease);
    let fresh = f
        .slot
        .capture_root_upgrade(1, &f.catalog, Deadline::unbounded())
        .unwrap();
    fresh.require_current(&f.slot, &f.catalog, 1).unwrap();
}

#[test]
fn moved_lease_preserves_actual_root_and_original_fees_until_cross_thread_unwind() {
    let Fixture {
        slot,
        lock,
        io,
        provider: _,
        catalog,
        work,
        root,
    } = Fixture::new();
    let lease = slot
        .capture_root_upgrade(0, &catalog, Deadline::unbounded())
        .unwrap();
    drop(slot);
    drop(lock);
    let (release, wait) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _lease = lease;
            wait.recv().unwrap();
            panic!("original root upgrade lease unwind");
        }))
    });
    assert!(catalog.usage().used > 0);
    assert!(DatabaseLock::acquire(root.path(), &io, IoContext::commit_recovery()).is_err());
    release.send(()).unwrap();
    assert!(worker.join().unwrap().is_err());
    assert_eq!(catalog.usage().used, 0);
    assert_eq!(work.usage().used, 0);
    drop(DatabaseLock::acquire(root.path(), &io, IoContext::commit_recovery()).unwrap());
}
