//! Actual original WAL, accounts and OS root guard through an exclusive task.
use super::super::wal_owner::WalOwnerSlot;
use super::*;
use crate::engine::initialization::DatabaseLock;
use crate::engine::test_tempdir as tempfile;
use std::path::Path;

#[path = "wal_owner/retention_switch.rs"]
mod retention_switch;

#[cfg(unix)]
#[path = "wal_owner/root_upgrade.rs"]
mod root_upgrade;

#[cfg(unix)]
#[test]
fn writable_wal_slot_refuses_shared_root_without_key_io_or_durable_mutation() {
    let (root, io, provider, wal, lock) = unowned();
    drop(lock);
    let mut shared = DatabaseLock::acquire_with_mode(
        root.path(),
        &io,
        IoContext::commit_recovery(),
        crate::engine::initialization::DatabaseLockMode::ExistingReadOnly,
    )
    .unwrap();
    let catalog = SharedMemoryBudget::new(4096);
    let before_io = io.snapshot().unwrap();
    let generates = provider.generates.load(Ordering::SeqCst);
    let decrypts = provider.decrypts.load(Ordering::SeqCst);
    let names = ["LOCK", "FORMAT", "DATABASE_ID", "wal/MANIFEST.head"];
    let before = names.map(|name| std::fs::read(root.path().join(name)).unwrap());
    assert!(matches!(
        WalOwnerSlot::new(wal, &catalog, &mut shared),
        Err(Error::CodedConflict { ref code, .. }) if code == "DATABASE_ROOT_EXCLUSIVE_REQUIRED"
    ));
    assert_eq!(catalog.usage().used, 0);
    assert_eq!(io.snapshot().unwrap(), before_io);
    assert_eq!(provider.generates.load(Ordering::SeqCst), generates);
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
    assert_eq!(
        names.map(|name| std::fs::read(root.path().join(name)).unwrap()),
        before
    );
}

#[test]
fn bounded_waiter_expires_without_touching_original_wal_or_canceling_its_owner() {
    let f = Fixture::new();
    let io = format!("{:?}", f.io.snapshot());
    let before = f.work.usage().used;
    let task = f.slot.reserve(0, &f.work).unwrap();
    let held = f.work.usage().used;
    let deadline = cognivium_common::Deadline::after(std::time::Duration::from_millis(50));
    assert!(matches!(
        f.slot.waiter().unwrap().unwrap().wait_until(deadline),
        Err(Error::DeadlineExceeded)
    ));
    assert!(deadline.check().is_err());
    assert_eq!(f.slot.waiting_for_test(), 0);
    assert_eq!(f.slot.head(), 0);
    assert!(!f.slot.is_fenced());
    assert!(matches!(f.slot.access(), Err(Error::Backpressure { .. })));
    assert_eq!(f.work.usage().used, held);
    assert_eq!(format!("{:?}", f.io.snapshot()), io);
    drop(task);
    assert_eq!(f.work.usage().used, before);
    assert_eq!(f.slot.access().unwrap().head(), 0);
}

#[test]
fn bounded_waiter_wakes_on_original_cancel_and_unconsumed_durable_fence() {
    for durable in [false, true] {
        let f = Fixture::new();
        let before = f.work.usage().used;
        let mut task = f.slot.reserve(0, &f.work).unwrap();
        if durable {
            task.run(|wal| {
                wal.append_without_rotation(b"bounded-waiter-owned-WAL")
                    .map(|_| ())
                    .map_err(crate::wal::map_error)
            })
            .unwrap();
        }
        let waiter = f.slot.waiter().unwrap().unwrap();
        let result = std::thread::scope(|scope| {
            // Drop this owner before scope joins on any observer unwind.
            let task = task;
            let waiting = scope.spawn(move || {
                waiter.wait_until(cognivium_common::Deadline::after(
                    std::time::Duration::from_secs(10),
                ))
            });
            let end = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while f.slot.waiting_for_test() != 1 {
                assert!(std::time::Instant::now() < end);
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            drop(task);
            waiting.join().unwrap()
        });
        if durable {
            assert!(matches!(result, Err(Error::RecoveryRequired { .. })));
            assert!(f.slot.is_fenced());
            assert_eq!(f.slot.head(), 1);
        } else {
            result.unwrap();
            assert!(!f.slot.is_fenced());
            assert_eq!(f.slot.access().unwrap().head(), 0);
        }
        assert_eq!(f.slot.waiting_for_test(), 0);
        assert_eq!(f.work.usage().used, before);
    }
}

struct Root(Option<tempfile::TempDir>);
impl Root {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_test_failure_root={:?}",
                self.0.take().unwrap().keep()
            );
        }
    }
}

struct Fixture {
    slot: WalOwnerSlot,
    lock: DatabaseLock,
    io: DeviceIoGovernor,
    provider: Arc<FakeProvider>,
    catalog: SharedMemoryBudget,
    work: SharedMemoryBudget,
    root: Root,
}

fn unowned() -> (
    Root,
    DeviceIoGovernor,
    Arc<FakeProvider>,
    EncryptedWalRuntime,
    DatabaseLock,
) {
    let root = Root::new();
    let io = governor();
    let provider = Arc::new(FakeProvider::default());
    let EncryptedBootstrap {
        _lock: lock,
        wal,
        storage,
        artifact_store,
    } = EncryptedBootstrap::open_empty(
        root.path(),
        resources(io.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    drop(storage);
    drop(artifact_store);
    (root, io, provider, wal, lock)
}

impl Fixture {
    fn new() -> Self {
        let (root, io, provider, wal, mut lock) = unowned();
        let catalog = SharedMemoryBudget::new(16 * 1024 * 1024);
        let slot = WalOwnerSlot::new(wal, &catalog, &mut lock).unwrap();
        Self {
            slot,
            lock,
            io,
            provider,
            catalog,
            work: SharedMemoryBudget::new(1024 * 1024),
            root,
        }
    }
}

#[test]
fn reserved_task_refuses_second_writer_and_refunds_original_parent_on_cancel() {
    let f = Fixture::new();
    let before = f.work.usage().used;
    let io = format!("{:?}", f.io.snapshot());
    let task = f.slot.reserve(0, &f.work).unwrap();
    assert!(f.work.usage().used > before);
    assert!(matches!(f.slot.access(), Err(Error::Backpressure { .. })));
    assert!(matches!(
        f.slot.reserve(0, &f.work),
        Err(Error::Backpressure { .. })
    ));
    f.slot.require_readable().unwrap();
    assert_eq!(f.slot.head(), 0);
    assert_eq!(format!("{:?}", f.io.snapshot()), io);
    drop(task);
    assert_eq!(f.work.usage().used, before);
    assert_eq!(f.slot.access().unwrap().head(), 0);
    assert!(!f.slot.is_fenced());
}

#[test]
fn actual_durable_result_is_private_rejects_foreign_slot_and_publishes_once() {
    let f = Fixture::new();
    let foreign = Fixture::new();
    let mut task = f.slot.reserve(0, &f.work).unwrap();
    task.run(|wal| {
        wal.append_without_rotation(b"owned-WAL-payload")
            .map(|_| ())
            .map_err(crate::wal::map_error)
    })
    .unwrap();
    assert_eq!(f.slot.head(), 0);
    f.slot.require_readable().unwrap();
    assert!(matches!(f.slot.access(), Err(Error::Backpressure { .. })));
    let mut applied = 0;
    assert!(matches!(
        task.complete(&foreign.slot, |_| {
            applied += 1;
            Ok(())
        }),
        Err(Error::RecoveryRequired { .. })
    ));
    assert_eq!(applied, 0);
    assert_eq!(foreign.slot.head(), 0);
    assert!(!foreign.slot.is_fenced());
    task.complete(&f.slot, |wal| {
        assert_eq!(wal.head(), 1);
        applied += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(f.slot.head(), 1);
    assert_eq!(f.slot.access().unwrap().head(), 1);
    assert!(
        task.complete(&f.slot, |_| {
            applied += 1;
            Ok(())
        })
        .is_err()
    );
    assert_eq!(applied, 1);
    assert!(!f.slot.is_fenced());
    drop(task);
    assert_eq!(f.work.usage().used, 0);
}

#[test]
fn running_unwind_and_unconsumed_durable_result_require_authenticated_reopen() {
    for unwind in [true, false] {
        let f = Fixture::new();
        let mut task = f.slot.reserve(0, &f.work).unwrap();
        if unwind {
            let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                task.run(|_| panic!("physical operation unwinds"))
            }));
            assert!(failed.is_err());
        } else {
            task.run(|wal| {
                wal.append_without_rotation(b"unconsumed")
                    .map(|_| ())
                    .map_err(crate::wal::map_error)
            })
            .unwrap();
        }
        drop(task);
        assert!(f.slot.is_fenced());
        assert!(matches!(
            f.slot.require_readable(),
            Err(Error::RecoveryRequired { .. })
        ));
        assert!(matches!(
            f.slot.access(),
            Err(Error::RecoveryRequired { .. })
        ));
        assert_eq!(f.slot.head(), if unwind { 0 } else { 1 });
        assert_eq!(f.work.usage().used, 0);
    }
}

#[test]
fn original_catalog_and_task_parent_pressure_refuse_without_provider_or_io() {
    let (root, io, provider, wal, mut lock) = unowned();
    let before_io = format!("{:?}", io.snapshot());
    let generates = provider.generates.load(Ordering::SeqCst);
    let decrypts = provider.decrypts.load(Ordering::SeqCst);
    let empty = SharedMemoryBudget::new(0);
    assert!(matches!(
        WalOwnerSlot::new(wal, &empty, &mut lock),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(empty.usage().used, 0);
    assert_eq!(format!("{:?}", io.snapshot()), before_io);
    assert_eq!(provider.generates.load(Ordering::SeqCst), generates);
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
    drop(lock);
    drop(root);

    let f = Fixture::new();
    let io = format!("{:?}", f.io.snapshot());
    let generates = f.provider.generates.load(Ordering::SeqCst);
    let full = f.work.reserve(f.work.usage().limit).unwrap();
    assert!(matches!(
        f.slot.reserve(0, &f.work),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(f.work.usage().used, f.work.usage().limit);
    assert_eq!(format!("{:?}", f.io.snapshot()), io);
    assert_eq!(f.provider.generates.load(Ordering::SeqCst), generates);
    assert!(!f.slot.is_fenced());
    drop(full);
    drop(f.slot.reserve(0, &f.work).unwrap());
    assert_eq!(f.work.usage().used, 0);
}

#[test]
fn known_pre_append_refusal_keeps_original_head_and_can_retry() {
    let f = Fixture::new();
    let mut task = f.slot.reserve(0, &f.work).unwrap();
    assert!(matches!(
        task.run(|_| Err(Error::DeadlineExceeded)),
        Err(Error::DeadlineExceeded)
    ));
    drop(task);
    assert_eq!(f.slot.head(), 0);
    assert!(!f.slot.is_fenced());
    let mut retry = f.slot.reserve(0, &f.work).unwrap();
    retry
        .run(|wal| {
            wal.append_without_rotation(b"same-parent-retry")
                .map(|_| ())
                .map_err(crate::wal::map_error)
        })
        .unwrap();
    retry.complete(&f.slot, |_| Ok(())).unwrap();
    assert_eq!(f.slot.head(), 1);
}

#[test]
fn task_keeps_actual_root_lock_after_root_owner_drop_and_refunds_all_fees() {
    let Fixture {
        slot,
        lock,
        io,
        provider: _,
        catalog,
        work,
        root,
    } = Fixture::new();
    let task = slot.reserve(0, &work).unwrap();
    drop(slot);
    drop(lock);
    assert!(DatabaseLock::acquire(root.path(), &io, IoContext::commit_recovery()).is_err());
    assert!(catalog.usage().used > 0);
    drop(task);
    assert_eq!(catalog.usage().used, 0);
    assert_eq!(work.usage().used, 0);
    drop(DatabaseLock::acquire(root.path(), &io, IoContext::commit_recovery()).unwrap());
}
