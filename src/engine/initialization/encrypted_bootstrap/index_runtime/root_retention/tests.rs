use super::*;
use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};

pub(in crate::engine::initialization::encrypted_bootstrap::index_runtime) mod fixture;
use fixture::Fixture;

fn physical() -> crate::engine::test_native_admission::PhysicalPermit {
    crate::engine::test_native_admission::physical_permit()
}

#[test]
fn missing_visible_and_foreign_root_proofs_refuse_before_original_wal_reservation() {
    let _physical = physical();
    for legacy in [true, false] {
        let f = Fixture::new(legacy);
        let before = (f.io.snapshot().unwrap(), f.keys());
        assert!(
            matches!(f.runtime.bind_retention_root(None, &f.record, Deadline::unbounded()),
            Err(Error::CodedConflict { code, .. }) if code == "ENCRYPTED_RETENTION_ROOT_REQUIRED")
        );
        assert_eq!((f.io.snapshot().unwrap(), f.keys()), before);
        assert_eq!(f.runtime.heads().unwrap(), (1, 1, 1));
    }
    let f = Fixture::new(true);
    let foreign = Fixture::new(true);
    let fence = foreign.fence();
    let before = (f.io.snapshot().unwrap(), f.keys());
    assert!(
        f.runtime
            .bind_retention_root(Some(fence), &f.record, Deadline::unbounded())
            .is_err()
    );
    assert_eq!((f.io.snapshot().unwrap(), f.keys()), before);
    assert_eq!(f.runtime.heads().unwrap(), (1, 1, 1));
    assert_eq!(
        fs::read(f.config.data_dir.join("FORMAT")).unwrap(),
        cognivium_common::database_format::ENCRYPTED_ROOT_V2
    );
    let payload = serde_json::to_vec(&f.record).unwrap();
    for catalog in [false, true] {
        let bound = f.bind(Deadline::unbounded());
        let old = {
            let mut inner = f.runtime.lock().unwrap();
            let account = if catalog {
                &mut inner.replayed.backup_catalog_memory
            } else {
                &mut inner.transaction_memory
            };
            let foreign = SharedMemoryBudget::new(account.usage().limit);
            std::mem::replace(account, foreign)
        };
        let result = f.runtime.reserve_retention_root_wal(bound, &payload);
        {
            let mut inner = f.runtime.lock().unwrap();
            if catalog {
                inner.replayed.backup_catalog_memory = old;
            } else {
                inner.transaction_memory = old;
            }
        }
        assert!(
            result.is_err(),
            "equal capacity is not original account identity"
        );
    }
    let bound = f.bind(Deadline::unbounded());
    let wrong_task = {
        let inner = foreign.runtime.lock().unwrap();
        inner
            .replayed
            .wal
            .reserve(1, &inner.transaction_memory)
            .unwrap()
    };
    assert!(bound.into_reserved(wrong_task).is_err());
    assert_eq!(foreign.runtime.heads().unwrap(), (1, 1, 1));
}

#[test]
fn wrong_format_and_none_records_cannot_claim_some_root_authority() {
    let _physical = physical();
    let f = Fixture::new(false);
    for none in [false, true] {
        let mut record = f.record.clone();
        let DurableRecord::Integration(r) = &mut record else {
            unreachable!()
        };
        r.format_version = 1;
        if none {
            let IntegrationOperation::PublishRetentionGeneration { generation } = &mut r.operation
            else {
                unreachable!()
            };
            generation.artifact.as_mut().unwrap().encryption = None;
        }
        let fence = f.fence();
        let before = (f.io.snapshot().unwrap(), f.keys());
        assert!(
            f.runtime
                .bind_retention_root(Some(fence), &record, Deadline::unbounded())
                .is_err()
        );
        assert_eq!((f.io.snapshot().unwrap(), f.keys()), before);
    }
    f.runtime
        .ingest("tenant", "ordinary-none", crate::engine::tests::input())
        .unwrap();
    assert_eq!(f.runtime.heads().unwrap(), (2, 2, 2));
}

#[test]
fn original_root_binding_exact_short_parent_and_cross_thread_unwind_refund() {
    let _physical = physical();
    let ancestor = SharedMemoryBudget::new(128 * 1024 * 1024);
    let f = Fixture::owned(true, ancestor.child(64 * 1024 * 1024));
    let base = f.parent.usage().used;
    let fence = f.fence();
    let before = f.parent.usage().used;
    let bound = f
        .runtime
        .bind_retention_root(Some(fence), &f.record, Deadline::unbounded())
        .unwrap();
    let fee = f.parent.usage().used - before;
    assert!(fee > 0);
    drop(bound);
    assert_eq!(f.parent.usage().used, base);
    for short in [false, true] {
        let fence = f.fence();
        let remaining = fee - usize::from(short);
        let held = f
            .parent
            .reserve(f.parent.available_bytes() - remaining)
            .unwrap();
        let result = f
            .runtime
            .bind_retention_root(Some(fence), &f.record, Deadline::unbounded());
        assert_eq!(result.is_err(), short);
        if !short {
            assert_eq!(f.parent.available_bytes(), 0);
        }
        drop(result);
        drop(held);
        assert_eq!(f.parent.usage().used, base);
    }
    let fence = f.fence();
    let pressure = ancestor
        .reserve(ancestor.available_bytes() - fee + 1)
        .unwrap();
    assert!(
        f.runtime
            .bind_retention_root(Some(fence), &f.record, Deadline::unbounded())
            .is_err()
    );
    drop(pressure);
    assert_eq!(f.parent.usage().used, base);
    let bound = f.bind(Deadline::unbounded());
    assert!(
        std::thread::spawn(move || {
            let _bound = bound;
            panic!("original root binding owner unwind");
        })
        .join()
        .is_err()
    );
    assert_eq!(f.parent.usage().used, base);
    drop(f.bind(Deadline::unbounded()));
    assert_eq!(f.parent.usage().used, base);
}

#[test]
fn later_head_expiry_and_reserved_original_wal_refuse_root_binding() {
    let _physical = physical();
    let f = Fixture::new(true);
    let payload = serde_json::to_vec(&f.record).unwrap();
    let root = f.fence();
    assert!(matches!(
        f.runtime
            .bind_retention_root(Some(root), &f.record, Deadline::after(Duration::ZERO)),
        Err(Error::DeadlineExceeded)
    ));
    let root = f.fence();
    let deadline = Deadline::after(Duration::from_millis(20));
    let bound = f
        .runtime
        .bind_retention_root(Some(root), &f.record, deadline)
        .unwrap();
    std::thread::sleep(deadline.remaining());
    assert!(matches!(
        f.runtime.reserve_retention_root_wal(bound, &payload),
        Err(Error::DeadlineExceeded)
    ));
    let bound = f.bind(Deadline::unbounded());
    let other = {
        let inner = f.runtime.lock().unwrap();
        inner
            .replayed
            .wal
            .reserve(1, &inner.transaction_memory)
            .unwrap()
    };
    assert!(
        f.runtime
            .reserve_retention_root_wal(bound, &payload)
            .is_err()
    );
    drop(other);
    let bound = f.bind(Deadline::unbounded());
    f.runtime
        .ingest("tenant", "advance", crate::engine::tests::input())
        .unwrap();
    assert!(
        f.runtime
            .reserve_retention_root_wal(bound, &payload)
            .is_err()
    );
    assert_eq!(f.runtime.heads().unwrap(), (2, 2, 2));
}

#[test]
fn changed_bound_payload_and_unconsumed_tasks_never_publish_some() {
    let _physical = physical();
    for phase in 0..3 {
        let f = Fixture::new(true);
        let bound = f.bind(Deadline::unbounded());
        let prepared = f.prepare();
        let mut changed = prepared.payload.clone();
        *changed.last_mut().unwrap() ^= 1;
        let before = (f.io.snapshot().unwrap(), f.keys());
        if phase == 0 {
            assert!(
                f.runtime
                    .reserve_retention_root_wal(bound, &changed)
                    .is_err()
            );
        } else {
            let task = f
                .runtime
                .reserve_retention_root_wal(bound, &prepared.payload)
                .unwrap();
            if phase == 1 {
                assert!(task.persist(&changed, None).is_err());
            } else {
                drop(task);
            }
        }
        assert_eq!((f.io.snapshot().unwrap(), f.keys()), before);
        assert_eq!(f.runtime.heads().unwrap(), (1, 1, 1));
        drop(prepared);
        f.runtime
            .ingest("tenant", "still-writable", crate::engine::tests::input())
            .unwrap();
        assert_eq!(f.runtime.heads().unwrap(), (2, 2, 2));
    }
}

#[test]
fn actual_some15_root_task_commits_prepared_storage_and_reopens_original_head() {
    let _physical = physical();
    for legacy in [true, false] {
        let f = Fixture::new(legacy);
        let bound = f.bind(Deadline::unbounded());
        assert_eq!(
            fs::read(f.config.data_dir.join("FORMAT")).unwrap(),
            cognivium_common::database_format::ENCRYPTED_ROOT_V3
        );
        let prepared = f.prepare();
        assert!(
            f.runtime
                .lock()
                .unwrap()
                .replayed
                .storage
                .encrypted_write_ready_head()
                .is_err()
        );
        let task = f
            .runtime
            .reserve_retention_root_wal(bound, &prepared.payload)
            .unwrap();
        let durable = task.persist(&prepared.payload, None).unwrap();
        assert_eq!(f.runtime.heads().unwrap(), (1, 1, 1));
        prepared.apply(&f, durable);
        f.assert_authenticated_reopen();
    }
}

#[test]
fn durable_some15_completes_original_tail_after_deadline_without_rechecking_old_head() {
    let _physical = physical();
    let f = Fixture::new(true);
    let deadline = Deadline::after(Duration::from_secs(5));
    let root = f.fence_at(deadline);
    let bound = f
        .runtime
        .bind_retention_root(Some(root), &f.record, Deadline::unbounded())
        .unwrap();
    let prepared = f.prepare();
    let task = f
        .runtime
        .reserve_retention_root_wal(bound, &prepared.payload)
        .unwrap();
    let durable = task.persist(&prepared.payload, None).unwrap();
    std::thread::sleep(deadline.remaining());
    assert!(deadline.check().is_err());
    prepared.apply(&f, durable);
    f.assert_authenticated_reopen();
}

#[test]
fn unconsumed_or_foreign_durable_some_task_fences_and_authenticates_original_reopen() {
    let _physical = physical();
    for foreign in [false, true] {
        let f = Fixture::new(true);
        let bound = f.bind(Deadline::unbounded());
        let prepared = f.prepare();
        let task = f
            .runtime
            .reserve_retention_root_wal(bound, &prepared.payload)
            .unwrap();
        let durable = task.persist(&prepared.payload, None).unwrap();
        if foreign {
            let other = Fixture::new(false);
            struct UnusedTail<'a>(&'a EncryptedDatabaseRuntime, &'a AtomicBool);
            impl Drop for UnusedTail<'_> {
                fn drop(&mut self) {
                    self.1
                        .store(self.0.inner.try_lock().is_ok(), Ordering::SeqCst);
                }
            }
            let released = AtomicBool::new(false);
            let unused = UnusedTail(&other.runtime, &released);
            let result = other.runtime.complete_retention_root_wal(
                durable,
                move |_, _, _, _, _| -> Result<()> {
                    drop(unused);
                    panic!("foreign final consumer must never run");
                },
            );
            assert!(result.is_err());
            assert!(
                released.load(Ordering::SeqCst),
                "unused original tail was dropped under Engine"
            );
            assert_eq!(other.runtime.heads().unwrap(), (1, 1, 1));
        } else {
            drop(durable);
        }
        drop(prepared);
        assert!(matches!(
            f.runtime
                .ingest("tenant", "fenced", crate::engine::tests::input()),
            Err(Error::RecoveryRequired { .. })
        ));
        f.assert_authenticated_reopen();
    }
}
