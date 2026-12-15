//! Real callbacks observe original tickets and do not substitute physical work.
use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_envelope_crypto::ObjectKind;
use std::sync::{Mutex, atomic::AtomicBool};
use std::time::Duration;

#[test]
fn public_registration_kms_head_account_unwind_and_expiry_preserve_same_key_retry() {
    let _physical = physical();
    for mode in 0..5 {
        let f = Fixture::new(false, None, true);
        f.db.ingest("tenant", "wal-warmup", crate::engine::tests::input())
            .unwrap();
        let head = f.db.commit_seq().unwrap();
        let original = f.db.runtime.test_retention_transaction_memory().unwrap();
        let before = original.usage().used;
        let saved = Arc::new(Mutex::new(None));
        let restore = saved.clone();
        let weak = Arc::downgrade(&f.db);
        let observed = Arc::new(AtomicBool::new(false));
        let once = observed.clone();
        let deadline = Deadline::after(Duration::from_secs(5));
        f.provider.set(move |context, generate| {
            if !generate
                || context[64] != ObjectKind::Wal as u8
                || once.swap(true, Ordering::SeqCst)
            {
                return;
            }
            let db = weak.upgrade().unwrap();
            assert!(db.runtime.test_retention_engine_available());
            assert!(
                db.runtime
                    .test_retention_transaction_memory()
                    .unwrap()
                    .usage()
                    .used
                    > before
            );
            assert!(
                !db.runtime
                    .metrics_snapshot()
                    .unwrap()
                    .storage
                    .prepared_write_pending
            );
            match mode {
                1 => {
                    db.ingest(
                        "independent",
                        "advance-original-parent",
                        crate::engine::tests::input(),
                    )
                    .unwrap();
                }
                2 => {
                    let memory = db.runtime.test_retention_transaction_memory().unwrap();
                    *restore.lock().unwrap() = Some(
                        db.runtime
                            .test_replace_retention_transaction_memory(SharedMemoryBudget::new(
                                memory.usage().limit,
                            ))
                            .unwrap(),
                    );
                }
                3 => panic!("actual public registration KMS unwind"),
                4 => std::thread::sleep(deadline.remaining()),
                _ => {}
            }
        });
        let scope = scope();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            f.db.register_retention_generation(
                "system",
                "same-registration",
                &register(),
                &scope,
                deadline,
            )
        }));
        f.provider.set(|_, _| {});
        if let Some(memory) = saved.lock().unwrap().take() {
            f.db.runtime
                .test_replace_retention_transaction_memory(memory)
                .unwrap();
        }
        assert!(
            observed.load(Ordering::SeqCst),
            "real WAL rotation not reached, mode={mode}"
        );
        assert_eq!(original.usage().used, before, "mode={mode}");
        if mode == 0 {
            let receipt = result.unwrap().unwrap();
            assert_eq!(receipt.view().commit_seq, head + 1);
            drop(receipt);
            f.reopen(head + 1);
        } else {
            if mode == 3 {
                assert!(result.is_err());
            } else {
                let error = result.unwrap().unwrap_err();
                if mode == 4 {
                    assert!(matches!(error, Error::DeadlineExceeded), "{error:?}");
                } else {
                    assert!(
                        !matches!(error, Error::RecoveryRequired { .. }),
                        "{error:?}"
                    );
                }
            }
            let head = head + u64::from(mode == 1);
            assert_eq!(f.db.commit_seq().unwrap(), head);
            f.db.ready().unwrap();
            let receipt =
                f.db.register_retention_generation(
                    "system",
                    "same-registration",
                    &register(),
                    &scope,
                    Deadline::unbounded(),
                )
                .unwrap();
            assert_eq!(
                (receipt.view().generation, receipt.view().commit_seq),
                (1, head + 1)
            );
            drop(receipt);
            f.reopen(head + 1);
        }
    }
}

#[test]
fn public_registration_actual_storage_pressure_and_post_durable_expiry_keep_original_none_ticket() {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    f.db.ingest("tenant", "pressure-warmup", crate::engine::tests::input())
        .unwrap();
    let head = f.db.commit_seq().unwrap();
    let account = f.db.runtime.test_storage_pressure_account().unwrap();
    let before = f.db.runtime.metrics_snapshot().unwrap();
    assert!(before.storage.memtable_rows > 0 && account.usage().used > 0);
    let held = Arc::new(Mutex::new(Some(
        account.reserve(account.available_bytes() - 1).unwrap(),
    )));
    let release = held.clone();
    let weak = Arc::downgrade(&f.db);
    let observed = Arc::new(AtomicBool::new(false));
    let hit = observed.clone();
    f.provider.set(move |context, generate| {
        if generate && context[64] == ObjectKind::Delta as u8 && !hit.swap(true, Ordering::SeqCst) {
            let db = weak.upgrade().unwrap();
            assert!(db.runtime.test_retention_engine_available());
            assert!(
                db.runtime
                    .test_retention_transaction_memory()
                    .unwrap()
                    .usage()
                    .used
                    > 0
            );
            drop(release.lock().unwrap().take());
        }
    });
    let scope = scope();
    let registered =
        f.db.register_retention_generation(
            "system",
            "pressure-registration",
            &register(),
            &scope,
            Deadline::unbounded(),
        )
        .unwrap();
    assert!(observed.load(Ordering::SeqCst));
    assert!(held.lock().unwrap().is_none());
    let after = f.db.runtime.metrics_snapshot().unwrap();
    assert!(after.storage.freezes_total > before.storage.freezes_total);
    assert_eq!(after.transaction_memory.used, 0);
    assert_eq!(registered.view().commit_seq, head + 1);
    f.provider.set(|_, _| {});
    let reached = Arc::new(AtomicBool::new(false));
    let hit = reached.clone();
    let request = RetentionRegisterRequest {
        deadline_ms: 5000,
        ..register()
    };
    let second = crate::engine::initialization::test_retention_registration_durable(
        Box::new(move |deadline| {
            hit.store(true, Ordering::SeqCst);
            std::thread::sleep(deadline.remaining());
            assert!(deadline.check().is_err());
        }),
        || {
            f.db.register_retention_generation(
                "system",
                "durable-expired-registration",
                &request,
                &scope,
                Deadline::unbounded(),
            )
        },
    )
    .unwrap();
    assert!(reached.load(Ordering::SeqCst));
    assert_eq!(
        (second.view().generation, second.view().commit_seq),
        (2, head + 2)
    );
    assert_eq!(
        f.db.runtime
            .test_integration_record(head + 2)
            .unwrap()
            .format_version,
        1
    );
    f.db.ready().unwrap();
    drop((registered, second));
    f.reopen(head + 2);
}
