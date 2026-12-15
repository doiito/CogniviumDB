//! Original Root accounts and actual KMS callbacks, without a replacement clock.
use super::*;
use std::sync::{Mutex, atomic::AtomicUsize};

#[test]
fn actual_active_wal_kms_reentry_releases_engine_and_storage_and_refuses_a_second_delta_owner() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed_with_wal(true, 0, None, None, Some(1024));
    let (db, _, _) = public(&f);
    // Authenticated reopen owns a fresh empty current writer. Fill that actual
    // writer before arming the next append's original rotation/KMS boundary.
    assert_eq!(
        db.ingest(
            "kms-seed",
            "fill-original-current",
            crate::engine::tests::input()
        )
        .unwrap()
        .commit_seq,
        4
    );
    let generates = Arc::new(AtomicUsize::new(0));
    let decrypts = Arc::new(AtomicUsize::new(0));
    let attempted = Arc::new(AtomicBool::new(false));
    let weak = Arc::downgrade(&db);
    let observed_generate = generates.clone();
    let observed_decrypt = decrypts.clone();
    let observed_attempt = attempted.clone();
    f.provider.set(move |context, generate| {
        if context[64] != ObjectKind::Wal as u8 { return; }
        let db = weak.upgrade().unwrap();
        assert_eq!(db.active_retention_window_for_test(), (true, true));
        let metrics = db.metrics().unwrap();
        assert!(metrics.ready && !metrics.storage.prepared_write_pending);
        if generate { observed_generate.fetch_add(1, Ordering::SeqCst); }
        else { observed_decrypt.fetch_add(1, Ordering::SeqCst); }
        if !observed_attempt.swap(true, Ordering::SeqCst) {
            let error = db.ingest("independent", "must-not-steal-original-delta", crate::engine::tests::input()).unwrap_err();
            assert!(matches!(error, Error::Backpressure {ref code, ..} if code == "RETENTION_COMMIT_BUSY"), "{error:?}");
            assert_eq!(db.commit_seq().unwrap(), 4);
        }
    });
    let case = db.active_business_case_for_test(0);
    assert_eq!(case(&db, "actual-wal-kms-active").unwrap(), (5, false));
    assert!(
        generates.load(Ordering::SeqCst) > 0 && decrypts.load(Ordering::SeqCst) > 0,
        "actual WAL phases generate={} decrypt={}",
        generates.load(Ordering::SeqCst),
        decrypts.load(Ordering::SeqCst)
    );
    assert!(attempted.load(Ordering::SeqCst));
    db.ready().unwrap();
    assert_eq!(db.metrics().unwrap().transaction_memory.used, 0);
    assert_eq!(
        db.ingest(
            "independent",
            "must-not-steal-original-delta",
            crate::engine::tests::input()
        )
        .unwrap()
        .commit_seq,
        6
    );
}

#[test]
fn original_root_parent_refusals_and_foreign_account_refund_then_durable_ready_finishes_prepaid_after_five_seconds()
 {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for participants in [None, Some(4)] {
        let mut f = seed(true, 0);
        f.config.retention_runtime.build_sync_participants = participants;
        let (db, _, _) = public(&f);
        let (transaction, retention) = db.active_retention_accounts_for_test();
        for memory in [&transaction, &retention] {
            let held = memory.reserve(memory.available_bytes()).unwrap();
            assert!(matches!(
                db.ingest(
                    "tenant",
                    "original-parent-retry",
                    crate::engine::tests::input()
                ),
                Err(Error::Backpressure { .. })
            ));
            drop(held);
            assert_eq!(db.commit_seq().unwrap(), 3);
            db.ready().unwrap();
            assert_eq!(transaction.usage().used, 0);
        }
        let original =
            db.replace_active_transaction_for_test(SharedMemoryBudget::new(64 * 1024 * 1024));
        assert!(original.shares_account(&transaction));
        assert!(matches!(
            db.ingest(
                "tenant",
                "original-parent-retry",
                crate::engine::tests::input()
            ),
            Err(Error::Backpressure { .. })
        ));
        let foreign = db.replace_active_transaction_for_test(original);
        assert_eq!(foreign.usage().used, 0);
        assert_eq!(db.commit_seq().unwrap(), 3);
        assert_eq!(
            db.ingest(
                "tenant",
                "original-parent-retry",
                crate::engine::tests::input()
            )
            .unwrap()
            .commit_seq,
            4
        );
        let scope = RetentionManageScope::new("original-prepaid-admin", 1, [9; 32]).unwrap();
        let request = serde_json::from_str(
            r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
        )
        .unwrap();
        let registered = db
            .register_retention_generation(
                "system",
                "prepaid-beside-active-register",
                &request,
                &scope,
                Deadline::unbounded(),
            )
            .unwrap();
        let generation = registered.view().generation;
        assert_eq!(registered.view().commit_seq, 5);
        drop(registered);
        let held = Arc::new(Mutex::new((None, None)));
        let observed = held.clone();
        let observed_transaction = transaction.clone();
        let observed_retention = retention.clone();
        let fired = Arc::new(AtomicBool::new(false));
        let observed_fired = fired.clone();
        let weak = Arc::downgrade(&db);
        let guard = db.active_retention_durable_scope_for_test(Arc::new(move |deadline| {
            assert!(!observed_fired.swap(true, Ordering::SeqCst));
            assert!(weak.upgrade().unwrap().active_retention_window_for_test().0);
            let mut held = observed.lock().unwrap();
            held.0 = Some(
                observed_transaction
                    .reserve(observed_transaction.available_bytes())
                    .unwrap(),
            );
            held.1 = Some(
                observed_retention
                    .reserve(observed_retention.available_bytes())
                    .unwrap(),
            );
            drop(held);
            assert_eq!(observed_transaction.available_bytes(), 0);
            assert_eq!(observed_retention.available_bytes(), 0);
            while deadline.check().is_ok() {
                std::thread::sleep(Duration::from_millis(5));
            }
        }));
        let completion = db.build_retention_generation(
            "system",
            generation,
            "prepaid-beside-active-ready",
            &cognivium_retention_control_api::RetentionBuildRequest::default(),
            &scope,
            Deadline::after(Duration::from_secs(5)),
        );
        eprintln!(
            "ACTIVE_DURABLE_ORIGINAL_ENDPOINT fired={} ready={:?} metrics={:?} result={:?}",
            fired.load(Ordering::SeqCst),
            db.ready(),
            db.metrics()
                .map(|m| (m.ready, m.wal_head, m.storage_head, m.state_head)),
            completion
                .as_ref()
                .map(|r| r.view().commit_seq)
                .map_err(|failure| failure.error())
        );
        assert!(fired.load(Ordering::SeqCst));
        // Preserve the existing public scoped-observer contract: a completed
        // durable tail does not renew the caller's expired operation clock.
        let failure = match completion {
            Err(failure) => failure,
            Ok(_) => panic!("original scoped expiry must remain an uncertain public result"),
        };
        assert!(
            matches!(failure.error(), Error::Backpressure {code, ..} if code == "IO_OPERATION_DEADLINE")
        );
        drop((guard, failure));
        drop(held.lock().unwrap().0.take());
        drop(held.lock().unwrap().1.take());
        db.ready().unwrap();
        assert_eq!(db.commit_seq().unwrap(), 6);
        assert_eq!(transaction.usage().used, 0);
        let replay = db
            .build_retention_generation(
                "system",
                generation,
                "prepaid-beside-active-ready",
                &cognivium_retention_control_api::RetentionBuildRequest::default(),
                &scope,
                Deadline::after(Duration::ZERO),
            )
            .unwrap();
        assert!(replay.view().idempotent_replay);
        assert_eq!(replay.view().commit_seq, 6);
    }
}
