use super::native_write::{assert_uncommitted, request};
use super::*;
use crate::engine::encrypted_resource_write::control as phases;

#[test]
fn encrypted_control_native_write_expired_original_source_after_wal_fences_without_renewal() {
    let f = fixture();
    let short =
        f.db.open_object_security_anchor_source(
            &f.root.path().join("source"),
            &authority(),
            Duration::from_secs(1),
            &mut f.control.operation_budget(),
        )
        .unwrap();
    f.control
        .inner_for_test()
        .test_install_source_host(&f.db, short)
        .unwrap();
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    phases::set_post_commit(Box::new(|| std::thread::sleep(Duration::from_millis(1100))));
    assert!(
        matches!(cap.upsert(&f.db, "expired-source", &request("expired-source")),
        Err(Error::RecoveryRequired { ref code, .. }) if code == "OBJECT_SECURITY_NEUTRAL_CONFIRM")
    );
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (0, 0)
    );
    assert!(matches!(
        f.db.commit_seq(),
        Err(Error::RecoveryRequired { .. })
    ));
    let cfg = f.db.config.clone();
    let Fixture { root, db, control } = f;
    drop(db);
    let db = EncryptedDatabase::open(cfg, runtime()).unwrap();
    assert_eq!(db.commit_seq().unwrap(), before + 1);
    control.refresh(&db, &AtomicBool::new(false)).unwrap();
    let replay = writer(&db, &control)
        .upsert(&db, "expired-source", &request("expired-source"))
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, before + 1);
    assert!(root.path().exists());
}

#[test]
fn encrypted_control_native_write_unwind_after_durable_commit_clears_pending_and_reopens_once() {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    phases::set_post_commit(Box::new(|| {
        panic!("unwind after encrypted Resource commit")
    }));
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = cap.upsert(&f.db, "durable-unwind", &request("durable-unwind"));
        }))
        .is_err()
    );
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (0, 0)
    );
    assert!(matches!(
        f.db.commit_seq(),
        Err(Error::RecoveryRequired { .. })
    ));
    let cfg = f.db.config.clone();
    let Fixture { root, db, control } = f;
    drop(db);
    let db = EncryptedDatabase::open(cfg, runtime()).unwrap();
    assert_eq!(db.commit_seq().unwrap(), before + 1);
    control.refresh(&db, &AtomicBool::new(false)).unwrap();
    let replay = writer(&db, &control)
        .upsert(&db, "durable-unwind", &request("durable-unwind"))
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, before + 1);
    assert!(root.path().exists());
}

#[test]
fn encrypted_control_native_write_durable_confirmation_failure_fences_and_reopens_exactly_once() {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    let control = f.control.clone();
    phases::set_post_commit(Box::new(move || control.invalidate()));
    assert!(matches!(cap.upsert(&f.db, "durable", &request("durable")),
        Err(Error::RecoveryRequired { ref code, .. }) if code == "OBJECT_SECURITY_NEUTRAL_CONFIRM"));
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (0, 0)
    );
    assert!(matches!(f.db.commit_seq(),
        Err(Error::RecoveryRequired { ref code, .. }) if code == "ENCRYPTED_COMMIT_FENCED"));
    assert!(matches!(
        cap.upsert(&f.db, "another", &request("another")),
        Err(Error::RecoveryRequired { .. })
    ));
    let cfg = f.db.config.clone();
    let Fixture { root, db, control } = f;
    drop(db);
    let db = Arc::new(EncryptedDatabase::open(cfg, runtime()).unwrap());
    assert_eq!(db.commit_seq().unwrap(), before + 1);
    let report = control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!((report.current, report.failed), (1, 0));
    assert!(matches!(cap.upsert(&db, "durable", &request("durable")),
        Err(Error::CodedConflict { ref code, .. }) if code == "ENCRYPTED_RESOURCE_CAPABILITY_DATABASE_MISMATCH"));
    let receipt = writer(&db, &control)
        .upsert_with_receipt(&db, "durable", &request("durable"))
        .unwrap();
    assert!(receipt.response().idempotent_replay);
    assert_eq!(receipt.response().commit_seq, before + 1);
    assert_eq!(db.commit_seq().unwrap(), before + 1);
    assert!(root.path().exists());
}

#[test]
fn encrypted_control_native_write_durable_commit_confirms_on_original_one_second_clock_after_request_expiry()
 {
    let f = fixture();
    let until = Deadline::after(Duration::from_secs(2));
    let cap =
        f.db.resource_write_capability_with_control(writer_principal(until), f.control.clone())
            .unwrap();
    let before = f.db.commit_seq().unwrap();
    phases::set_post_commit(Box::new(move || {
        std::thread::sleep(until.remaining() + Duration::from_millis(10));
    }));
    let response = cap
        .upsert(&f.db, "expired-after-wal", &request("expired-after-wal"))
        .unwrap();
    assert_eq!(response.commit_seq, before + 1);
    assert!(until.check().is_err());
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (1, 0)
    );
    data(&f).unwrap();
    let replay = writer(&f.db, &f.control)
        .upsert(&f.db, "expired-after-wal", &request("expired-after-wal"))
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, response.commit_seq);
}

#[test]
fn encrypted_control_native_write_busy_and_poisoned_transaction_lock_return_without_waiting() {
    let f = fixture();
    let controlled = writer(&f.db, &f.control);
    let legacy =
        f.db.resource_write_capability(writer_principal(Deadline::after(Duration::from_secs(30))))
            .unwrap();
    let before = f.db.commit_seq().unwrap();
    f.db.runtime
        .hold_transaction_lock_with_hook_for_test(|| {
            for cap in [&controlled, &legacy] {
                assert!(matches!(
                    cap.upsert(&f.db, "busy", &request("busy")),
                    Err(Error::Backpressure { .. })
                ));
            }
        })
        .unwrap();
    assert_uncommitted(&f, before);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ =
                f.db.runtime
                    .hold_transaction_lock_with_hook_for_test(|| panic!("poison write owner"));
        }))
        .is_err()
    );
    for cap in [&controlled, &legacy] {
        assert!(matches!(
            cap.upsert(&f.db, "poison", &request("poison")),
            Err(Error::RecoveryRequired { .. })
        ));
    }
}

#[test]
fn encrypted_control_native_write_checkpoint_backup_restore_rebind_and_replay_preserve_source_guard()
 {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let response = cap
        .upsert_with_receipt(&f.db, "checkpoint-create", &request("checkpoint-create"))
        .unwrap();
    let seq = response.response().commit_seq;
    let backup = f.root.path().join("native-write-backup");
    f.db.checkpoint(
        EncryptedCheckpointOptions {
            mode: EncryptedCheckpointMode::Advance,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
        &AtomicBool::new(false),
    )
    .unwrap();
    f.db.backup(&backup).unwrap();
    let restored = config(&f.root.path().join("native-write-restored"));
    EncryptedDatabase::restore(&backup, restored.clone(), runtime()).unwrap();
    let db = EncryptedDatabase::open(restored, runtime()).unwrap();
    assert_eq!(db.commit_seq().unwrap(), seq);
    assert!(
        cap.upsert(&db, "checkpoint-create", &request("checkpoint-create"))
            .is_err()
    );
    f.control.refresh(&db, &AtomicBool::new(false)).unwrap();
    let restored_cap = writer(&db, &f.control);
    let replay = restored_cap
        .upsert_with_receipt(&db, "checkpoint-create", &request("checkpoint-create"))
        .unwrap();
    assert!(replay.response().idempotent_replay);
    assert_eq!(replay.response().commit_seq, seq);
    assert_eq!(db.commit_seq().unwrap(), seq);
    restored_cap
        .upsert(&db, "restored-new", &request("restored-new"))
        .unwrap();
    f.control
        .check_data_tenant(&db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let snapshot = db.metrics().unwrap();
    assert_eq!(
        (
            snapshot.wal_head,
            snapshot.storage_head,
            snapshot.state_head
        ),
        (seq + 1, seq + 1, seq + 1)
    );
}
