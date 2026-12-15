use super::*;
use crate::engine::test_tempdir as tempfile;

#[test]
fn encrypted_binding_rejects_missing_policy_foreign_subject_and_scoped_management_without_write() {
    let root = tempfile::tempdir().unwrap();
    let db = EncryptedDatabase::open(config(root.path()), runtime()).unwrap();
    assert!(matches!(
        db.bind_object_security_anchor(
            &principal("tenant-a", "admin-a", true),
            &authority(),
            "binding-1",
            30_000
        ),
        Err(Error::Forbidden)
    ));
    assert_eq!(db.commit_seq().unwrap(), 0);
    seed(&db);
    let wrong_purpose = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: Some("host-adapter"),
            purpose: Some("unapproved-purpose"),
            workspace: None,
        },
    )
    .unwrap();
    let workspace = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: Some("host-adapter"),
            purpose: Some("administration"),
            workspace: Some("restricted"),
        },
    )
    .unwrap();
    for principal in [
        principal("tenant-b", "admin-a", true),
        principal("tenant-a", "outsider", true),
        wrong_purpose,
        workspace,
    ] {
        assert!(matches!(
            db.bind_object_security_anchor(&principal, &authority(), "binding-1", 30_000),
            Err(Error::Forbidden)
        ));
    }
    assert_eq!(db.runtime.heads().unwrap(), (1, 1, 1));
    db.ready().unwrap();
    bind(&db);
}

#[test]
fn encrypted_binding_replay_cannot_change_authority_identity_scope_or_original_deadline() {
    let root = tempfile::tempdir().unwrap();
    let db = EncryptedDatabase::open(config(root.path()), runtime()).unwrap();
    seed(&db);
    bind(&db);
    let other_authority = ObjectSecurityAnchorAuthority::trusted_host("other-control").unwrap();
    assert!(
        db.bind_object_security_anchor(&admin(), &other_authority, "binding-1", 30_000)
            .is_err()
    );
    assert!(
        db.bind_object_security_anchor(&admin(), &authority(), "other-binding", 30_000)
            .is_err()
    );
    assert!(
        db.bind_object_security_anchor(&admin(), &authority(), "binding-1", 29_000)
            .is_err()
    );
    for principal in [
        ObjectPolicyPrincipal::authenticated("tenant-a", "admin-a", 8, [0x51; 32], scope())
            .unwrap(),
        ObjectPolicyPrincipal::authenticated("tenant-a", "admin-a", 7, [0x52; 32], scope())
            .unwrap(),
        ObjectPolicyPrincipal::authenticated(
            "tenant-a",
            "admin-a",
            7,
            [0x51; 32],
            ObjectPolicyRequestScope {
                agent: Some("other-adapter"),
                ..scope()
            },
        )
        .unwrap(),
    ] {
        assert!(
            db.bind_object_security_anchor(&principal, &authority(), "binding-1", 30_000)
                .is_err()
        );
    }
    assert!(bind(&db).result.idempotent_replay);
    assert_eq!(db.runtime.heads().unwrap(), (2, 2, 2));
}

#[test]
fn encrypted_binding_original_parent_memory_rejection_precedes_io_and_refunds_on_retry() {
    let root = tempfile::tempdir().unwrap();
    let db = EncryptedDatabase::open(config(root.path()), runtime()).unwrap();
    seed(&db);
    let parent = db.resources.resource_governor.retained_memory();
    let before = parent.usage().used;
    let held = parent
        .reserve(parent.usage().limit - before - 8 * 1024 * 1024 + 1)
        .unwrap();
    let reads = db.metrics().unwrap().storage.point_gets_total;
    assert!(
        matches!(db.bind_object_security_anchor(&admin(), &authority(), "binding-1", 30_000), Err(Error::Backpressure { code, .. }) if code == "OBJECT_SECURITY_ANCHOR_MEMORY")
    );
    assert_eq!(db.metrics().unwrap().storage.point_gets_total, reads);
    assert_eq!(db.commit_seq().unwrap(), 1);
    drop(held);
    assert_eq!(parent.usage().used, before);
    bind(&db);
    let after = parent.usage().used;
    assert!(bind(&db).result.idempotent_replay);
    assert_eq!(parent.usage().used, after);
}

#[test]
fn encrypted_binding_recovery_cap_refuses_before_wal_and_reopens_unchanged() {
    let root = tempfile::tempdir().unwrap();
    let high_cfg = config(&root.path().join("high"));
    let rt = runtime();
    let high = EncryptedDatabase::open(high_cfg, rt.clone()).unwrap();
    seed(&high);
    // A common authenticated predecessor makes the one-byte decoder boundary
    // independent of random audit IDs and JSON digest-array digit lengths.
    high.checkpoint(
        EncryptedCheckpointOptions {
            mode: EncryptedCheckpointMode::Advance,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
        &AtomicBool::new(false),
    )
    .unwrap();
    let baseline = root.path().join("before-bind");
    high.backup(&baseline).unwrap();
    bind(&high);
    let record =
        DurableRecord::Integration(Box::new(high.runtime.test_integration_record(2).unwrap()));
    let encoded = crate::engine::wal::validate_record_size(&record).unwrap();
    let decoder = crate::security_wire::record_decoder_shape(&record, encoded)
        .unwrap()
        .unwrap();
    let required =
        cognivium_wal::WalRecoveryMemory::adapter_recovery_bytes(encoded, decoder).unwrap();
    let mut cfg = config(&root.path().join("low"));
    // Isolate the adapter decoder boundary from the independent manifest cap.
    // The production 16 MiB manifest cap exceeds this small binding's decoder.
    cfg.wal.max_manifest_bytes = 64 * 1024;
    // Encrypted manifest decoding also reserves max_sealed_segments * 256.
    // Bound this independent metadata domain for the tiny test history, too.
    cfg.wal.max_sealed_segments = 8;
    cfg.wal.max_directory_entries = 64;
    assert!(required > cfg.wal.max_manifest_bytes);
    // Restore the exact authenticated predecessor for the next-append boundary.
    EncryptedDatabase::restore(&baseline, cfg.clone(), rt.clone()).unwrap();
    cfg.wal.recovery_memory_hard_bytes = required - 1;
    let low = EncryptedDatabase::open(cfg.clone(), rt.clone()).unwrap();
    assert!(
        matches!(low.bind_object_security_anchor(&admin(), &authority(), "binding-1", 30_000), Err(Error::Backpressure { code, .. }) if code == "OBJECT_SECURITY_RECOVERY_LIMIT")
    );
    assert_eq!(low.runtime.heads().unwrap(), (1, 1, 1));
    low.ready().unwrap();
    drop(low);
    let low = EncryptedDatabase::open(cfg, rt).unwrap();
    assert_eq!(low.commit_seq().unwrap(), 1);
}

#[test]
fn encrypted_concurrent_binding_publishes_one_immutable_authority() {
    let root = tempfile::tempdir().unwrap();
    let db = EncryptedDatabase::open(config(root.path()), runtime()).unwrap();
    seed(&db);
    let barrier = std::sync::Barrier::new(4);
    let successes = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|index| {
                let barrier = &barrier;
                let db = &db;
                scope.spawn(move || {
                    barrier.wait();
                    db.bind_object_security_anchor(
                        &admin(),
                        &ObjectSecurityAnchorAuthority::trusted_host(&format!("control-{index}"))
                            .unwrap(),
                        &format!("binding-{index}"),
                        30_000,
                    )
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(successes.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(db.runtime.heads().unwrap(), (2, 2, 2));
    db.ready().unwrap();
}

#[test]
fn encrypted_binding_busy_and_poisoned_transaction_locks_reject_without_write_or_owner_leak() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let rt = runtime();
    let db = EncryptedDatabase::open(cfg.clone(), rt.clone()).unwrap();
    seed(&db);
    let parent = db.resources.resource_governor.retained_memory();
    let before = parent.usage().used;
    let (acquired, ready) = std::sync::mpsc::sync_channel(1);
    let (release, wait) = std::sync::mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let database = &db;
        let worker = scope.spawn(move || {
            database
                .runtime
                .hold_transaction_lock_with_hook_for_test(|| {
                    acquired.send(()).unwrap();
                    // Bound a regression to the former blocking lock, too.
                    let _ = wait.recv_timeout(Duration::from_secs(5));
                })
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let result = db.bind_object_security_anchor(&admin(), &authority(), "binding-1", 30_000);
        let _ = release.send(());
        worker.join().unwrap().unwrap();
        assert!(
            matches!(result, Err(Error::Backpressure { code, .. }) if code == "OBJECT_SECURITY_ANCHOR_WRITE_BUSY")
        );
    });
    assert_eq!(parent.usage().used, before);
    assert_eq!(db.commit_seq().unwrap(), 1);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _ = db.runtime.hold_transaction_lock_with_hook_for_test(|| {
                panic!("original transaction unwound")
            });
        }))
        .is_err()
    );
    assert!(
        matches!(db.bind_object_security_anchor(&admin(), &authority(), "binding-1", 30_000), Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_DATABASE_RUNTIME_POISONED")
    );
    assert_eq!(parent.usage().used, before);
    drop(db);
    let reopened = EncryptedDatabase::open(cfg, rt).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 1);
    assert!(!bind(&reopened).result.idempotent_replay);
}
