use super::native_write::{assert_uncommitted, identity, request};
use super::*;
use crate::engine::encrypted_resource_write::control as phases;
use std::sync::Mutex;

#[test]
fn encrypted_control_native_write_prewal_source_lifecycle_failure_refunds_admission_without_wal() {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    let control = f.control.clone();
    phases::set_pre_wal(Box::new(move || control.invalidate()));
    assert!(cap.upsert(&f.db, "cancel", &request("cancel")).is_err());
    assert_uncommitted(&f, before);
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    cap.upsert(&f.db, "cancel", &request("cancel")).unwrap();
    data(&f).unwrap();
}

#[test]
fn encrypted_control_native_write_pending_identity_revocation_clears_pending_and_never_revives_old_capability()
 {
    let f = fixture();
    let authority = QueryIdentityAuthority::trusted_host();
    let cap =
        f.db.resource_write_capability_with_control(
            identity(
                &authority,
                "tenant-a",
                "admin-a",
                Deadline::after(Duration::from_secs(30)),
            ),
            f.control.clone(),
        )
        .unwrap();
    let before = f.db.commit_seq().unwrap();
    let revoke = authority.clone();
    let control = f.control.clone();
    phases::set_pending(Box::new(move || {
        assert_eq!(
            control
                .inner_for_test()
                .test_neutral_proof_counts("tenant-a"),
            (0, 1)
        );
        assert!(revoke.invalidate());
    }));
    assert!(matches!(
        cap.upsert(&f.db, "identity", &request("identity")),
        Err(Error::Forbidden)
    ));
    assert_uncommitted(&f, before);
    assert!(authority.recover());
    assert!(matches!(
        cap.upsert(&f.db, "identity", &request("identity")),
        Err(Error::Forbidden)
    ));
    assert_uncommitted(&f, before);
    writer(&f.db, &f.control)
        .upsert(&f.db, "identity", &request("identity"))
        .unwrap();
}

#[test]
fn encrypted_control_native_write_pending_owner_respects_original_parent_memory_and_refunds_on_rejection()
 {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    let memory = f.db.resources.resource_governor.retained_memory().clone();
    let held = Arc::new(Mutex::new(None));
    let retain = held.clone();
    phases::set_pre_wal(Box::new(move || {
        let free = memory.usage().limit - memory.usage().used;
        *retain.lock().unwrap() = Some(memory.reserve(free).unwrap());
    }));
    assert!(cap.upsert(&f.db, "memory", &request("memory")).is_err());
    drop(held.lock().unwrap().take());
    assert_uncommitted(&f, before);
    cap.upsert(&f.db, "memory", &request("memory")).unwrap();
    data(&f).unwrap();
}

#[test]
fn encrypted_control_native_write_pending_source_failure_and_same_head_recovery_reject_original_operation()
 {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    let path = head(&f);
    let bytes = fs::read(&path).unwrap();
    let independent = source(&f);
    let control = f.control.clone();
    phases::set_pending(Box::new(move || {
        fs::write(&path, b"corrupt independent head").unwrap();
        assert!(
            independent
                .refresh_tenant("tenant-a", &mut control.operation_budget())
                .is_err()
        );
        fs::write(&path, bytes).unwrap();
        independent
            .refresh_tenant("tenant-a", &mut control.operation_budget())
            .unwrap();
    }));
    assert!(cap.upsert(&f.db, "source", &request("source")).is_err());
    assert_uncommitted(&f, before);
    // A later request may capture the recovered epoch. The failed operation's
    // original receipt is never replaced inside its pre-WAL check.
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    cap.upsert(&f.db, "source", &request("source")).unwrap();
}

#[test]
fn encrypted_control_native_write_original_deadline_expiring_with_pending_proof_prevents_wal() {
    let f = fixture();
    let until = Deadline::after(Duration::from_secs(2));
    let cap =
        f.db.resource_write_capability_with_control(writer_principal(until), f.control.clone())
            .unwrap();
    let before = f.db.commit_seq().unwrap();
    phases::set_pending(Box::new(move || {
        std::thread::sleep(until.remaining() + Duration::from_millis(10));
    }));
    assert!(matches!(
        cap.upsert(&f.db, "deadline", &request("deadline")),
        Err(Error::DeadlineExceeded)
    ));
    assert_uncommitted(&f, before);
    data(&f).unwrap();
}

#[test]
fn encrypted_control_native_write_unwind_with_pending_proof_refunds_and_authenticated_reopen_has_no_record()
 {
    let f = fixture();
    let cap = writer(&f.db, &f.control);
    let before = f.db.commit_seq().unwrap();
    let control = f.control.clone();
    phases::set_pending(Box::new(move || {
        assert_eq!(
            control
                .inner_for_test()
                .test_neutral_proof_counts("tenant-a"),
            (0, 1)
        );
        panic!("unwind before encrypted Resource WAL");
    }));
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = cap.upsert(&f.db, "unwind", &request("unwind"));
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
        cap.upsert(&f.db, "unwind", &request("unwind")),
        Err(Error::RecoveryRequired { .. })
    ));
    let cfg = f.db.config.clone();
    drop(cap);
    let Fixture { root, db, control } = f;
    drop(db);
    let db = Arc::new(EncryptedDatabase::open(cfg, runtime()).unwrap());
    assert_eq!(db.commit_seq().unwrap(), before);
    let report = control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!((report.current, report.failed), (1, 0));
    writer(&db, &control)
        .upsert(&db, "unwind", &request("unwind"))
        .unwrap();
    assert!(root.path().exists());
}
