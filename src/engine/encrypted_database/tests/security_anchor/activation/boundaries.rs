use super::*;
use crate::engine::test_tempdir as tempfile;

#[test]
fn encrypted_anchor_factory_rejects_foreign_bootstrap_parent_authority_and_inside_or_symlink_source()
 {
    let f = fixture(true);
    let other = fixture(true);
    let before = fs::read(head_path(&f)).unwrap();
    let foreign = other.db.trusted_host_security_anchor_bootstrap();
    assert!(
        f.db.initialize_object_security_anchor_source(
            &foreign,
            &f.path,
            &authority(),
            Duration::from_secs(30),
            &mut work()
        )
        .is_err()
    );
    assert!(
        f.db.bootstrap_object_security_anchor(
            &foreign,
            &admin(),
            &authority(),
            f.source.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    assert!(
        f.db.activate_object_security_anchor(
            &admin(),
            &authority(),
            other.source.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    assert!(
        f.db.activate_object_security_anchor(
            &admin(),
            &ObjectSecurityAnchorAuthority::trusted_host("wrong-control").unwrap(),
            f.source.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    assert!(
        f.db.check_current_object_security_anchor(
            "tenant-a",
            &authority(),
            &other.source,
            Deadline::after(Duration::from_secs(30))
        )
        .is_err()
    );
    let lease =
        f.db.current_active_object_security(&admin(), f.source.clone(), 30_000)
            .unwrap();
    assert!(lease.verify_current(&other.db).is_err());
    let proof =
        f.db.prepare_object_security_succession(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut work(),
            30_000,
        )
        .unwrap();
    assert!(proof.proof(&other.db).is_err());
    let inside = f.db.config.data_dir.join("inside-source");
    fs::create_dir(&inside).unwrap();
    fs::set_permissions(&inside, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        f.db.initialize_object_security_anchor_source(
            &f.db.trusted_host_security_anchor_bootstrap(),
            &inside,
            &authority(),
            Duration::from_secs(30),
            &mut work()
        )
        .is_err()
    );
    let alias = f.root.path().join("source-alias");
    std::os::unix::fs::symlink(&f.path, &alias).unwrap();
    assert!(
        f.db.open_object_security_anchor_source(
            &alias,
            &authority(),
            Duration::from_secs(30),
            &mut work()
        )
        .is_err()
    );
    assert_eq!(fs::read(head_path(&f)).unwrap(), before);
}

#[test]
fn encrypted_bootstrap_missing_registration_wrong_tenant_and_scoped_manager_cannot_publish_source()
{
    let f = fixture(false);
    let foreign = principal("tenant-b", "admin-a", true);
    let outsider = principal("tenant-a", "outsider", true);
    let scoped = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            workspace: Some("restricted"),
            ..scope()
        },
    )
    .unwrap();
    for principal in [&foreign, &outsider, &scoped] {
        assert!(
            f.db.bootstrap_object_security_anchor(
                &f.db.trusted_host_security_anchor_bootstrap(),
                principal,
                &authority(),
                f.source.clone(),
                &mut work(),
                30_000
            )
            .is_err()
        );
    }
    assert!(
        f.source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .is_err()
    );
    bootstrap(&f).unwrap();
    let root = tempfile::tempdir().unwrap();
    let unregistered = EncryptedDatabase::open(config(&root.path().join("db")), runtime()).unwrap();
    seed(&unregistered);
    let path = root.path().join("source");
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    let privilege = unregistered.trusted_host_security_anchor_bootstrap();
    let own_source = unregistered
        .initialize_object_security_anchor_source(
            &privilege,
            &path,
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    // This source has the correct authority, parent and private external root.
    // The missing native registration must be the rejection, not a foreign parent.
    assert!(matches!(unregistered.bootstrap_object_security_anchor(
        &privilege, &admin(), &authority(), own_source.clone(), &mut work(), 30_000,
    ), Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_ANCHOR_REJECTED"));
    assert!(
        unregistered
            .activate_object_security_anchor(
                &admin(),
                &authority(),
                own_source.clone(),
                &mut work(),
                30_000
            )
            .is_err()
    );
    assert!(
        own_source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .is_err()
    );
    assert_eq!(unregistered.commit_seq().unwrap(), 1);
    check(&f).unwrap();
}

#[test]
fn encrypted_original_work_exact_one_short_deadline_and_capture_memory_precede_unbudgeted_reads() {
    let f = fixture(true);
    let before_reads = f.db.metrics().unwrap().storage.point_gets_total;
    let mut zero = ResourceBudget::new(
        0,
        256 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    assert!(
        f.db.prepare_object_security_succession(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut zero,
            30_000
        )
        .is_err()
    );
    assert_eq!(
        f.db.metrics().unwrap().storage.point_gets_total,
        before_reads
    );
    let mut expired =
        ResourceBudget::new(65_536, 256 * 1024 * 1024, Deadline::after(Duration::ZERO));
    assert!(matches!(
        f.db.activate_object_security_anchor(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut expired,
            30_000
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert!(matches!(
        f.db.check_current_object_security_anchor(
            "tenant-a",
            &authority(),
            &f.source,
            Deadline::after(Duration::ZERO)
        ),
        Err(Error::DeadlineExceeded)
    ));
    let parent = f.db.resources.resource_governor.retained_memory();
    let before = parent.usage().used;
    let held = parent
        .reserve(parent.usage().limit - before - object_policy::host::CAPTURE_BYTES + 1)
        .unwrap();
    assert!(
        f.db.prepare_object_security_succession(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    drop(held);
    // The metrics snapshot itself needs metadata memory. Observe the failed
    // operation's point counter only after releasing the artificial pressure.
    assert_eq!(
        f.db.metrics().unwrap().storage.point_gets_total,
        before_reads
    );
    assert_eq!(parent.usage().used, before);
    let mut full = work();
    let c = full.remaining_candidates();
    let b = full.remaining_io_bytes();
    let proof =
        f.db.prepare_object_security_succession(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut full,
            30_000,
        )
        .unwrap();
    let used_c = c - full.remaining_candidates();
    let used_b = b - full.remaining_io_bytes();
    drop(proof);
    assert_eq!(parent.usage().used, before);
    // Native history admits a full 4 MiB point before reading its actual bytes.
    // Test that original threshold separately from actual work debits.
    let policy_bytes = serde_json::to_vec(&f.db.runtime.test_integration_record(1).unwrap())
        .unwrap()
        .len() as u64;
    let minimum_io = policy_bytes + 4 * 1024 * 1024;
    let mut exact =
        ResourceBudget::new(used_c, minimum_io, Deadline::after(Duration::from_secs(30)));
    drop(
        f.db.prepare_object_security_succession(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut exact,
            30_000,
        )
        .unwrap(),
    );
    assert_eq!(exact.remaining_candidates(), 0);
    assert_eq!(exact.remaining_io_bytes(), minimum_io - used_b);
    for (candidates, bytes) in [(used_c - 1, minimum_io), (used_c, minimum_io - 1)] {
        let mut short =
            ResourceBudget::new(candidates, bytes, Deadline::after(Duration::from_secs(30)));
        assert!(
            f.db.prepare_object_security_succession(
                &admin(),
                &authority(),
                f.source.clone(),
                &mut short,
                30_000
            )
            .is_err()
        );
        assert_eq!(parent.usage().used, before);
    }
    check(&f).unwrap();
}

#[test]
fn encrypted_active_lease_and_proof_reject_busy_and_poisoned_original_runtime() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let f = fixture(true);
    let lease =
        f.db.current_active_object_security(&admin(), f.source.clone(), 30_000)
            .unwrap();
    let before = fs::read(head_path(&f)).unwrap();
    f.db.runtime
        .hold_transaction_lock_with_hook_for_test(|| {
            assert!(matches!(check(&f), Err(Error::Backpressure { .. })));
            assert!(matches!(
                lease.verify_current(&f.db),
                Err(Error::Backpressure { .. })
            ));
            assert!(matches!(
                f.db.prepare_object_security_succession(
                    &admin(),
                    &authority(),
                    f.source.clone(),
                    &mut work(),
                    30_000
                ),
                Err(Error::Backpressure { .. })
            ));
        })
        .unwrap();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _ = f
                .db
                .runtime
                .hold_transaction_lock_with_hook_for_test(|| panic!("poison native transaction"));
        }))
        .is_err()
    );
    assert!(matches!(check(&f), Err(Error::RecoveryRequired { .. })));
    assert!(matches!(
        lease.verify_current(&f.db),
        Err(Error::RecoveryRequired { .. })
    ));
    assert_eq!(fs::read(head_path(&f)).unwrap(), before);
}

#[test]
fn encrypted_current_management_revocation_precedes_activation_and_original_lease_cannot_cross_reopen()
 {
    let f = fixture(true);
    let old =
        f.db.current_active_object_security(&admin(), f.source.clone(), 30_000)
            .unwrap();
    f.db.publish_object_policy(&admin(), "revoke-admin", &request(2, "admin-b"))
        .unwrap();
    assert!(matches!(
        f.db.activate_object_security_anchor(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut work(),
            30_000
        ),
        Err(Error::Forbidden)
    ));
    assert!(old.document(&f.db).is_err());
    let new_admin = principal("tenant-a", "admin-b", false);
    let current =
        f.db.activate_object_security_anchor(
            &new_admin,
            &authority(),
            f.source.clone(),
            &mut work(),
            30_000,
        )
        .unwrap();
    assert_eq!(current.policy_generation(), 2);
    let Fixture {
        root: _root,
        db,
        source,
        path,
    } = f;
    let cfg = db.config.clone();
    drop(db);
    let reopened = EncryptedDatabase::open(cfg, runtime()).unwrap();
    assert!(current.verify_current(&reopened).is_err());
    assert!(
        reopened
            .check_current_object_security_anchor(
                "tenant-a",
                &authority(),
                &source,
                Deadline::after(Duration::from_secs(30))
            )
            .is_err()
    );
    let fresh = reopened
        .open_object_security_anchor_source(
            &path,
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    fresh.refresh_tenant("tenant-a", &mut work()).unwrap();
    reopened
        .current_active_object_security(&new_admin, fresh, 30_000)
        .unwrap();
}
