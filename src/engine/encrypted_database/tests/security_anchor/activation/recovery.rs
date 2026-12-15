use super::*;

#[test]
fn encrypted_source_failure_and_same_head_recovery_never_revive_old_lease_or_prepared_base() {
    let f = fixture(true);
    let lease =
        f.db.current_active_object_security(&admin(), f.source.clone(), 30_000)
            .unwrap();
    let proof =
        f.db.prepare_object_security_succession(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut work(),
            30_000,
        )
        .unwrap();
    let head = head_path(&f);
    let saved = f.root.path().join("saved-head");
    fs::rename(&head, &saved).unwrap();
    assert!(f.source.refresh_tenant("tenant-a", &mut work()).is_err());
    assert!(check(&f).is_err());
    fs::rename(&saved, &head).unwrap();
    f.source.refresh_tenant("tenant-a", &mut work()).unwrap();
    check(&f).unwrap();
    assert!(lease.document(&f.db).is_err());
    assert!(proof.proof(&f.db).is_err());
    f.db.current_active_object_security(&admin(), f.source.clone(), 30_000)
        .unwrap();
}

#[test]
fn encrypted_old_backup_cannot_bootstrap_or_activate_over_new_independent_authority() {
    let f = fixture(true);
    let backup = f.root.path().join("old-backup");
    f.db.backup(&backup).unwrap();
    publish(&f.db, 2);
    f.db.activate_object_security_anchor(
        &admin(),
        &authority(),
        f.source.clone(),
        &mut work(),
        30_000,
    )
    .unwrap();
    let head = fs::read(head_path(&f)).unwrap();
    let restored_cfg = config(&f.root.path().join("restored-old"));
    EncryptedDatabase::restore(&backup, restored_cfg.clone(), runtime()).unwrap();
    let old = EncryptedDatabase::open(restored_cfg, runtime()).unwrap();
    let source = old
        .open_object_security_anchor_source(
            &f.path,
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(
        old.check_current_object_security_anchor(
            "tenant-a",
            &authority(),
            &source,
            Deadline::after(Duration::from_secs(30))
        )
        .is_err()
    );
    assert!(
        old.current_active_object_security(&admin(), source.clone(), 30_000)
            .is_err()
    );
    assert!(
        old.bootstrap_object_security_anchor(
            &old.trusted_host_security_anchor_bootstrap(),
            &admin(),
            &authority(),
            source.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    assert!(
        old.activate_object_security_anchor(&admin(), &authority(), source, &mut work(), 30_000)
            .is_err()
    );
    assert_eq!(fs::read(head_path(&f)).unwrap(), head);
    check(&f).unwrap();
    assert_encrypted_tree(&f.db.config.data_dir);
}

#[test]
fn encrypted_source_cache_expiry_and_original_operation_deadline_never_extend_freshness() {
    let f = fixture(true);
    let cold =
        f.db.open_object_security_anchor_source(
            &f.path,
            &authority(),
            Duration::from_secs(1),
            &mut work(),
        )
        .unwrap();
    assert!(
        f.db.check_current_object_security_anchor(
            "tenant-a",
            &authority(),
            &cold,
            Deadline::after(Duration::from_secs(30))
        )
        .is_err()
    );
    cold.refresh_tenant("tenant-a", &mut work()).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    assert!(
        f.db.check_current_object_security_anchor(
            "tenant-a",
            &authority(),
            &cold,
            Deadline::after(Duration::from_secs(30))
        )
        .is_err()
    );
    match f
        .db
        .current_active_object_security(&admin(), f.source.clone(), 1)
    {
        Ok(lease) => {
            std::thread::sleep(Duration::from_millis(2));
            assert!(matches!(
                lease.verify_current(&f.db),
                Err(Error::DeadlineExceeded)
            ));
        }
        Err(Error::DeadlineExceeded) => {}
        Err(error) => panic!("unexpected deadline outcome: {error:?}"),
    }
    check(&f).unwrap();
}

#[test]
fn encrypted_short_succession_exact_256_activates_and_257_requires_encrypted_history_maintenance() {
    for gap in [256, 257] {
        let f = fixture(true);
        for generation in 2..=gap + 1 {
            publish(&f.db, generation);
        }
        // Fixture writes may outlive cache freshness; only a real refresh renews it.
        f.source.refresh_tenant("tenant-a", &mut work()).unwrap();
        let before = fs::read(head_path(&f)).unwrap();
        let proof = f.db.prepare_object_security_succession(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut work(),
            30_000,
        );
        if gap == 256 {
            let proof = proof.unwrap();
            assert_eq!(proof.policy_generation(), 257);
            assert_eq!(
                proof.proof(&f.db).unwrap().target(),
                state(&f.db, "admin-a").chain_state()
            );
            drop(proof);
            let lease =
                f.db.activate_object_security_anchor(
                    &admin(),
                    &authority(),
                    f.source.clone(),
                    &mut work(),
                    30_000,
                )
                .unwrap();
            assert_eq!(lease.policy_generation(), 257);
            check(&f).unwrap();
        } else {
            assert!(
                matches!(proof, Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_HISTORY_MAINTENANCE_REQUIRED")
            );
            assert!(
                matches!(f.db.activate_object_security_anchor(&admin(), &authority(), f.source.clone(), &mut work(), 30_000), Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_HISTORY_MAINTENANCE_REQUIRED")
            );
            assert_eq!(fs::read(head_path(&f)).unwrap(), before);
        }
    }
}
