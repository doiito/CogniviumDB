use super::*;
#[test]
fn security_state_rejects_native_labels_changed_after_active_verification() {
    let (_root, db, source) = fixture_with_pre_policy_resource(Some("r"));
    let active = db
        .current_active_object_security(&principal(), source, 30_000)
        .unwrap();
    let checked = active.security_state(&db).unwrap();
    let business = db.resource("tenant-a", "r", None).unwrap();
    active::set_checked_return_hook(Box::new(move |db| {
        let labels = ObjectLabelPrincipal::bootstrap(
            "tenant-a",
            "admin",
            7,
            [0x51; 32],
            ObjectLabelRequestScope {
                context: scope(),
                constraints: ObjectLabelConstraints::default(),
                expires_at: Deadline::after(Duration::from_secs(600)),
            },
        )
        .unwrap();
        db.update_object_labels(
            &labels,
            "concurrent-label",
            &ObjectLabelUpdateRequest {
                target: ObjectLabelTarget {
                    kind: cognivium_policy::ObjectKind::Resource,
                    id: "r".into(),
                },
                expected_object_version: 1,
                expected_object_commit: business.system_from,
                expected_revision: None,
                metadata: ObjectLabelMetadata {
                    workspace: None,
                    owner: Some("trusted".into()),
                    classification: None,
                    source: None,
                    labels: BTreeMap::new(),
                    denied: false,
                },
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    }));
    assert!(
        matches!(active.security_state(&db),Err(Error::CodedConflict {code,..}) if code=="OBJECT_SECURITY_GENERATION_CHANGED")
    );
    assert_eq!(checked.generation(), 2);
    assert!(active.verify_current(&db).is_err());
}
#[test]
fn activated_lease_keeps_original_deadline_and_binds_without_post_publication_disk_reads() {
    let (_root, db, source) = fixture();
    publish(&db, 2);
    let final_io = Arc::new(std::sync::Mutex::new(None));
    let capture = final_io.clone();
    PUBLISHED.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move |db| {
            *capture.lock().unwrap() = Some(
                serde_json::to_value(db.resource_governor.device_io().snapshot().unwrap()).unwrap(),
            );
        }))
    });
    let original = Deadline::after(Duration::from_secs(3));
    let mut budget = ResourceBudget::new(65_536, 256 * 1024 * 1024, original);
    let active = db
        .activate_object_security_anchor(
            &principal(),
            &authority(),
            source.clone(),
            &mut budget,
            30_000,
        )
        .unwrap();
    assert_eq!(
        final_io.lock().unwrap().as_ref().unwrap(),
        &serde_json::to_value(db.resource_governor.device_io().snapshot().unwrap()).unwrap()
    );
    std::thread::sleep(original.remaining() + Duration::from_millis(5));
    assert!(matches!(
        active.verify_current(&db),
        Err(Error::DeadlineExceeded)
    ));
    db.current_active_object_security(&principal(), source, 30_000)
        .unwrap();
}
#[test]
fn actual_old_backup_and_a_longer_native_fork_cannot_overwrite_existing_independent_authority() {
    let (root, db, source) = fixture();
    db.checkpoint().unwrap();
    let backup = root.path().join("backup");
    db.backup(&backup).unwrap();
    publish(&db, 2);
    let original_native = db
        .activate_object_security_anchor(
            &principal(),
            &authority(),
            source.clone(),
            &mut work(),
            30_000,
        )
        .unwrap()
        .security_state(&db)
        .unwrap();
    let original = source
        .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap()
        .security;
    let fork = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    let fork_source = fork
        .open_object_security_anchor_source(
            &root.path().join("source"),
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    fork_source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(
        fork.activate_object_security_anchor(
            &principal(),
            &authority(),
            fork_source.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    let mut document: serde_json::Value = serde_json::from_str(
        fork.current_object_policy(&principal(), 30_000)
            .unwrap()
            .document(),
    )
    .unwrap();
    document["generation"] = serde_json::json!(2);
    fork.publish_object_policy(
        &principal(),
        "fork-p2",
        &ObjectPolicyPublishRequest {
            document: document.to_string(),
            expected_generation: Some(1),
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    publish(&fork, 3);
    assert!(
        fork.current_object_policy(&principal(), 30_000)
            .unwrap()
            .security_state(&fork)
            .unwrap()
            .generation()
            > original_native.generation()
    );
    fork_source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(
        fork.activate_object_security_anchor(
            &principal(),
            &authority(),
            fork_source.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    fork_source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(
        fork.bootstrap_object_security_anchor(
            &fork.trusted_host_security_anchor_bootstrap(),
            &principal(),
            &authority(),
            fork_source,
            &mut work(),
            30_000
        )
        .is_err()
    );
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert_eq!(
        source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .security,
        original
    );
    // Independent positive verification after bulk fork preparation and the
    // rejected writes, using its own original 30-second operation deadline.
    db.current_active_object_security(&principal(), source.clone(), 30_000)
        .unwrap()
        .verify_current(&db)
        .unwrap();
}
#[test]
fn source_bootstrap_is_explicit_and_foreign_database_authority_workspace_and_principal_are_rejected()
 {
    let (root, db, source) = fixture();
    let other_root = tempfile::tempdir().unwrap();
    let other = Database::open(test_config::bounded_database_fixture(other_root.path())).unwrap();
    assert!(
        other
            .initialize_object_security_anchor_source(
                &db.trusted_host_security_anchor_bootstrap(),
                &root.path().join("source"),
                &authority(),
                Duration::from_secs(30),
                &mut work()
            )
            .is_err()
    );
    assert!(
        other
            .activate_object_security_anchor(
                &principal(),
                &authority(),
                source.clone(),
                &mut work(),
                30_000
            )
            .is_err()
    );
    assert!(
        db.activate_object_security_anchor(
            &principal(),
            &ObjectSecurityAnchorAuthority::trusted_host("control-b").unwrap(),
            source.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    for (subject, workspace) in [("stranger", None), ("admin", Some("private"))] {
        let principal = ObjectPolicyPrincipal::authenticated(
            "tenant-a",
            subject,
            7,
            [0x51; 32],
            ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace,
            },
        )
        .unwrap();
        assert!(
            db.activate_object_security_anchor(
                &principal,
                &authority(),
                source.clone(),
                &mut work(),
                30_000
            )
            .is_err()
        );
    }
    let absent = root.path().join("absent");
    fs::create_dir(&absent).unwrap();
    fs::set_permissions(&absent, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        db.open_object_security_anchor_source(
            &absent,
            &authority(),
            Duration::from_secs(30),
            &mut work()
        )
        .is_err()
    );
    assert!(fs::read_dir(&absent).unwrap().next().is_none());
}
#[test]
fn interrupted_original_seed_is_resumed_without_overwriting_it_with_the_new_native_head() {
    let (root, db, source) = fixture();
    let source_path = root.path().join("source");
    let tenant = fs::read_dir(&source_path)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap();
    fs::remove_file(tenant.join("READY")).unwrap();
    fs::remove_file(tenant.join("HEAD")).unwrap();
    drop(source);
    publish(&db, 2);
    let source = db
        .open_object_security_anchor_source(
            &source_path,
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    assert!(
        matches!(db.bootstrap_object_security_anchor(&db.trusted_host_security_anchor_bootstrap(),&principal(),&authority(),source.clone(),&mut work(),30_000),Err(Error::CodedConflict {code,..}) if code=="OBJECT_SECURITY_ANCHOR_STAGED")
    );
    assert_eq!(
        source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation,
        1
    );
    db.activate_object_security_anchor(&principal(), &authority(), source, &mut work(), 30_000)
        .unwrap();
}
