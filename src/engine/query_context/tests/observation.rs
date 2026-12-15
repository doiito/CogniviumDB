use super::*;

fn observation_fixture() -> (Fixture, String) {
    let (f, targets) = object_authorization::all_kinds_fixture();
    let id = targets
        .into_iter()
        .find(|(t, _, _)| t.kind == ObjectKind::Observation)
        .unwrap()
        .0
        .id;
    (f, id)
}

fn payload_bytes(object: &Observation) -> usize {
    #[derive(Serialize)]
    struct Envelope<'a> {
        version: u32,
        object: &'a Observation,
    }
    serde_json::to_vec(&Envelope { version: 1, object })
        .unwrap()
        .len()
}

#[test]
fn observation_point_uses_durable_authority_and_retains_owner_until_last_result() {
    let (f, id) = observation_fixture();
    let baseline = f.db.metrics().unwrap().query_result_memory.used;
    let original = f.db.test_current_observation(&id).unwrap().input.text;
    f.db.state
        .write()
        .unwrap()
        .knowledge
        .observations
        .get_mut(&id)
        .unwrap()
        .tenant_id = "untrusted-resident-metadata".into();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let point =
        f.db.observation_with_security_context(&mut ctx, &id)
            .unwrap();
    assert_eq!(point.value(&f.db).unwrap().input.text, original);
    assert_eq!(point.value(&f.db).unwrap().tenant_id, "tenant-a");
    assert!(!format!("{point:?}").contains(&id));
    drop(ctx);
    assert!(f.db.metrics().unwrap().query_result_memory.used > baseline);
    assert!(point.value(&f.db).is_ok());
    drop(point);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, baseline);
}

#[test]
fn observation_denied_missing_scope_and_target_filters_precede_business_point() {
    let (f, id) = observation_fixture();
    for (id, g) in [
        ("absent-observation", grant()),
        (
            id.as_str(),
            QueryIdentityGrant {
                workspace: Some("other".into()),
                ..grant()
            },
        ),
        (
            id.as_str(),
            QueryIdentityGrant {
                targets: Some(vec![target("labeled")]),
                ..grant()
            },
        ),
    ] {
        let mut ctx = context(&f, g, options()).unwrap();
        let calls = authority::observation_point_calls();
        assert!(matches!(
            f.db.observation_with_security_context(&mut ctx, id),
            Err(Error::Forbidden)
        ));
        assert_eq!(authority::observation_point_calls(), calls);
    }
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn observation_payload_admission_has_an_exact_boundary_and_refunds_failure() {
    let (f, id) = observation_fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let point =
        f.db.observation_with_security_context(&mut ctx, &id)
            .unwrap();
    let exact = payload_bytes(point.value(&f.db).unwrap());
    drop(point);
    drop(ctx);
    for (maximum, succeeds) in [(exact, true), (exact - 1, false)] {
        let mut o = options();
        o.maximum_payload_bytes = maximum;
        let mut ctx = context(&f, grant(), o).unwrap();
        let result = f.db.observation_with_security_context(&mut ctx, &id);
        assert_eq!(result.is_ok(), succeeds, "maximum={maximum}: {result:?}");
        drop(result);
        drop(ctx);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    }
}

#[test]
fn observation_authority_decoder_and_io_have_exact_one_short_boundaries() {
    let (f, id) = observation_fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let point =
        f.db.observation_with_security_context(&mut ctx, &id)
            .unwrap();
    let payload = payload_bytes(point.value(&f.db).unwrap());
    let exact = payload * 256 + 16 * 1024;
    drop(point);
    scoped(&ctx.witness.io, || {
        let snapshot = authority::AuthorityRepository::capture_authority(
            &f.db.storage,
            ctx.witness.authorization_head,
            ctx.snapshot,
        )?;
        let _input = ctx.memory.reserve(payload + 4096).map_err(budget_error)?;
        for (cap, io, succeeds) in [
            (exact - 1, payload, false),
            (exact, payload - 1, false),
            (exact, payload, true),
        ] {
            let memory = ctx.memory.child(cap);
            let mut work = ResourceBudget::new(1, io as u64, options().deadline);
            let result = snapshot.observation_bounded("tenant-a", &id, payload, &mut work, &memory);
            assert_eq!(result.is_ok(), succeeds, "cap={cap}, io={io}");
            if succeeds {
                assert_eq!(memory.usage().used, exact);
            }
            drop(result);
            assert_eq!(memory.usage().used, 0);
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn observation_current_only_rows_candidates_and_id_validation_precede_payload() {
    let (f, id) = observation_fixture();
    let mut historical = options();
    historical.snapshot_seq = Some(1);
    let mut ctx = context(&f, grant(), historical).unwrap();
    let calls = authority::observation_point_calls();
    assert!(
        f.db.observation_with_security_context(&mut ctx, &id)
            .is_err()
    );
    assert_eq!(authority::observation_point_calls(), calls);
    for mode in 0..2 {
        let mut ctx = context(&f, grant(), options()).unwrap();
        if mode == 0 {
            ctx.remaining_rows = 0;
        } else {
            let remaining = ctx.work.remaining_candidates();
            ctx.work.consume_candidates(remaining).unwrap();
        }
        assert!(matches!(
            f.db.observation_with_security_context(&mut ctx, &id),
            Err(Error::Backpressure { .. })
        ));
        assert_eq!(authority::observation_point_calls(), calls);
    }
    let mut ctx = context(&f, grant(), options()).unwrap();
    for id in ["", " invalid", "line\nbreak"] {
        assert!(matches!(
            f.db.observation_with_security_context(&mut ctx, id),
            Err(Error::InvalidInput(_))
        ));
    }
    assert_eq!(authority::observation_point_calls(), calls);
}

#[test]
fn observation_identity_failure_during_publish_and_after_result_never_revives() {
    let (f, id) = observation_fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let issuer = f.issuer.clone();
    super::super::observation::set_publish_hook(Box::new(move |_| {
        assert!(issuer.invalidate());
    }));
    assert!(matches!(
        f.db.observation_with_security_context(&mut ctx, &id),
        Err(Error::Forbidden)
    ));
    drop(ctx);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    assert!(f.issuer.recover());
    let mut ctx = context(&f, grant(), options()).unwrap();
    let point =
        f.db.observation_with_security_context(&mut ctx, &id)
            .unwrap();
    assert!(f.issuer.invalidate());
    assert!(f.issuer.recover());
    assert!(matches!(point.value(&f.db), Err(Error::Forbidden)));
    drop(point);
    drop(ctx);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn observation_unlabeled_actual_object_and_foreign_principal_never_read_payload() {
    let mut id = String::new();
    let f = fixture_with_pre_anchor(|db| {
        let input: ObservationInput = serde_json::from_value(serde_json::json!({
            "subject":"entity:unlabeled", "predicate":"state", "confidence":0.7,
            "object":{"type":"string","value":"review"},
            "evidence":{"artifact_uri":"urn:unlabeled","content_hash":"sha256:unlabeled","locator":"line:1","trust":0.99}
        })).unwrap();
        id = db
            .ingest("tenant-a", "unlabeled-observation", input)
            .unwrap()
            .external_observation_id;
    });
    let mut ctx = context(&f, grant(), options()).unwrap();
    let calls = authority::observation_point_calls();
    assert!(matches!(
        f.db.observation_with_security_context(&mut ctx, &id),
        Err(Error::Forbidden)
    ));
    assert_eq!(authority::observation_point_calls(), calls);
    let foreign = f
        .issuer
        .issue("tenant-b", "reader", 7, [0x61; 32], grant())
        .unwrap();
    assert!(
        f.db.security_query_context(foreign, authority(), f.source.clone(), options())
            .is_err()
    );
    assert_eq!(authority::observation_point_calls(), calls);
}

#[test]
fn observation_field_only_policy_and_exhausted_policy_work_precede_business_point() {
    let (f, id) = observation_fixture();
    let mut o = options();
    o.maximum_policy_steps = 1;
    let mut ctx = context(&f, grant(), o).unwrap();
    let calls = authority::observation_point_calls();
    assert!(
        f.db.observation_with_security_context(&mut ctx, &id)
            .is_err()
    );
    assert_eq!(authority::observation_point_calls(), calls);
    drop(ctx);
    let current = f.db.current_object_policy(&manager(), 30_000).unwrap();
    let mut document: serde_json::Value = serde_json::from_str(current.document()).unwrap();
    document["generation"] = serde_json::json!(2);
    document["rules"][1]["fields"] = serde_json::json!({"all":false,"names":["id"]});
    f.db.publish_object_policy(
        &manager(),
        "observation-fields-only",
        &ObjectPolicyPublishRequest {
            document: document.to_string(),
            expected_generation: Some(1),
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    boundaries::activate(&f);
    let mut ctx = context(&f, grant(), options()).unwrap();
    assert!(matches!(
        f.db.observation_with_security_context(&mut ctx, &id),
        Err(Error::Forbidden)
    ));
    assert_eq!(authority::observation_point_calls(), calls);
}

#[test]
fn observation_original_deadline_and_credential_expiry_never_renew() {
    let (f, id) = observation_fixture();
    let mut g = grant();
    g.expires_at = Deadline::after(Duration::ZERO);
    assert!(matches!(
        context(&f, g, options()),
        Err(Error::DeadlineExceeded)
    ));
    let mut ctx = context(&f, grant(), options()).unwrap();
    Arc::get_mut(&mut ctx.witness).unwrap().deadline = Deadline::after(Duration::ZERO);
    let calls = authority::observation_point_calls();
    assert!(matches!(
        f.db.observation_with_security_context(&mut ctx, &id),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(authority::observation_point_calls(), calls);
}

#[test]
fn observation_checkpoint_backup_readonly_reopen_uses_its_own_instance_without_writes() {
    let (f, id) = observation_fixture();
    let mut original_context = context(&f, grant(), options()).unwrap();
    let original =
        f.db.observation_with_security_context(&mut original_context, &id)
            .unwrap();
    f.db.checkpoint().unwrap();
    let backup = f._root.path().join("observation-backup");
    f.db.backup(&backup).unwrap();
    let mut config = test_config::bounded_database_fixture(&backup);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(config).unwrap();
    let result = original.value(&replica).map(|_| ());
    assert!(
        matches!(&result, Err(Error::CodedConflict { code, .. }) if code == "OBJECT_POLICY_DATABASE_MISMATCH"),
        "instance rejection: {result:?}"
    );
    let budget = || {
        ResourceBudget::new(
            65_536,
            256 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        )
    };
    let source = replica
        .open_object_security_anchor_source(
            &f._root.path().join("source"),
            &authority(),
            Duration::from_secs(30),
            &mut budget(),
        )
        .unwrap();
    source.refresh_tenant("tenant-a", &mut budget()).unwrap();
    let principal = f
        .issuer
        .issue("tenant-a", "reader", 7, [0x61; 32], grant())
        .unwrap();
    let head = replica.metrics().unwrap().commit_seq;
    let mut ctx = replica
        .security_query_context(principal, authority(), source, options())
        .unwrap();
    let point = replica
        .observation_with_security_context(&mut ctx, &id)
        .unwrap();
    assert_eq!(
        point.value(&replica).unwrap().input.text,
        original.value(&f.db).unwrap().input.text
    );
    let receipt = ctx.witness.io.receipt().unwrap();
    assert_eq!(receipt.completed_write_bytes, 0);
    assert_eq!(receipt.completed_unclassified_bytes, 0);
    assert_eq!(replica.metrics().unwrap().commit_seq, head);
    drop(point);
    drop(ctx);
    assert_eq!(replica.metrics().unwrap().query_result_memory.used, 0);
}

fn deny_observation(db: &Database, id: &str) {
    let commit = db.state.read().unwrap().knowledge.observations[id].commit_seq;
    let principal = ObjectLabelPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [0x51; 32],
        ObjectLabelCapabilities {
            read: false,
            manage: true,
        },
        ObjectLabelRequestScope {
            context: ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
            constraints: ObjectLabelConstraints::default(),
            expires_at: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    db.update_object_labels(
        &principal,
        "deny-observation",
        &ObjectLabelUpdateRequest {
            target: ObjectLabelTarget {
                kind: ObjectKind::Observation,
                id: id.into(),
            },
            expected_object_version: commit,
            expected_object_commit: commit,
            expected_revision: Some(1),
            metadata: ObjectLabelMetadata {
                workspace: Some("space-a".into()),
                owner: Some("owner-a".into()),
                classification: Some("private".into()),
                source: Some("ingest".into()),
                labels: BTreeMap::new(),
                denied: true,
            },
            deadline_ms: 30_000,
        },
    )
    .unwrap();
}

#[test]
fn observation_trusted_label_revocation_invalidates_decoded_result_and_future_payload_read() {
    for during_publish in [false, true] {
        let (f, id) = observation_fixture();
        let mut ctx = context(&f, grant(), options()).unwrap();
        if during_publish {
            let revoked_id = id.clone();
            super::super::observation::set_publish_hook(Box::new(move |db| {
                std::thread::scope(|scope| {
                    scope
                        .spawn(|| deny_observation(db, &revoked_id))
                        .join()
                        .unwrap()
                });
            }));
            let result =
                f.db.observation_with_security_context(&mut ctx, &id)
                    .map(|_| ());
            assert!(
                matches!(&result, Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_GENERATION_CHANGED"),
                "publication revocation: {result:?}"
            );
        } else {
            let point =
                f.db.observation_with_security_context(&mut ctx, &id)
                    .unwrap();
            deny_observation(&f.db, &id);
            let result = point.value(&f.db).map(|_| ());
            assert!(
                matches!(&result, Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_GENERATION_CHANGED"),
                "result revocation: {result:?}"
            );
        }
        drop(ctx);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
        boundaries::activate(&f);
        let mut fresh = context(&f, grant(), options()).unwrap();
        let calls = authority::observation_point_calls();
        assert!(matches!(
            f.db.observation_with_security_context(&mut fresh, &id),
            Err(Error::Forbidden)
        ));
        assert_eq!(authority::observation_point_calls(), calls);
    }
}
