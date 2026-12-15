use super::*;

#[test]
fn denied_targets_cannot_bypass_the_original_candidate_allowance() {
    let f = fixture();
    let mut g = grant();
    g.targets = Some(vec![target("unlabeled")]);
    let mut ctx = context(&f, g, options()).unwrap();
    let consume = ctx.work.remaining_candidates() - 1;
    ctx.work.consume_candidates(consume).unwrap();
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled")),
        Err(Error::Forbidden)
    ));
    assert!(
        matches!(f.db.resource_with_security_context(&mut ctx,&target("labeled")),
        Err(Error::Backpressure {code,..}) if code=="SECURITY_QUERY_BUDGET")
    );
}

#[test]
fn resource_bound_identity_grants_cannot_expand_to_other_authorized_objects() {
    let f = fixture();
    let mut allowed = grant();
    allowed.targets = Some(vec![target("labeled")]);
    let mut ctx = context(&f, allowed, options()).unwrap();
    f.db.resource_with_security_context(&mut ctx, &target("labeled"))
        .unwrap();
    let mut restricted = grant();
    restricted.targets = Some(vec![target("unlabeled")]);
    let mut ctx = context(&f, restricted, options()).unwrap();
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled")),
        Err(Error::Forbidden)
    ));
    let mut duplicate = grant();
    duplicate.targets = Some(vec![target("labeled"), target("labeled")]);
    assert!(matches!(
        context(&f, duplicate, options()),
        Err(Error::InvalidInput(_))
    ));
}

#[test]
fn readonly_backup_instance_can_issue_its_own_current_data_context_without_writes() {
    let f = fixture();
    let backup = f._root.path().join("readonly");
    f.db.backup(&backup).unwrap();
    let mut config = test_config::bounded_database_fixture(&backup);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(config).unwrap();
    let source = replica
        .open_object_security_anchor_source(
            &f._root.path().join("source"),
            &authority(),
            Duration::from_secs(30),
            &mut ResourceBudget::new(
                65_536,
                256 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
        )
        .unwrap();
    source
        .refresh_tenant(
            "tenant-a",
            &mut ResourceBudget::new(
                65_536,
                256 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
        )
        .unwrap();
    let head = replica.metrics().unwrap().commit_seq;
    let principal = f
        .issuer
        .issue("tenant-a", "reader", 7, [0x61; 32], grant())
        .unwrap();
    let mut ctx = replica
        .security_query_context(principal, authority(), source, options())
        .unwrap();
    let result = replica
        .resource_with_security_context(&mut ctx, &target("labeled"))
        .unwrap();
    assert_eq!(result.value(&replica).unwrap().id, "labeled");
    let receipt = ctx.witness.io.receipt().unwrap();
    assert_eq!(receipt.completed_write_bytes, 0);
    assert_eq!(receipt.completed_unclassified_bytes, 0);
    assert_eq!(replica.metrics().unwrap().commit_seq, head);
}

fn deny(db: &Database) {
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
        "deny",
        &ObjectLabelUpdateRequest {
            target: target("labeled"),
            expected_object_version: 1,
            expected_object_commit: 2,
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
pub(super) fn activate(f: &Fixture) {
    f.db.activate_object_security_anchor(
        &manager(),
        &authority(),
        f.source.clone(),
        &mut ResourceBudget::new(
            65_536,
            256 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        ),
        30_000,
    )
    .unwrap();
}
#[test]
fn historical_business_snapshot_uses_current_labels_and_revocation_rejects_old_result() {
    let f = fixture();
    let mut o = options();
    o.snapshot_seq = Some(2);
    let mut ctx = context(&f, grant(), o).unwrap();
    let result =
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .unwrap();
    assert_eq!(result.value(&f.db).unwrap().system_from, 2);
    deny(&f.db);
    assert!(result.value(&f.db).is_err());
    assert!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .is_err()
    );
    activate(&f);
    let mut current = context(&f, grant(), o).unwrap();
    assert!(matches!(
        f.db.resource_with_security_context(&mut current, &target("labeled")),
        Err(Error::Forbidden)
    ));
}
#[test]
fn revocation_after_actual_authority_read_cannot_publish_the_decoded_result() {
    let f = fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    resource::set_publish_hook(Box::new(|db| {
        std::thread::scope(|scope| scope.spawn(|| deny(db)).join().unwrap());
    }));
    assert!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .is_err()
    );
}

#[test]
fn field_only_policy_cannot_release_a_whole_resource_payload() {
    let f = fixture();
    let lease = f.db.current_object_policy(&manager(), 30_000).unwrap();
    let mut document: serde_json::Value = serde_json::from_str(lease.document()).unwrap();
    document["generation"] = serde_json::json!(2);
    document["rules"][1]["fields"] = serde_json::json!({"all":false,"names":["attributes.owner"]});
    f.db.publish_object_policy(
        &manager(),
        "field-policy",
        &ObjectPolicyPublishRequest {
            document: document.to_string(),
            expected_generation: Some(1),
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    activate(&f);
    let mut ctx = context(&f, grant(), options()).unwrap();
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled")),
        Err(Error::Forbidden)
    ));
}
#[test]
fn source_failure_and_same_head_recovery_never_revive_old_floor_witness() {
    let f = fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let result =
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .unwrap();
    let source = f._root.path().join("source");
    let head = fs::read_dir(&source)
        .unwrap()
        .filter_map(|e| e.ok())
        .find(|e| e.path().is_dir())
        .unwrap()
        .path()
        .join("HEAD");
    let saved = head.with_extension("saved");
    fs::rename(&head, &saved).unwrap();
    assert!(
        f.source
            .refresh_tenant(
                "tenant-a",
                &mut ResourceBudget::new(
                    65_536,
                    256 * 1024 * 1024,
                    Deadline::after(Duration::from_secs(30))
                )
            )
            .is_err()
    );
    assert!(result.value(&f.db).is_err());
    fs::rename(&saved, &head).unwrap();
    f.source
        .refresh_tenant(
            "tenant-a",
            &mut ResourceBudget::new(
                65_536,
                256 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
        )
        .unwrap();
    assert!(result.value(&f.db).is_err());
    let mut fresh = context(&f, grant(), options()).unwrap();
    f.db.resource_with_security_context(&mut fresh, &target("labeled"))
        .unwrap();
}
#[test]
fn actual_payload_limit_follows_authorization_and_budget_errors_release_memory() {
    let f = fixture();
    let before = f.db.resource_governor.retained_memory().usage().used;
    let mut tiny = options();
    tiny.maximum_io_bytes = 1;
    assert!(context(&f, grant(), tiny).is_err());
    assert_eq!(
        f.db.resource_governor.retained_memory().usage().used,
        before
    );
    let mut o = options();
    o.maximum_payload_bytes = 1;
    let mut denied = grant();
    denied.workspace = Some("wrong".into());
    let mut ctx = context(&f, denied, o).unwrap();
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled")),
        Err(Error::Forbidden)
    ));
    drop(ctx);
    let mut ctx = context(&f, grant(), o).unwrap();
    assert!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .is_err()
    );
    drop(ctx);
    assert_eq!(
        f.db.resource_governor.retained_memory().usage().used,
        before
    );
}
#[test]
fn shared_policy_work_deadline_and_identity_expiry_are_not_renewed() {
    let f = fixture();
    let mut o = options();
    o.maximum_policy_steps = 1;
    let mut ctx = context(&f, grant(), o).unwrap();
    assert!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .is_err()
    );
    assert!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .is_err()
    );
    let mut g = grant();
    g.expires_at = Deadline::after(Duration::ZERO);
    assert!(matches!(
        context(&f, g, options()),
        Err(Error::DeadlineExceeded)
    ));
    let mut expired = context(&f, grant(), options()).unwrap();
    Arc::get_mut(&mut expired.witness).unwrap().deadline = Deadline::after(Duration::ZERO);
    assert!(matches!(
        f.db.resource_with_security_context(&mut expired, &target("labeled")),
        Err(Error::DeadlineExceeded)
    ));
}

#[test]
fn maximum_object_batch_reuses_request_policy_work_without_expanding_default_budget() {
    let fixture = fixture_with_pre_anchor(|database| {
        let document = serde_json::json!({
            "format":"cognivium.object-policy.v1",
            "tenant":"tenant-a",
            "generation":2,
            "rules":[
                {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
                {"id":"read","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"sources":["ingest"],"owners":["owner-a"]},"fields":{"all":true,"names":[]}}
            ]
        })
        .to_string();
        database
            .publish_object_policy(
                &manager(),
                "prepared-batch-policy",
                &ObjectPolicyPublishRequest {
                    document,
                    expected_generation: Some(1),
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
    });
    let mut context = context(&fixture, grant(), options()).unwrap();
    let target = target("labeled");
    let targets = vec![target; cognivium_authenticated_map::MAXIMUM_BATCH_KEYS];
    let decisions = fixture
        .db
        .decide_query_object_fields_batch(&mut context, &targets, &["attr.small", "id"])
        .unwrap();
    assert_eq!(decisions.len(), targets.len());
    assert!(decisions.into_iter().all(|decision| decision));
}

#[test]
fn historical_resource_label_cannot_authorize_a_new_entity_kind_with_same_id() {
    let f = fixture_with_pre_anchor(|db| {
        let request:ResourceWriteRequest=serde_json::from_value(serde_json::json!({"id":"labeled","expected_version":1,"payload":{"kind":"entity","canonical_id":"urn:changed","entity_type":"test","state":"active"}})).unwrap();
        db.upsert_resource("tenant-a", "kind-change", &request)
            .unwrap();
    });
    let mut ctx = context(&f, grant(), options()).unwrap();
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled")),
        Err(Error::Forbidden)
    ));
    let mut old = options();
    old.snapshot_seq = Some(2);
    let mut historical = context(&f, grant(), old).unwrap();
    assert_eq!(
        f.db.resource_with_security_context(&mut historical, &target("labeled"))
            .unwrap()
            .value(&f.db)
            .unwrap()
            .version,
        1
    );
}
