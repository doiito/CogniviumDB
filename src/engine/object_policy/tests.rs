use super::*;

mod active;
mod boundaries;
mod compatibility;
#[cfg(feature = "fault-injection")]
mod faults;
mod hook_trust_transition;
mod hooks;
mod native_write_fence;
mod security;
use cognivium_common::SharedMemoryBudget;
use serde_json::json;

fn scope() -> ObjectPolicyRequestScope<'static> {
    ObjectPolicyRequestScope {
        agent: None,
        purpose: None,
        workspace: None,
    }
}

fn principal(tenant: &str, subject: &str, bootstrap: bool) -> ObjectPolicyPrincipal {
    if bootstrap {
        ObjectPolicyPrincipal::bootstrap(tenant, subject, 7, [0x51; 32], scope()).unwrap()
    } else {
        ObjectPolicyPrincipal::authenticated(tenant, subject, 7, [0x51; 32], scope()).unwrap()
    }
}

fn document(tenant: &str, generation: u64, subject: &str) -> String {
    json!({"format":"cognivium.object-policy.v1","tenant":tenant,"generation":generation,
        "rules":[{"id":"manage","effect":"allow","actions":[MANAGE_ACTION],
            "selector":{"subjects":[subject],"kinds":["security_policy"]},"fields":{"all":true,"names":[]}}]}).to_string()
}

fn request(
    tenant: &str,
    generation: u64,
    expected: Option<u64>,
    subject: &str,
) -> ObjectPolicyPublishRequest {
    ObjectPolicyPublishRequest {
        document: document(tenant, generation, subject),
        expected_generation: expected,
        deadline_ms: 30_000,
    }
}

pub(super) fn record(
    tenant: &str,
    generation: u64,
    expected: Option<u64>,
    seq: u64,
) -> IntegrationRecord {
    let doc = document(tenant, generation, "admin-a");
    let compiled = cognivium_policy::PolicySnapshot::from_json(doc.as_bytes()).unwrap();
    let publication = ObjectPolicyPublication {
        decode_owner: None,
        document: doc,
        generation,
        expected_generation: expected,
        digest: Digest::from_blake3_bytes(compiled.digest()),
        identity_generation: 7,
        context_digest: Digest::from_blake3_bytes([0x51; 32]),
        bootstrap_authority: expected.is_none(),
        request_agent: None,
        request_purpose: None,
        request_workspace: None,
    };
    let request_digest = validation::request_digest(tenant, "admin-a", &publication).unwrap();
    IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: seq,
        committed_at: 1_000,
        tenant_id: tenant.into(),
        idempotency_key: format!("policy-{generation}"),
        request_digest: Some(request_digest),
        hook_stamp: None,
        operation: IntegrationOperation::PublishObjectPolicy {
            publication: Box::new(publication),
        },
        audit: AuditEvent {
            id: "audit-a".into(),
            tenant_id: tenant.into(),
            action: "security.policy.publish".into(),
            subject: "admin-a".into(),
            object_ids: vec![identity(tenant)],
            outcome: "committed".into(),
            timestamp: 1_000,
            commit_seq: seq,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: "outbox-a".into(),
            tenant_id: tenant.into(),
            event_type: "security.policy.published".into(),
            aggregate_id: identity(tenant),
            created_at: 1_000,
            hook: None,
            commit_seq: seq,
        }),
    }
}

#[test]
fn published_creation_defaults_remain_digest_bound_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    let mut value: serde_json::Value =
        serde_json::from_str(&document("tenant-a", 1, "admin-a")).unwrap();
    value["create_defaults"] = json!({
        "classification":"internal",
        "source":"tenant-config",
        "labels":{"review":"pending"}
    });
    let request = ObjectPolicyPublishRequest {
        document: value.to_string(),
        expected_generation: None,
        deadline_ms: 30_000,
    };
    {
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        db.publish_object_policy(&admin, "defaults", &request)
            .unwrap();
        assert!(
            db.publish_object_policy(&admin, "defaults", &request)
                .unwrap()
                .idempotent_replay
        );
    }
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let lease = db.current_object_policy(&admin, 30_000).unwrap();
    assert_eq!(lease.document(), request.document);
    let parsed = cognivium_policy::PolicySnapshot::from_json(lease.document().as_bytes()).unwrap();
    assert_eq!(parsed.digest(), lease.digest());
    assert_eq!(
        db.object_policy_state()
            .unwrap()
            .object_policies
            .watermark("tenant-a")
            .unwrap()
            .unwrap()
            .creation_defaults_digest,
        parsed.creation_defaults_digest()
    );
    let defaults = parsed
        .derive_create_labels("writer-a", Some("workspace-a"))
        .unwrap();
    assert_eq!(defaults.owner(), "writer-a");
    assert_eq!(defaults.workspace(), Some("workspace-a"));
    assert_eq!(defaults.classification(), "internal");
    assert_eq!(defaults.source(), "tenant-config");
}

#[test]
fn published_relationship_selectors_survive_restart_and_keep_direction() {
    use cognivium_policy::{
        EvaluationBudget, ObjectKind, RelationshipDirection, RelationshipView, RequestContext,
        ResourceView,
    };

    let root = tempfile::tempdir().unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    let mut value: serde_json::Value =
        serde_json::from_str(&document("tenant-a", 1, "admin-a")).unwrap();
    value["rules"].as_array_mut().unwrap().extend([
        json!({"id":"claims","effect":"allow","actions":["resource.read"],
            "selector":{"kinds":["claim"]},"fields":{"all":true,"names":[]}}),
        json!({"id":"subject-outgoing","effect":"allow","actions":["resource.read"],
            "selector":{"kinds":["relationship"],"relationship_types":["subject"],
                "relationship_directions":["outgoing"]},
            "fields":{"all":true,"names":[]}}),
    ]);
    let request = ObjectPolicyPublishRequest {
        document: value.to_string(),
        expected_generation: None,
        deadline_ms: 30_000,
    };
    {
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        db.publish_object_policy(&admin, "typed", &request).unwrap();
    }
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let lease = db.current_object_policy(&admin, 30_000).unwrap();
    assert_eq!(lease.document(), request.document);
    let policy = cognivium_policy::PolicySnapshot::from_json(lease.document().as_bytes()).unwrap();
    assert_eq!(policy.digest(), lease.digest());

    let capabilities = BTreeSet::from(["resource.read".to_owned()]);
    let labels = BTreeMap::new();
    let query = RequestContext {
        tenant: "tenant-a",
        subject: "reader",
        agent: None,
        purpose: None,
        workspace: None,
        action: "resource.read",
        capabilities: &capabilities,
        policy_generation: 1,
    };
    let resource = |id, kind| ResourceView {
        tenant: "tenant-a",
        id,
        kind,
        workspace: None,
        owner: None,
        classification: None,
        source: None,
        labels: &labels,
    };
    let source = resource("claim-a", ObjectKind::Claim);
    let target = resource("claim-b", ObjectKind::Claim);
    let mut relation = RelationshipView {
        object: resource("relation-a", ObjectKind::Relationship),
        relationship_type: "subject",
        direction: RelationshipDirection::Outgoing,
        traversal_from: (ObjectKind::Claim, "claim-a"),
        source: (ObjectKind::Claim, "claim-a"),
        target: (ObjectKind::Claim, "claim-b"),
    };
    let budget =
        || EvaluationBudget::new(100_000, std::time::Instant::now() + Duration::from_secs(5));
    policy
        .authorize_relationship(&query, &relation, &source, &target, &mut budget())
        .unwrap();
    relation.direction = RelationshipDirection::Incoming;
    relation.traversal_from = relation.target;
    assert_eq!(
        policy
            .authorize_relationship(&query, &relation, &source, &target, &mut budget())
            .unwrap_err(),
        cognivium_policy::PolicyError::AccessDenied
    );
}

#[test]
fn policy_publication_is_atomic_authorized_idempotent_and_reads_disk_source() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    let req = request("tenant-a", 1, None, "admin-a");
    for key in [" key", "key\n", ""] {
        assert!(matches!(
            db.publish_object_policy(&admin, key, &req),
            Err(Error::InvalidInput(_))
        ));
    }
    let first = db.publish_object_policy(&admin, "first", &req).unwrap();
    assert_eq!((first.version, first.commit_seq), (1, 1));
    assert!(
        db.publish_object_policy(&admin, "first", &req)
            .unwrap()
            .idempotent_replay
    );
    let lease = db.current_object_policy(&admin, 30_000).unwrap();
    assert_eq!((lease.generation(), lease.commit_seq()), (1, 1));
    assert_eq!(lease.document(), req.document);
    let audit = db.audit("tenant-a", 0, 10).unwrap();
    assert_eq!(audit.len(), 1);
    assert_eq!(audit[0].subject, "admin-a");
    assert_eq!(audit[0].action, "security.policy.publish");
    assert_eq!(db.outbox("tenant-a", 0, 10).unwrap().len(), 1);
    assert_eq!(db.verify().unwrap().commit_seq, 1);
    assert!(matches!(
        db.current_object_policy(&principal("tenant-b", "admin-a", false), 30_000),
        Err(Error::Forbidden)
    ));
}

#[test]
fn bootstrap_tenant_scope_generation_and_input_fail_before_any_commit() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let req = request("tenant-a", 1, None, "admin-a");
    assert!(matches!(
        db.publish_object_policy(
            &principal("tenant-a", "admin-a", false),
            "no-bootstrap",
            &req
        ),
        Err(Error::Forbidden)
    ));
    let admin = principal("tenant-a", "admin-a", true);
    assert!(matches!(
        db.publish_object_policy(&admin, "foreign", &request("tenant-b", 1, None, "admin-a")),
        Err(Error::Forbidden)
    ));
    let restricted = ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            workspace: Some("workspace-a"),
            ..scope()
        },
    )
    .unwrap();
    assert!(matches!(
        db.publish_object_policy(&restricted, "workspace", &req),
        Err(Error::Forbidden)
    ));
    let mut bad = req.clone();
    bad.deadline_ms = 30_001;
    assert!(matches!(
        db.publish_object_policy(&admin, "deadline", &bad),
        Err(Error::InvalidInput(_))
    ));
    bad = req.clone();
    bad.document = "{}".into();
    assert!(matches!(
        db.publish_object_policy(&admin, "malformed", &bad),
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        db.publish_object_policy(
            &admin,
            "wrong-previous",
            &request("tenant-a", 2, Some(1), "admin-a")
        ),
        Err(Error::Conflict(_))
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, 0);
    db.publish_object_policy(&admin, "first", &req).unwrap();
    for next in [
        request("tenant-a", 1, Some(1), "admin-a"),
        request("tenant-a", 2, None, "admin-a"),
        request("tenant-a", 3, Some(2), "admin-a"),
    ] {
        assert!(matches!(
            db.publish_object_policy(&admin, "bad-generation", &next),
            Err(Error::Conflict(_))
        ));
    }
    assert_eq!(db.state.read().unwrap().commit_seq, 1);
}

#[test]
fn revocation_applies_before_replay_and_bootstrap_does_not_override_current_policy() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let a = principal("tenant-a", "admin-a", true);
    let first = request("tenant-a", 1, None, "admin-a");
    db.publish_object_policy(&a, "first", &first).unwrap();
    db.publish_object_policy(&a, "revoke-a", &request("tenant-a", 2, Some(1), "admin-b"))
        .unwrap();
    assert!(matches!(
        db.publish_object_policy(&a, "first", &first),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.publish_object_policy(&a, "override", &request("tenant-a", 3, Some(2), "admin-a")),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.current_object_policy(&a, 30_000),
        Err(Error::Forbidden)
    ));
    let b = principal("tenant-a", "admin-b", false);
    assert_eq!(
        db.current_object_policy(&b, 30_000).unwrap().generation(),
        2
    );
    db.publish_object_policy(&b, "b-next", &request("tenant-a", 3, Some(2), "admin-b"))
        .unwrap();
    assert_eq!(db.verify().unwrap().commit_seq, 3);
}

#[test]
fn exact_request_replay_binds_subject_generation_and_authenticated_scope() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let a = principal("tenant-a", "admin-a", true);
    let req = request("tenant-a", 1, None, "admin-a");
    db.publish_object_policy(&a, "key", &req).unwrap();
    let changed =
        ObjectPolicyPrincipal::bootstrap("tenant-a", "admin-a", 8, [0x51; 32], scope()).unwrap();
    assert!(matches!(
        db.publish_object_policy(&changed, "key", &req),
        Err(Error::Conflict(_))
    ));
    let changed =
        ObjectPolicyPrincipal::bootstrap("tenant-a", "admin-a", 7, [0x52; 32], scope()).unwrap();
    assert!(matches!(
        db.publish_object_policy(&changed, "key", &req),
        Err(Error::Conflict(_))
    ));
    let scoped = ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            purpose: Some("rotate"),
            ..scope()
        },
    )
    .unwrap();
    assert!(matches!(
        db.publish_object_policy(&scoped, "key", &req),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        db.publish_object_policy(&a, "key", &request("tenant-a", 2, Some(1), "admin-a")),
        Err(Error::Conflict(_))
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, 1);
}

#[test]
fn purpose_and_agent_constraints_are_retained_for_current_management_authorization() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let mut req = request("tenant-a", 1, None, "admin-a");
    let mut doc: serde_json::Value = serde_json::from_str(&req.document).unwrap();
    doc["rules"][0]["selector"]["purposes"] = json!(["rotate"]);
    doc["rules"][0]["selector"]["agents"] = json!(["operator-a"]);
    req.document = doc.to_string();
    let scoped = ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            purpose: Some("rotate"),
            agent: Some("operator-a"),
            workspace: None,
        },
    )
    .unwrap();
    db.publish_object_policy(&scoped, "first", &req).unwrap();
    assert!(matches!(
        db.current_object_policy(&principal("tenant-a", "admin-a", true), 30_000),
        Err(Error::Forbidden)
    ));
    db.current_object_policy(&scoped, 30_000).unwrap();
}

#[test]
fn prepared_catalog_owns_allocations_and_rejects_stale_or_modified_records() {
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let mut catalog = PolicyCatalog::with_parent(&memory);
    let a = record("tenant-a", 1, None, 1);
    let prepared = catalog.prepare(&a).unwrap();
    assert!(memory.usage().used > 0);
    drop(prepared);
    assert_eq!(memory.usage().used, 0);
    assert!(catalog.watermark("tenant-a").unwrap().is_none());
    let prepared = catalog.prepare(&a).unwrap();
    let mut changed = a.clone();
    changed.audit.id = "different-audit".into();
    assert!(catalog.apply(prepared, &changed).is_err());
    assert_eq!(memory.usage().used, 0);
    let prepared_a = catalog.prepare(&a).unwrap();
    let b = record("tenant-b", 1, None, 2);
    let prepared_b = catalog.prepare(&b).unwrap();
    catalog.apply(prepared_b, &b).unwrap();
    assert!(catalog.apply(prepared_a, &a).is_err());
    assert!(catalog.watermark("tenant-a").unwrap().is_none());
    assert!(catalog.watermark("tenant-b").unwrap().is_some());
    drop(catalog);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn memory_rejection_is_before_wal_and_recovery_uses_the_shared_parent() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let parent = db.resource_governor.retained_memory();
    let before = parent.usage().used;
    let held = parent.reserve(parent.usage().limit - before).unwrap();
    assert!(matches!(
        db.publish_object_policy(
            &principal("tenant-a", "admin-a", true),
            "memory",
            &request("tenant-a", 1, None, "admin-a")
        ),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, 0);
    drop(held);
    assert_eq!(parent.usage().used, before);
    db.publish_object_policy(
        &principal("tenant-a", "admin-a", true),
        "memory",
        &request("tenant-a", 1, None, "admin-a"),
    )
    .unwrap();
    drop(db);
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let parent = db.resource_governor.retained_memory();
    let state = db.state.read().unwrap();
    assert!(state.object_policies.parent_memory.shares_account(parent));
    assert!(parent.usage().used > before);
}

#[test]
fn altered_source_metadata_audit_outbox_and_identity_are_rejected_by_replay() {
    let base = record("tenant-a", 1, None, 1);
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    for case in 0..10 {
        let mut value = serde_json::to_value(&base).unwrap();
        match case {
            0 => value["operation"]["publication"]["digest"]["value"] = json!("f".repeat(64)),
            1 => value["operation"]["publication"]["generation"] = json!(2),
            2 => value["operation"]["publication"]["identity_generation"] = json!(0),
            3 => {
                value["operation"]["publication"]["context_digest"]["algorithm"] = json!("unknown")
            }
            4 => value["audit"]["subject"] = json!("forged-subject"),
            5 => value["audit"]["action"] = json!("other"),
            6 => value["outbox"] = serde_json::Value::Null,
            7 => value["outbox"]["aggregate_id"] = json!("other"),
            8 => value["tenant_id"] = json!("tenant-b"),
            9 => value["request_digest"] = json!("0".repeat(64)),
            _ => unreachable!(),
        }
        let record: IntegrationRecord = serde_json::from_value(value).unwrap();
        let catalog = PolicyCatalog::with_parent(&memory);
        assert!(catalog.prepare(&record).is_err(), "case {case}");
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn policy_current_generation_survives_wal_checkpoint_pack_tail_and_backup_restore() {
    for checkpoint in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = test_config::bounded_database_fixture(root.path());
        let db = Database::open(config.clone()).unwrap();
        let admin = principal("tenant-a", "admin-a", true);
        db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
            .unwrap();
        if checkpoint {
            assert_eq!(db.checkpoint().unwrap().retention_anchor, 1);
        }
        db.publish_object_policy(&admin, "next", &request("tenant-a", 4, Some(1), "admin-a"))
            .unwrap();
        let backup_parent = tempfile::tempdir().unwrap();
        let backup = backup_parent.path().join("policy-backup");
        assert_eq!(db.backup(&backup).unwrap().commit_seq, 2);
        drop(db);
        let reopened = Database::open(config).unwrap();
        assert_eq!(
            reopened
                .current_object_policy(&admin, 30_000)
                .unwrap()
                .generation(),
            4
        );
        assert_eq!(reopened.verify().unwrap().commit_seq, 2);
        if checkpoint {
            assert_eq!(reopened.recovery_stats.recovery_pack_records, 1);
            assert_eq!(reopened.recovery_stats.retained_wal_records, 1);
        }
        let restored = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
        assert_eq!(
            restored
                .current_object_policy(&admin, 30_000)
                .unwrap()
                .generation(),
            4
        );
        assert_eq!(restored.verify().unwrap().commit_seq, 2);
        assert!(matches!(
            restored.publish_object_policy(
                &admin,
                "rollback",
                &request("tenant-a", 2, Some(4), "admin-a")
            ),
            Err(Error::Conflict(_))
        ));
    }
}

#[test]
fn request_schema_and_principal_are_closed_redacted_and_bounded() {
    let mut req = serde_json::to_value(request("tenant-a", 1, None, "private-subject")).unwrap();
    req["actor"] = json!("forged-subject");
    assert!(serde_json::from_value::<ObjectPolicyPublishRequest>(req).is_err());
    assert!(
        ObjectPolicyPrincipal::bootstrap("tenant-a", "admin-a", 0, [0x51; 32], scope()).is_err()
    );
    assert!(ObjectPolicyPrincipal::bootstrap("tenant-a", "admin-a", 7, [0; 32], scope()).is_err());
    let principal = principal("tenant-a", "private-subject", true);
    for debug in [
        format!("{principal:?}"),
        format!("{:?}", request("tenant-a", 1, None, "private-subject")),
    ] {
        assert!(!debug.contains("private-subject"));
    }
    let mut record = serde_json::to_value(record("tenant-a", 1, None, 1)).unwrap();
    record["operation"]["publication"]["context_digest"]["unexpected"] = json!(true);
    assert!(serde_json::from_value::<IntegrationRecord>(record).is_err());
}
