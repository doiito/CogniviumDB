use super::*;
use serde_json::json;
pub(in crate::engine) mod atomic_create;
mod boundaries;
mod compatibility;
mod constraints;
mod decision_epoch;
#[cfg(feature = "fault-injection")]
mod faults;
mod recovery;
mod replication;
mod security;
mod security_anchor;
pub(in crate::engine) mod wire;

fn scope(workspace: Option<&str>) -> ObjectPolicyRequestScope<'_> {
    ObjectPolicyRequestScope {
        agent: None,
        purpose: None,
        workspace,
    }
}
fn label_scope(workspace: Option<&str>) -> ObjectLabelRequestScope<'_> {
    ObjectLabelRequestScope {
        context: scope(workspace),
        constraints: ObjectLabelConstraints::default(),
        expires_at: Deadline::after(Duration::from_secs(600)),
    }
}

#[test]
fn authenticated_map_failures_keep_fixed_operational_classes() {
    use cognivium_authenticated_map::MapError;

    for (source, expected) in [
        (MapError::InvalidNode, "authenticated node is invalid"),
        (MapError::InvalidProof, "authenticated proof is invalid"),
        (MapError::BoundaryExceeded, "proof exceeds its boundary"),
        (MapError::SourceUnavailable, "node source is unavailable"),
        (MapError::Unsupported, "node source is unsupported"),
    ] {
        assert!(matches!(
            map_error(source),
            Error::Corruption { reason, .. } if reason.contains(expected)
        ));
    }
    assert!(matches!(
        map_error(MapError::DeadlineExceeded),
        Error::DeadlineExceeded
    ));
    assert!(matches!(
        map_error(MapError::MemoryBudgetExceeded),
        Error::Backpressure { code, .. } if code == "OBJECT_LABEL_MEMORY"
    ));
    assert!(matches!(
        map_error(MapError::WorkBudgetExceeded),
        Error::Backpressure { code, .. } if code == "OBJECT_LABEL_BUDGET"
    ));
}
fn admin() -> ObjectLabelPrincipal {
    ObjectLabelPrincipal::bootstrap("tenant-a", "label-admin", 7, [0x51; 32], label_scope(None))
        .unwrap()
}
fn reader(subject: &str, workspace: Option<&str>) -> ObjectLabelPrincipal {
    ObjectLabelPrincipal::authenticated(
        "tenant-a",
        subject,
        7,
        [0x51; 32],
        ObjectLabelCapabilities {
            read: true,
            manage: true,
        },
        label_scope(workspace),
    )
    .unwrap()
}
fn policy(db: &Database, generation: u64, expected: Option<u64>, allow_admin: bool) {
    let mut rules = vec![
        json!({"id":"policy-admin","effect":"allow","actions":["security.policy.manage"],"selector":{"subjects":["operator"],"kinds":["security_policy"]},"fields":{"all":true,"names":[]}}),
        json!({"id":"workspace-manager","effect":"allow","actions":[MANAGE_ACTION,READ_ACTION],"selector":{"subjects":["manager"],"workspaces":["A"]},"fields":{"all":true,"names":[]}}),
    ];
    if allow_admin {
        rules.push(json!({"id":"labels-admin","effect":"allow","actions":[MANAGE_ACTION,READ_ACTION],"selector":{"subjects":["label-admin"]},"fields":{"all":true,"names":[]}}));
    }
    let principal =
        ObjectPolicyPrincipal::bootstrap("tenant-a", "operator", 7, [0x51; 32], scope(None))
            .unwrap();
    let document=json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":generation,"rules":rules}).to_string();
    db.publish_object_policy(
        &principal,
        &format!("policy-{generation}"),
        &ObjectPolicyPublishRequest {
            document,
            expected_generation: expected,
            deadline_ms: 30_000,
        },
    )
    .unwrap();
}
fn resource(db: &Database, expected: Option<u64>) -> ManagedWriteResponse {
    let request=serde_json::from_value(json!({"id":"r","expected_version":expected,"payload":{"kind":"resource","iri":"urn:r","scope":"test"},
        "attributes":{"owner":"attacker","workspace":"B","classification":"public","labels":{"bypass":"true"}}})).unwrap();
    db.upsert_resource("tenant-a", &format!("business-{expected:?}"), &request)
        .unwrap()
}
fn request(
    version: u64,
    commit: u64,
    revision: Option<u64>,
    denied: bool,
) -> ObjectLabelUpdateRequest {
    ObjectLabelUpdateRequest {
        target: ObjectLabelTarget {
            kind: ObjectKind::Resource,
            id: "r".into(),
        },
        expected_object_version: version,
        expected_object_commit: commit,
        expected_revision: revision,
        metadata: ObjectLabelMetadata {
            workspace: Some("A".into()),
            owner: Some("issuer:user".into()),
            classification: Some("internal".into()),
            source: Some("verified-source".into()),
            labels: BTreeMap::from([("project".into(), "alpha".into())]),
            denied,
        },
        deadline_ms: 30_000,
    }
}

#[test]
fn native_labels_are_authorized_staged_atomic_and_survive_checkpoint_backup() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    policy(&db, 1, None, true);
    let business = resource(&db, None);
    let principal = admin();
    let request = request(1, business.commit_seq, None, false);
    let denied_policy_reader =
        ObjectPolicyPrincipal::authenticated("tenant-a", "label-admin", 7, [0x51; 32], scope(None))
            .unwrap();
    assert!(matches!(
        db.current_object_policy(&denied_policy_reader, 30_000),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.update_object_labels(&reader("stranger", None), "first", &request),
        Err(Error::Forbidden)
    ));
    let first = db
        .update_object_labels(&principal, "first", &request)
        .unwrap();
    assert_eq!(first.activation, ObjectLabelActivation::DurableStaged);
    assert_eq!(first.result.version, 1);
    assert!(!first.result.idempotent_replay);
    let lease = db
        .current_object_labels(&principal, &request.target, 30_000)
        .unwrap();
    let value = lease.labels(&db).unwrap().clone();
    let security = lease.security_state(&db).unwrap();
    assert_eq!(security.generation(), 2);
    assert_ne!(
        security.labels_root(),
        cognivium_authenticated_map::empty_root()
    );
    assert_eq!(value.metadata.owner.as_deref(), Some("issuer:user"));
    assert_eq!(
        db.resource("tenant-a", "r", None).unwrap().attributes["owner"],
        "attacker"
    );
    let replay = db
        .update_object_labels(&principal, "first", &request)
        .unwrap();
    assert!(replay.result.idempotent_replay);
    assert_eq!(replay.result.commit_seq, first.result.commit_seq);
    assert_eq!(lease.security_state(&db).unwrap(), security);
    let audit = db.audit("tenant-a", 0, 20).unwrap();
    assert_eq!(audit.last().unwrap().subject, "label-admin");
    assert_eq!(audit.last().unwrap().action, "security.labels.update");
    assert_eq!(
        db.outbox("tenant-a", 0, 20)
            .unwrap()
            .last()
            .unwrap()
            .event_type,
        "security.labels.changed"
    );
    let backup_root = tempfile::tempdir().unwrap();
    let backup = backup_root.path().join("backup");
    db.checkpoint().unwrap();
    db.backup(&backup).unwrap();
    drop(db);
    for cfg in [config, test_config::bounded_database_fixture(&backup)] {
        let reopened = Database::open(cfg).unwrap();
        let current = reopened
            .current_object_labels(&principal, &request.target, 30_000)
            .unwrap();
        assert_eq!(current.labels(&reopened).unwrap(), &value);
        assert_eq!(current.security_state(&reopened).unwrap(), security);
        reopened.verify().unwrap();
    }
}

#[test]
fn revision_business_cas_scope_and_revocation_precede_old_idempotency() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    policy(&db, 1, None, true);
    let original = resource(&db, None);
    let first = request(1, original.commit_seq, None, false);
    db.update_object_labels(&admin(), "first", &first).unwrap();
    let lease = db
        .current_object_labels(&admin(), &first.target, 30_000)
        .unwrap();
    let first_security = lease.security_state(&db).unwrap();
    let business = resource(&db, Some(1));
    assert_eq!(lease.security_state(&db).unwrap(), first_security);
    assert!(
        db.update_object_labels(&admin(), "first", &first)
            .unwrap()
            .result
            .idempotent_replay
    );
    let mut next = request(2, business.commit_seq, Some(1), true);
    let manager = reader("manager", Some("A"));
    let mut wrong = next.clone();
    wrong.metadata.workspace = Some("B".into());
    assert!(matches!(
        db.update_object_labels(&manager, "cross-workspace", &wrong),
        Err(Error::Forbidden)
    ));
    wrong = next.clone();
    wrong.expected_revision = Some(2);
    assert!(matches!(
        db.update_object_labels(&manager, "bad-cas", &wrong),
        Err(Error::Conflict(_))
    ));
    wrong = next.clone();
    wrong.expected_object_version = 1;
    assert!(matches!(
        db.update_object_labels(&manager, "bad-object", &wrong),
        Err(Error::Conflict(_))
    ));
    let response = db.update_object_labels(&manager, "next", &next).unwrap();
    assert_eq!(response.result.version, 2);
    assert!(lease.labels(&db).is_err());
    let updated = db
        .current_object_labels(&manager, &next.target, 30_000)
        .unwrap();
    assert!(updated.labels(&db).unwrap().metadata.denied);
    assert_eq!(updated.security_state(&db).unwrap().generation(), 3);
    next.metadata.denied = false;
    assert!(db.update_object_labels(&manager, "next", &next).is_err());
    policy(&db, 2, Some(1), false);
    assert!(matches!(
        db.update_object_labels(&admin(), "first", &first),
        Err(Error::Forbidden)
    ));
    assert!(updated.labels(&db).is_err());
    let source = db
        .current_object_labels(&manager, &first.target, 30_000)
        .unwrap();
    assert!(source.labels(&db).unwrap().metadata.denied);
}

#[test]
fn strict_body_bounds_and_principal_cannot_be_supplied_in_json() {
    let valid = request(1, 2, None, false);
    let raw = serde_json::to_vec(&valid).unwrap();
    assert_eq!(ObjectLabelUpdateRequest::from_json(&raw).unwrap(), valid);
    for field in [
        "tenant",
        "subject",
        "identity_generation",
        "capabilities",
        "predecessor",
    ] {
        let mut value = serde_json::to_value(&valid).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .insert(field.into(), json!("attacker"));
        assert!(ObjectLabelUpdateRequest::from_json(value.to_string().as_bytes()).is_err());
    }
    let duplicated = String::from_utf8(raw.clone()).unwrap().replacen(
        "\"denied\":false",
        "\"denied\":false,\"denied\":true",
        1,
    );
    assert!(ObjectLabelUpdateRequest::from_json(duplicated.as_bytes()).is_err());
    let mut excessive = valid.clone();
    excessive.metadata.labels = (0..33).map(|x| (x.to_string(), "v".into())).collect();
    assert!(body::validate_request(&excessive).is_err());
    excessive = valid.clone();
    excessive.metadata.owner = Some("x".repeat(257));
    assert!(body::validate_request(&excessive).is_err());
    excessive = valid.clone();
    excessive.deadline_ms = 30_001;
    assert!(body::validate_request(&excessive).is_err());
    excessive = valid.clone();
    excessive.target.kind = ObjectKind::SecurityPolicy;
    assert!(body::validate_request(&excessive).is_err());
    assert!(
        ObjectLabelPrincipal::bootstrap("tenant-a", "admin", 1, [1; 32], label_scope(Some("A")))
            .is_err()
    );
}

#[test]
fn all_eleven_business_kinds_use_actual_authority_and_authenticated_label_tree() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    policy(&db, 1, None, true);
    let expected = authority::populate_business_identity_fixture(&db);
    for (kind, id, version, commit) in &expected {
        let mut request = request(*version, *commit, None, false);
        request.target = ObjectLabelTarget {
            kind: *kind,
            id: id.clone(),
        };
        db.update_object_labels(&admin(), &format!("labels-{kind:?}-{id}"), &request)
            .unwrap();
        let lease = db
            .current_object_labels(&admin(), &request.target, 30_000)
            .unwrap();
        assert_eq!(lease.labels(&db).unwrap().object_version, *version);
        assert_eq!(lease.labels(&db).unwrap().target, request.target);
    }
    assert_eq!(
        db.verify().unwrap().security_labels_checked,
        expected.len() as u64
    );
    let mut wrong = request(1, 2, None, false);
    wrong.target = ObjectLabelTarget {
        kind: ObjectKind::Resource,
        id: "artifact".into(),
    };
    assert!(matches!(
        db.update_object_labels(&admin(), "wrong-kind", &wrong),
        Err(Error::NotFound)
    ));
    let before = db.state.read().unwrap().commit_seq;
    let other = ObjectLabelPrincipal::bootstrap(
        "tenant-b",
        "label-admin",
        7,
        [0x51; 32],
        label_scope(None),
    )
    .unwrap();
    assert!(matches!(
        db.update_object_labels(&other, "cross-tenant", &wrong),
        Err(Error::Forbidden)
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, before);
    db.checkpoint().unwrap();
    drop(db);
    let db = Database::open(config).unwrap();
    assert_eq!(
        db.verify().unwrap().security_labels_checked,
        expected.len() as u64
    );
}
