use super::*;
use crate::engine::test_tempdir as tempfile;
use std::{fs, os::unix::fs::PermissionsExt};
mod boundaries;
mod identity_provider;
mod object_authorization;
mod observation;
mod payloads;
mod query_execution;
mod query_page;
mod query_related;
mod query_wire;
mod review_directory;
#[cfg(feature = "sql")]
mod sql;
mod work;

struct Fixture {
    _root: tempfile::TempDir,
    db: Database,
    source: Arc<DirectorySecurityAnchors>,
    issuer: Arc<QueryIdentityAuthority>,
}
fn authority() -> ObjectSecurityAnchorAuthority {
    ObjectSecurityAnchorAuthority::trusted_host("query-a").unwrap()
}
fn manager() -> ObjectPolicyPrincipal {
    ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap()
}
fn fixture_with_pre_anchor(prepare: impl FnOnce(&Database)) -> Fixture {
    fixture_with_config_and_pre_anchor(|_| {}, prepare)
}
fn fixture_with_config_and_pre_anchor(
    configure: impl FnOnce(&mut DatabaseConfig),
    prepare: impl FnOnce(&Database),
) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let mut config = test_config::bounded_database_fixture(&root.path().join("db"));
    configure(&mut config);
    let db = Database::open(config).unwrap();
    let bootstrap = ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "admin",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    let document=serde_json::json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":1,"rules":[
        {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
        {"id":"read","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"]},"fields":{"all":true,"names":[]}},
        {"id":"deny-claim-confidence","effect":"deny","actions":["resource.read"],"selector":{"subjects":["reader"],"kinds":["claim"]},"fields":{"all":false,"names":["confidence"]}},
        {"id":"deny-claim-subject","effect":"deny","actions":["resource.read"],"selector":{"subjects":["reader"],"kinds":["claim"]},"fields":{"all":false,"names":["subject"]}},
        {"id":"deny-claim-embedding","effect":"deny","actions":["resource.read"],"selector":{"subjects":["reader"],"kinds":["claim"]},"fields":{"all":false,"names":["embedding"]}}
    ]}).to_string();
    db.publish_object_policy(
        &bootstrap,
        "policy",
        &ObjectPolicyPublishRequest {
            document,
            expected_generation: None,
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    for id in ["labeled", "unlabeled"] {
        let request:ResourceWriteRequest=serde_json::from_value(serde_json::json!({"id":id,"payload":{"kind":"resource","iri":format!("urn:{id}"),"scope":"test"},"attributes":{"owner":"reader","classification":"private"}})).unwrap();
        db.upsert_resource("tenant-a", id, &request).unwrap();
    }
    let label_principal = ObjectLabelPrincipal::bootstrap(
        "tenant-a",
        "admin",
        7,
        [0x51; 32],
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
        &label_principal,
        "label",
        &ObjectLabelUpdateRequest {
            target: target("labeled"),
            expected_object_version: 1,
            expected_object_commit: 2,
            expected_revision: None,
            metadata: ObjectLabelMetadata {
                workspace: Some("space-a".into()),
                owner: Some("owner-a".into()),
                classification: Some("private".into()),
                source: Some("ingest".into()),
                labels: BTreeMap::new(),
                denied: false,
            },
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    prepare(&db);
    db.bind_object_security_anchor(&manager(), &authority(), "bind", 30_000)
        .unwrap();
    let path = root.path().join("source");
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    let source = db
        .initialize_object_security_anchor_source(
            &db.trusted_host_security_anchor_bootstrap(),
            &path,
            &authority(),
            Duration::from_secs(30),
            &mut ResourceBudget::new(
                65_536,
                256 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
        )
        .unwrap();
    let io_before = db.resource_governor.device_io().snapshot();
    let anchor_started = std::time::Instant::now();
    db.bootstrap_object_security_anchor(
        &db.trusted_host_security_anchor_bootstrap(),
        &manager(),
        &authority(),
        source.clone(),
        &mut ResourceBudget::new(
            65_536,
            256 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        ),
        30_000,
    )
    .unwrap_or_else(|error| {
        panic!(
            "query-anchor-fixture phase=bootstrap original_deadline_ms=30000 elapsed_ms={} io_before={io_before:?} io_after={:?} error={error:?}",
            anchor_started.elapsed().as_millis(),
            db.resource_governor.device_io().snapshot()
        )
    });
    Fixture {
        _root: root,
        db,
        source,
        issuer: QueryIdentityAuthority::trusted_host(),
    }
}
fn fixture() -> Fixture {
    fixture_with_pre_anchor(|_| {})
}
fn target(id: &str) -> ObjectLabelTarget {
    ObjectLabelTarget {
        kind: ObjectKind::Resource,
        id: id.into(),
    }
}
fn grant() -> QueryIdentityGrant {
    QueryIdentityGrant {
        capabilities: BTreeSet::from(["resource.read".into()]),
        agent: None,
        purpose: Some("research".into()),
        workspace: Some("space-a".into()),
        sources: Some(BTreeSet::from(["ingest".into()])),
        classifications: Some(BTreeSet::from(["private".into()])),
        targets: None,
        expires_at: Deadline::after(Duration::from_secs(30)),
    }
}
fn context(
    f: &Fixture,
    grant: QueryIdentityGrant,
    options: SecurityQueryOptions,
) -> Result<SecurityQueryContext> {
    let principal = f.issuer.issue("tenant-a", "reader", 7, [0x61; 32], grant)?;
    f.db.security_query_context(principal, authority(), f.source.clone(), options)
}
fn options() -> SecurityQueryOptions {
    SecurityQueryOptions::bounded(Deadline::after(Duration::from_secs(30)))
}

#[test]
fn query_endpoint_row_bound_does_not_expand_the_conservative_default() {
    let default = SecurityQueryOptions::bounded(Deadline::after(Duration::from_secs(30)));
    let query =
        SecurityQueryOptions::bounded_query(Deadline::after(Duration::from_secs(30)), 4_096);
    assert_eq!(default.maximum_rows, 1_000);
    assert_eq!(query.maximum_rows, 4_096);
    assert_eq!(query.maximum_memory_bytes, default.maximum_memory_bytes);
    assert_eq!(query.maximum_payload_bytes, default.maximum_payload_bytes);
    assert_eq!(query.maximum_candidates, default.maximum_candidates);
    assert_eq!(query.maximum_policy_steps, default.maximum_policy_steps);
}

#[test]
fn real_reader_without_manage_can_read_trusted_labels_but_unlabeled_attributes_never_grant() {
    let f = fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let value =
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .unwrap();
    assert_eq!(value.value(&f.db).unwrap().id, "labeled");
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("unlabeled")),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("absent")),
        Err(Error::Forbidden)
    ));
    assert!(!format!("{ctx:?} {value:?}").contains("reader"));
}
#[test]
fn identity_failure_same_value_recovery_and_foreign_database_reject_existing_context_and_result() {
    let f = fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let value =
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .unwrap();
    assert!(f.issuer.invalidate());
    assert!(value.value(&f.db).is_err());
    assert!(f.issuer.recover());
    assert!(value.value(&f.db).is_err());
    assert!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .is_err()
    );
    let backup = f._root.path().join("other");
    f.db.backup(&backup).unwrap();
    let mut config = test_config::bounded_database_fixture(&backup);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let other = Database::open(config).unwrap();
    assert_eq!(
        f.db.object_policy_state()
            .unwrap()
            .object_policies
            .security_state("tenant-a")
            .unwrap(),
        other
            .object_policy_state()
            .unwrap()
            .object_policies
            .security_state("tenant-a")
            .unwrap()
    );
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
    let mut fresh = context(&f, grant(), options()).unwrap();
    assert!(
        matches!(other.resource_with_security_context(&mut fresh,&target("labeled")),
        Err(Error::CodedConflict {code,..}) if code=="OBJECT_POLICY_DATABASE_MISMATCH")
    );
    f.db.resource_with_security_context(&mut fresh, &target("labeled"))
        .unwrap();
}
#[test]
fn request_scope_and_data_capability_are_applied_before_business_payload_access() {
    let f = fixture();
    let mut empty = grant();
    empty.capabilities.clear();
    assert!(matches!(
        context(&f, empty, options()),
        Err(Error::Forbidden)
    ));
    for which in 0..4 {
        let mut g = grant();
        match which {
            0 => g.workspace = Some("space-b".into()),
            1 => g.purpose = Some("other".into()),
            2 => g.sources = Some(BTreeSet::new()),
            _ => g.classifications = Some(BTreeSet::new()),
        };
        let mut ctx = context(&f, g, options()).unwrap();
        assert!(matches!(
            f.db.resource_with_security_context(&mut ctx, &target("labeled")),
            Err(Error::Forbidden)
        ));
    }
}
#[test]
fn shared_row_and_memory_allowances_survive_context_drop_until_result_is_released() {
    let f = fixture();
    let before = f.db.resource_governor.retained_memory().usage().used;
    let mut o = options();
    o.maximum_rows = 1;
    let mut ctx = context(&f, grant(), o).unwrap();
    let result =
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .unwrap();
    assert!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .is_err()
    );
    drop(ctx);
    assert!(f.db.resource_governor.retained_memory().usage().used > before);
    result.value(&f.db).unwrap();
    drop(result);
    assert_eq!(
        f.db.resource_governor.retained_memory().usage().used,
        before
    );
}
