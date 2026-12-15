use super::*;
use cognivium_policy_floor::PolicyFloorProvider;
use std::{cell::RefCell, fs, os::unix::fs::PermissionsExt};
mod controls;
#[cfg(feature = "fault-injection")]
mod faults;
mod history;
mod readiness;
type PublishedCallback = Box<dyn FnOnce(&Database)>;
thread_local! {static PUBLISHED:RefCell<Option<PublishedCallback>>=RefCell::new(None);}
pub(super) fn after_publish(db: &Database) {
    let callback = PUBLISHED.with(|slot| slot.borrow_mut().take());
    if let Some(callback) = callback {
        callback(db);
    }
}
fn scope() -> ObjectPolicyRequestScope<'static> {
    ObjectPolicyRequestScope {
        agent: None,
        purpose: None,
        workspace: None,
    }
}
fn principal() -> ObjectPolicyPrincipal {
    ObjectPolicyPrincipal::bootstrap("tenant-a", "admin", 7, [0x51; 32], scope()).unwrap()
}
fn authority() -> ObjectSecurityAnchorAuthority {
    ObjectSecurityAnchorAuthority::trusted_host("control-a").unwrap()
}
fn work() -> ResourceBudget {
    ResourceBudget::new(
        65_536,
        256 * 1024 * 1024,
        Deadline::after(Duration::from_secs(120)),
    )
}
fn publish(db: &Database, generation: u64) {
    let document=serde_json::json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":generation,
        "rules":[{"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}}]}).to_string();
    db.publish_object_policy(
        &principal(),
        &format!("p{generation}"),
        &ObjectPolicyPublishRequest {
            document,
            expected_generation: (generation > 1).then_some(generation - 1),
            deadline_ms: 30_000,
        },
    )
    .unwrap();
}
fn fixture_with_pre_policy_resource(
    resource_id: Option<&str>,
) -> (tempfile::TempDir, Database, Arc<DirectorySecurityAnchors>) {
    PUBLISHED.with(|slot| slot.borrow_mut().take());
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    if let Some(id) = resource_id {
        let request = serde_json::from_value(serde_json::json!({"id":id,"payload":{
            "kind":"resource","iri":format!("urn:{id}"),"scope":"test"}}))
        .unwrap();
        db.upsert_resource("tenant-a", &format!("seed-{id}"), &request)
            .unwrap();
    }
    publish(&db, 1);
    db.bind_object_security_anchor(&principal(), &authority(), "bind", 30_000)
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
            &mut work(),
        )
        .unwrap();
    db.bootstrap_object_security_anchor(
        &db.trusted_host_security_anchor_bootstrap(),
        &principal(),
        &authority(),
        source.clone(),
        &mut work(),
        30_000,
    )
    .unwrap();
    (root, db, source)
}
fn fixture() -> (tempfile::TempDir, Database, Arc<DirectorySecurityAnchors>) {
    fixture_with_pre_policy_resource(None)
}
#[test]
fn actual_native_policy_and_labels_move_from_durable_staged_to_independent_active() {
    let (_root, db, source) = fixture_with_pre_policy_resource(Some("r"));
    let old = db
        .current_active_object_security(&principal(), source.clone(), 30_000)
        .unwrap();
    publish(&db, 2);
    assert!(old.verify_current(&db).is_err());
    assert!(
        db.current_active_object_security(&principal(), source.clone(), 30_000)
            .is_err()
    );
    let mut budget = work();
    let initial = budget.remaining_io_bytes();
    let active = db
        .activate_object_security_anchor(
            &principal(),
            &authority(),
            source.clone(),
            &mut budget,
            30_000,
        )
        .unwrap();
    assert!(budget.remaining_io_bytes() < initial);
    assert_eq!(active.policy_generation(), 2);
    let business = db.resource("tenant-a", "r", None).unwrap();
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
    let request = ObjectLabelUpdateRequest {
        target: ObjectLabelTarget {
            kind: cognivium_policy::ObjectKind::Resource,
            id: "r".into(),
        },
        expected_object_version: 1,
        expected_object_commit: business.system_from,
        expected_revision: None,
        metadata: ObjectLabelMetadata {
            workspace: None,
            owner: Some("verified-admin".into()),
            classification: None,
            source: None,
            labels: BTreeMap::new(),
            denied: false,
        },
        deadline_ms: 30_000,
    };
    db.update_object_labels(&labels, "label", &request).unwrap();
    assert!(active.verify_current(&db).is_err());
    assert!(
        db.current_active_object_security(&principal(), source.clone(), 30_000)
            .is_err()
    );
    let active = db
        .activate_object_security_anchor(
            &principal(),
            &authority(),
            source.clone(),
            &mut work(),
            30_000,
        )
        .unwrap();
    active.verify_current(&db).unwrap();
    assert_eq!(
        source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .security
            .unwrap()
            .digest,
        active.security_state(&db).unwrap().digest()
    );
}
#[test]
fn publication_calls_hold_no_database_lock_and_native_advance_returns_staged_without_active() {
    let (_root, db, source) = fixture();
    publish(&db, 2);
    PUBLISHED.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(|db| {
            drop(
                db.state
                    .try_write()
                    .expect("state lock crossed source publication"),
            );
            drop(
                db.commit_lock
                    .try_lock()
                    .expect("commit lock crossed source publication"),
            );
            publish(db, 3);
        }))
    });
    assert!(
        matches!(db.activate_object_security_anchor(&principal(),&authority(),source.clone(),&mut work(),30_000),Err(Error::CodedConflict {code,..}) if code=="OBJECT_SECURITY_ANCHOR_STAGED")
    );
    assert_eq!(
        source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation,
        2
    );
    assert!(
        db.current_active_object_security(&principal(), source.clone(), 30_000)
            .is_err()
    );
    db.activate_object_security_anchor(&principal(), &authority(), source, &mut work(), 30_000)
        .unwrap();
}
