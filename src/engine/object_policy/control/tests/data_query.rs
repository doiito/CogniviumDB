use super::*;
use crate::api::{
    Action, ApiKeys, DataQueryTransport, RequestSecurityContext, authorize_data_query,
    authorize_data_query_with_transport,
};
use cognivium_policy::ObjectKind;
mod managed;
mod transport;

fn data_fixture() -> (
    tempfile::TempDir,
    Arc<Database>,
    Arc<ObjectSecurityAnchorControl>,
) {
    data_fixture_with_policy(|_| {})
}
pub(super) fn data_fixture_with_policy(
    configure: impl FnOnce(&mut serde_json::Value),
) -> (
    tempfile::TempDir,
    Arc<Database>,
    Arc<ObjectSecurityAnchorControl>,
) {
    let (root, db, control) = setup_with_pre_policy(|db| {
        let request: ResourceWriteRequest = serde_json::from_value(serde_json::json!({"id":"guarded", "payload":{"kind":"resource","iri":"urn:guarded","scope":"test"}})).unwrap();
        db.upsert_resource("tenant-a", "data", &request).unwrap();
    });
    let db = Arc::new(db);
    let mut doc: serde_json::Value = serde_json::from_str(&policy(2, "admin")).unwrap();
    doc["rules"].as_array_mut().unwrap().push(serde_json::json!({"id":"reader", "effect":"allow", "actions":["resource.read"], "selector":{"subjects":["reader"]},"fields":{"all":true,"names":[]}}));
    doc["rules"].as_array_mut().unwrap().push(serde_json::json!({"id":"writer", "effect":"allow", "actions":["resource.write"], "selector":{"subjects":["writer"]},"fields":{"all":true,"names":[]}}));
    configure(&mut doc);
    private(&root.path().join("data-policy.json"), doc.to_string());
    control
        .publish_policy_file(
            &db,
            "tenant-a",
            &root.path().join("data-policy.json"),
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(1),
                idempotency_key: "data-policy",
                bootstrap: false,
            },
            &mut control.operation_budget(),
        )
        .unwrap();
    let object = db.resource("tenant-a", "guarded", None).unwrap();
    let principal = ObjectLabelPrincipal::bootstrap(
        "tenant-a",
        "admin",
        7,
        [31; 32],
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
        "data-label",
        &ObjectLabelUpdateRequest {
            target: target(),
            expected_object_version: object.version,
            expected_object_commit: object.system_from,
            expected_revision: None,
            metadata: ObjectLabelMetadata {
                workspace: None,
                owner: Some("reader".into()),
                classification: Some("private".into()),
                source: Some("test".into()),
                labels: BTreeMap::new(),
                denied: false,
            },
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    assert_eq!(
        control
            .refresh(&db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    (root, db, control)
}
fn target() -> ObjectLabelTarget {
    ObjectLabelTarget {
        kind: ObjectKind::Resource,
        id: "guarded".into(),
    }
}
fn identity() -> crate::api::SharedAuthorizer {
    ApiKeys::parse(
        "controlled-reader-key=tenant-a|subject=reader|allow=resource.read|policy_generation=7",
    )
    .unwrap()
    .authorizer()
}
fn request() -> RequestSecurityContext {
    RequestSecurityContext {
        action: Action::ResourceRead,
        purpose: None,
        workspace: None,
        resource_domain: "resource",
    }
}
fn reader(
    db: &Database,
    control: Arc<ObjectSecurityAnchorControl>,
    transport: Option<DataQueryTransport>,
) -> Result<SecurityQueryContext> {
    reader_with_identity(db, control, transport, identity())
}
fn reader_with_identity(
    db: &Database,
    control: Arc<ObjectSecurityAnchorControl>,
    transport: Option<DataQueryTransport>,
    authorizer: crate::api::SharedAuthorizer,
) -> Result<SecurityQueryContext> {
    let options = SecurityQueryOptions::bounded(Deadline::after(Duration::from_secs(30)));
    let principal = match transport {
        Some(transport) => authorize_data_query_with_transport(
            db,
            authorizer,
            b"controlled-reader-key",
            request(),
            options.deadline,
            transport,
        )?,
        None => authorize_data_query(
            db,
            authorizer,
            b"controlled-reader-key",
            request(),
            options.deadline,
        )?,
    };
    db.security_query_context_with_control(principal, control, options)
}

#[test]
fn actual_data_result_rejects_controller_same_value_recovery_and_same_arc_reinstall() {
    let (_root, db, control) = data_fixture();
    let mut ctx = reader(&db, control.clone(), None).unwrap();
    let result = db
        .resource_with_security_context(&mut ctx, &target())
        .unwrap();
    assert_eq!(result.value(&db).unwrap().id, "guarded");
    control.invalidate();
    assert_eq!(
        control
            .refresh(&db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert!(result.value(&db).is_err());
    let mut fresh = reader(&db, control.clone(), None).unwrap();
    let fresh_result = db
        .resource_with_security_context(&mut fresh, &target())
        .unwrap();
    control
        .install_source(&db, control.current_source().unwrap())
        .unwrap();
    check(&control, &db).unwrap();
    assert!(fresh_result.value(&db).is_err());
    assert!(reader(&db, control, None).is_ok());
}

#[test]
fn healthy_current_source_cannot_hide_original_guard_failure_and_same_head_recovery() {
    let (root, db, control) = data_fixture();
    let guard = control.current_source().unwrap();
    let source = db
        .open_object_security_anchor_source(
            &root.path().join("source"),
            &ObjectSecurityAnchorAuthority::trusted_host("control-a").unwrap(),
            Duration::from_secs(30),
            &mut control.operation_budget(),
        )
        .unwrap();
    source
        .refresh_tenant("tenant-a", &mut control.operation_budget())
        .unwrap();
    control.install_source(&db, source.clone()).unwrap();
    assert!(control.current_binding().unwrap().separate());
    let floor = source
        .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    let mut ctx = reader(&db, control.clone(), None).unwrap();
    let result = db
        .resource_with_security_context(&mut ctx, &target())
        .unwrap();
    let head = fs::read_dir(root.path().join("source"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap()
        .join("HEAD");
    let saved = head.with_extension("saved");
    fs::rename(&head, &saved).unwrap();
    assert!(
        guard
            .refresh_tenant("tenant-a", &mut control.operation_budget())
            .is_err()
    );
    fs::rename(&saved, &head).unwrap();
    source
        .refresh_tenant("tenant-a", &mut control.operation_budget())
        .unwrap();
    guard
        .refresh_tenant("tenant-a", &mut control.operation_budget())
        .unwrap();
    source
        .verify_current("tenant-a", &floor, Instant::now() + Duration::from_secs(30))
        .unwrap();
    check(&control, &db).unwrap();
    assert!(result.value(&db).is_err());
    assert!(reader(&db, control, None).is_ok());
}

#[test]
fn query_control_binding_rejects_foreign_parent_and_owns_metadata_through_result_drop() {
    let (root, db, control) = data_fixture();
    let baseline = db.metrics().unwrap().query_result_memory.used;
    let mut ctx = reader(&db, control.clone(), None).unwrap();
    let result = db
        .resource_with_security_context(&mut ctx, &target())
        .unwrap();
    drop(ctx);
    assert!(db.metrics().unwrap().query_result_memory.used >= baseline + 80 * 1024);
    let backup = root.path().join("clone");
    db.backup(&backup).unwrap();
    let mut config = test_config::bounded_database_fixture(&backup);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let foreign = Database::open(config).unwrap();
    assert!(reader(&foreign, control, None).is_err());
    assert!(result.value(&db).is_ok());
    drop(result);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}

#[test]
fn control_binding_busy_and_event_overflow_fail_closed_without_owner_leak() {
    let (_root, db, control) = data_fixture();
    let baseline = db.metrics().unwrap().query_result_memory.used;
    {
        let _lock = control.binding.write().unwrap();
        assert!(reader(&db, control.clone(), None).is_err());
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
    control.lifecycle.store(u64::MAX, Ordering::Release);
    control.invalidate();
    assert!(control.refresh(&db, &AtomicBool::new(false)).is_err());
    assert!(reader(&db, control.clone(), None).is_err());
    assert!(
        control
            .install_source(&db, control.current_source().unwrap())
            .is_err()
    );
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}
