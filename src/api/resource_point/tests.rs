use super::*;
use crate::engine::{ObjectLabelPrincipal, ObjectLabelRequestScope, ObjectPolicyRequestScope};
use crate::model::{
    ObjectLabelConstraints, ObjectLabelMetadata, ObjectLabelTarget, ObjectLabelUpdateRequest,
};
use crate::{
    DatabaseConfig, DatabaseRuntime, ObjectPolicyFilePublishOptions, ObjectSecurityAnchorControl,
};
use axum::{body::to_bytes, http::Request};
use cognivium_common::Deadline;
use futures_core::Stream;
use std::{
    collections::BTreeMap, fs, os::unix::fs::PermissionsExt, path::Path, pin::Pin, sync::Mutex,
    time::Duration,
};
use tower::ServiceExt;
mod claim_batch_transition_hook;
mod claim_transition_hook;
mod client;
mod context_registration_hook;
mod contradiction_hook;
mod creation;
mod derived_id_hook;
mod event_hook;
mod hook_gate;
mod hook_normalization;
mod hook_transaction_concurrency;
mod knowledge_hook;
mod memory_consolidation_hook;
mod memory_event_hook;
mod memory_feedback_adjudication_hook;
mod memory_feedback_hook;
mod memory_ttl_hook;
mod observation_expiry_hook;
mod observation_point;
mod ontology_lifecycle_hook;
mod process;
mod projection_set_lifecycle_hook;
mod provenance_execution_hook;
mod query_fence;
mod query_hook;
mod races;
mod relationship_http;
mod semantic_document_hook;
mod shape_set_lifecycle_hook;
mod transport;
mod trigger_hook;
mod write_admission;

struct Fixture {
    root: tempfile::TempDir,
    db: Arc<Database>,
    control: Arc<ObjectSecurityAnchorControl>,
    identity: Arc<ReloadableAuthorizer>,
}
fn private(path: &std::path::Path, bytes: impl AsRef<[u8]>) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}
fn policy(generation: u64, effect: &str, whole: bool) -> String {
    serde_json::json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":generation,"rules":[
        {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
        {"id":"read","effect":effect,"actions":["resource.read"],"selector":{"subjects":["reader"],"workspaces":["space-a"],"purposes":["research"]},"fields":{"all":whole,"names":if whole {vec![]} else {vec!["attributes.owner"]}}}
    ]}).to_string()
}
fn identity(generation: u64) -> SharedAuthorizer {
    ApiKeys::parse(&format!("http-reader-key=tenant-a|subject=reader|allow=resource.read+query.execute|workspaces=space-a|purposes=research|resources=resource+query|policy_generation={generation},http-reader-key-2=tenant-a|subject=reader|allow=resource.read+query.execute|workspaces=space-a|purposes=research|resources=resource+query|policy_generation={generation},http-query-only-key=tenant-a|subject=reader|allow=query.execute|workspaces=space-a|purposes=research|resources=query|policy_generation={generation},http-foreign-key=tenant-b|subject=reader|allow=resource.read|policy_generation={generation}")).unwrap().authorizer()
}
fn fixture() -> Fixture {
    fixture_with_config(|_| {})
}
fn fixture_database_config(path: &Path) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path);
    let segment = 16 * 1024 * 1024;
    config.storage.columnar.max_segment_bytes = segment;
    config.storage.columnar.max_cached_row_group_bytes = segment;
    config.storage.columnar.max_row_group_bytes = segment;
    config.storage.columnar.max_column_bytes = segment;
    config.storage.max_base_segment_bytes = segment;
    config.storage.base_segment_target_bytes = segment / 2;
    config
}
fn fixture_with_config(configure: impl FnOnce(&mut DatabaseConfig)) -> Fixture {
    fixture_with_config_and_pre_anchor(configure, |_| {})
}
fn fixture_with_pre_anchor(prepare: impl FnOnce(&Database)) -> Fixture {
    fixture_with_config_and_pre_anchor(|_| {}, prepare)
}
fn fixture_with_config_and_pre_anchor(
    configure: impl FnOnce(&mut DatabaseConfig),
    prepare: impl FnOnce(&Database),
) -> Fixture {
    fixture_with_runtime_and_pre_anchor(configure, DatabaseRuntime::default(), prepare)
}
fn fixture_with_runtime_and_pre_anchor(
    configure: impl FnOnce(&mut DatabaseConfig),
    runtime: DatabaseRuntime,
    prepare: impl FnOnce(&Database),
) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("source")).unwrap();
    fs::set_permissions(
        root.path().join("source"),
        fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let mut config = fixture_database_config(&root.path().join("db"));
    configure(&mut config);
    let db = Arc::new(Database::open_with_runtime(config, runtime).unwrap());
    let config = root.path().join("control.json");
    private(&config,serde_json::json!({"format":"cognivium.security-anchor-control.v1","source":root.path().join("source"),"authority":"http-resource-a","mode":"publish","refresh_interval_ms":10000,"tenants":[{"tenant":"tenant-a","subject":"admin","identity_generation":7}]}).to_string());
    let control = db
        .prepare_object_security_anchor_control(
            &config,
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    let path = root.path().join("policy.json");
    private(&path, policy(1, "allow", true));
    control
        .publish_policy_file(
            &db,
            "tenant-a",
            &path,
            ObjectPolicyFilePublishOptions {
                expected_generation: None,
                idempotency_key: "initial-policy",
                bootstrap: true,
            },
            &mut control.operation_budget(),
        )
        .unwrap();
    for (id, kind, payload) in [
        (
            "resource",
            ObjectKind::Resource,
            serde_json::json!({"kind":"resource","iri":"urn:protected-resource","scope":"test"}),
        ),
        (
            "entity",
            ObjectKind::Entity,
            serde_json::json!({"kind":"entity","canonical_id":"urn:entity","entity_type":"test","state":"active"}),
        ),
        (
            "artifact",
            ObjectKind::Artifact,
            serde_json::json!({"kind":"artifact","uri":"urn:artifact","content_digest":format!("sha256:{}","ab".repeat(32)),"mime_type":"text/plain"}),
        ),
        (
            "chunk",
            ObjectKind::Chunk,
            serde_json::json!({"kind":"chunk","artifact_id":"artifact","locator":"line:1","text":"protected text"}),
        ),
    ] {
        let request: ResourceWriteRequest =
            serde_json::from_value(serde_json::json!({"id":id,"payload":payload})).unwrap();
        let written = db.upsert_resource("tenant-a", id, &request).unwrap();
        let principal = ObjectLabelPrincipal::bootstrap(
            "tenant-a",
            "admin",
            7,
            [37; 32],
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
            &format!("label-{id}"),
            &ObjectLabelUpdateRequest {
                target: ObjectLabelTarget {
                    kind,
                    id: id.into(),
                },
                expected_object_version: 1,
                expected_object_commit: written.commit_seq,
                expected_revision: None,
                metadata: ObjectLabelMetadata {
                    workspace: Some("space-a".into()),
                    owner: Some("reader".into()),
                    classification: Some("private".into()),
                    source: Some("fixture".into()),
                    labels: BTreeMap::new(),
                    denied: false,
                },
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    }
    let unlabeled:ResourceWriteRequest=serde_json::from_value(serde_json::json!({"id":"unlabeled","payload":{"kind":"resource","iri":"urn:unlabeled","scope":"test"},"attributes":{"owner":"reader","classification":"private"}})).unwrap();
    db.upsert_resource("tenant-a", "unlabeled", &unlabeled)
        .unwrap();
    prepare(&db);
    control.bind_tenant(&db, "tenant-a", "bind").unwrap();
    control
        .initialize_source(&db, &mut control.operation_budget())
        .unwrap();
    control
        .bootstrap_tenant(&db, "tenant-a", &mut control.operation_budget())
        .unwrap();
    Fixture {
        root,
        db,
        control,
        identity: Arc::new(ReloadableAuthorizer::new(identity(7)).unwrap()),
    }
}
fn app(f: &Fixture) -> axum::Router {
    router_with_runtime_security(
        f.db.clone(),
        f.identity.clone(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    )
}
fn request(path: &str) -> Request<Body> {
    Request::builder()
        .uri(path)
        .header("authorization", "Bearer http-reader-key")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::empty())
        .unwrap()
}
fn publish(f: &Fixture, effect: &str, whole: bool) {
    let path = f.root.path().join("policy-2.json");
    private(&path, policy(2, effect, whole));
    f.control
        .publish_policy_file(
            &f.db,
            "tenant-a",
            &path,
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(1),
                idempotency_key: "policy-2",
                bootstrap: false,
            },
            &mut f.control.operation_budget(),
        )
        .unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
}

#[tokio::test]
async fn actual_existing_route_reads_each_resource_kind_and_releases_owned_wire() {
    let f = fixture();
    let before = f.db.metrics().unwrap().query_result_memory.used;
    for id in ["resource", "entity", "artifact", "chunk"] {
        let response = app(&f)
            .oneshot(request(&format!("/v1/resources/{id}")))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        let data = to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap();
        let value: ResourceObject = serde_json::from_slice(&data).unwrap();
        assert_eq!(value.id, id);
        assert_eq!(value.tenant_id, "tenant-a");
        drop(data);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, before);
    }
}
#[tokio::test]
async fn actual_route_never_falls_back_for_unlabeled_denied_scope_or_foreign_tenant() {
    let f = fixture();
    for path in ["/v1/resources/unlabeled", "/v1/resources/absent"] {
        assert_eq!(
            app(&f).oneshot(request(path)).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    let mut wrong = request("/v1/resources/resource");
    wrong
        .headers_mut()
        .insert(WORKSPACE_HEADER, HeaderValue::from_static("foreign"));
    assert_eq!(
        app(&f).oneshot(wrong).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let mut foreign = request("/v1/resources/resource");
    foreign.headers_mut().insert(
        "authorization",
        HeaderValue::from_static("Bearer http-foreign-key"),
    );
    assert_eq!(
        app(&f).oneshot(foreign).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    publish(&f, "deny", true);
    assert_eq!(
        app(&f)
            .oneshot(request("/v1/resources/resource"))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
}
#[tokio::test]
async fn field_only_policy_cannot_release_whole_json_and_history_uses_current_deny() {
    let f = fixture();
    let old =
        f.db.resource("tenant-a", "resource", None)
            .unwrap()
            .system_from;
    publish(&f, "allow", false);
    let response = app(&f)
        .oneshot(request(&format!(
            "/v1/resources/resource?snapshot_seq={old}"
        )))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}
#[tokio::test]
async fn wire_copies_keep_original_result_and_query_charge_after_stream_drop() {
    let f = fixture();
    let baseline = f.db.metrics().unwrap().query_result_memory.used;
    let response = app(&f)
        .oneshot(request("/v1/resources/chunk"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let data = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
        .await
        .unwrap()
        .unwrap();
    let copy = data.clone();
    drop(stream);
    drop(data);
    assert!(f.db.metrics().unwrap().query_result_memory.used > baseline);
    drop(copy);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, baseline);
}
#[tokio::test]
async fn original_query_parent_exhaustion_during_encoding_fails_and_frees_result() {
    let f = fixture();
    let held = Arc::new(Mutex::new(None));
    let slot = held.clone();
    Database::set_resource_before_encode_hook(Box::new(move |db| {
        let memory = db.metrics().unwrap().query_result_memory;
        *slot.lock().unwrap() = Some(
            db.retain_query_security_metadata(memory.limit - memory.used)
                .unwrap(),
        );
    }));
    let response = app(&f)
        .oneshot(request("/v1/resources/resource"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    drop(held.lock().unwrap().take());
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn historical_json_uses_requested_data_snapshot_and_current_policy() {
    let f = fixture();
    let old =
        f.db.resource("tenant-a", "resource", None)
            .unwrap()
            .system_from;
    let mut writable: serde_json::Value = serde_json::from_str(&policy(2, "allow", true)).unwrap();
    writable["rules"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "id":"writer", "effect":"allow", "actions":["resource.write"],
            "selector":{"subjects":["writer"]}, "fields":{"all":true,"names":[]}
        }));
    let path = f.root.path().join("writable-policy.json");
    private(&path, writable.to_string());
    f.control
        .publish_policy_file(
            &f.db,
            "tenant-a",
            &path,
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(1),
                idempotency_key: "writable-policy",
                bootstrap: false,
            },
            &mut f.control.operation_budget(),
        )
        .unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    let update:ResourceWriteRequest=serde_json::from_value(serde_json::json!({"id":"resource","expected_version":1,"payload":{"kind":"resource","iri":"urn:updated","scope":"test"}})).unwrap();
    let writer = ApiKeys::parse(
        "history-writer=tenant-a|subject=writer|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    let writer_app = router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let response = writer_app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/resources")
                .header("authorization", "Bearer history-writer")
                .header("content-type", "application/json")
                .header("idempotency-key", "update")
                .header(PURPOSE_HEADER, "research")
                .header(WORKSPACE_HEADER, "space-a")
                .body(Body::from(serde_json::to_vec(&update).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    for (path, version) in [
        (format!("/v1/resources/resource?snapshot_seq={old}"), 1),
        ("/v1/resources/resource".into(), 2),
    ] {
        let response = app(&f).oneshot(request(&path)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let data = to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap();
        let value: ResourceObject = serde_json::from_slice(&data).unwrap();
        assert_eq!(value.version, version);
    }
    let path = f.root.path().join("deny-policy.json");
    private(&path, policy(3, "deny", true));
    f.control
        .publish_policy_file(
            &f.db,
            "tenant-a",
            &path,
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(2),
                idempotency_key: "deny-policy",
                bootstrap: false,
            },
            &mut f.control.operation_budget(),
        )
        .unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert_eq!(
        app(&f)
            .oneshot(request(&format!(
                "/v1/resources/resource?snapshot_seq={old}"
            )))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
}
