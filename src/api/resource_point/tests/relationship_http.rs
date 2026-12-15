use super::*;
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use cognivium_common::SharedMemoryBudget;
use cognivium_index_ordered::{
    OrderedIdentity, OrderedIdentityDirectory, OrderedIdentityIndex, OrderedIdentityIndexSnapshot,
    OrderedIdentityProvider, OrderedIdentityProviderKey, OrderedIdentityProviderRegistry,
    OrderedIdentityReadSnapshot,
};
use cognivium_types::CommitSeq;
use std::sync::atomic::AtomicBool;
use tower::ServiceExt;

const LABEL_ADMIN_VALIDITY: Duration = Duration::from_secs(300);

#[derive(Debug)]
struct IdentityOnlyProvider;

#[derive(Debug)]
struct IdentityOnlyDirectory(OrderedIdentityIndex);

impl OrderedIdentityDirectory for IdentityOnlyDirectory {
    fn apply_commit_fallible(
        &self,
        commit: CommitSeq,
        identities: &mut dyn Iterator<Item = cognivium_common::Result<OrderedIdentity>>,
    ) -> cognivium_common::Result<OrderedIdentityIndexSnapshot> {
        self.0.apply_commit_fallible(commit, identities)
    }

    fn capture(
        &self,
        expected: CommitSeq,
    ) -> cognivium_common::Result<Box<dyn OrderedIdentityReadSnapshot>> {
        Ok(Box::new(self.0.capture(expected)?))
    }

    fn snapshot(&self) -> cognivium_common::Result<OrderedIdentityIndexSnapshot> {
        self.0.snapshot()
    }
}

impl OrderedIdentityProvider for IdentityOnlyProvider {
    fn key(&self) -> OrderedIdentityProviderKey {
        OrderedIdentityProviderKey::builtin()
    }

    fn empty(
        &self,
        memory: SharedMemoryBudget,
    ) -> cognivium_common::Result<Arc<dyn OrderedIdentityDirectory>> {
        Ok(Arc::new(IdentityOnlyDirectory(
            OrderedIdentityIndex::empty(memory),
        )))
    }

    fn rebuild_fallible(
        &self,
        memory: SharedMemoryBudget,
        watermark: CommitSeq,
        identities: &mut dyn Iterator<Item = cognivium_common::Result<OrderedIdentity>>,
    ) -> cognivium_common::Result<Arc<dyn OrderedIdentityDirectory>> {
        Ok(Arc::new(IdentityOnlyDirectory(
            OrderedIdentityIndex::rebuild_fallible(memory, watermark, identities)?,
        )))
    }
}

fn identity_only_runtime() -> DatabaseRuntime {
    let registry = Arc::new(OrderedIdentityProviderRegistry::default());
    registry.register(Arc::new(IdentityOnlyProvider)).unwrap();
    DatabaseRuntime::default()
        .with_ordered_identity_registry(registry)
        .unwrap()
}

#[derive(Debug)]
struct RelationshipIds {
    claims: Vec<String>,
    evidence: Vec<String>,
}

fn label_principal() -> ObjectLabelPrincipal {
    ObjectLabelPrincipal::bootstrap(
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
            expires_at: Deadline::after(LABEL_ADMIN_VALIDITY),
        },
    )
    .unwrap()
}

fn label_object(
    database: &Database,
    principal: &ObjectLabelPrincipal,
    key: &str,
    target: ObjectLabelTarget,
    version: u64,
    commit: u64,
) {
    database
        .update_object_labels(
            principal,
            key,
            &ObjectLabelUpdateRequest {
                target,
                expected_object_version: version,
                expected_object_commit: commit,
                expected_revision: None,
                metadata: ObjectLabelMetadata {
                    workspace: Some("space-a".into()),
                    owner: Some("reader".into()),
                    classification: Some("private".into()),
                    source: Some("relationship-http-fixture".into()),
                    labels: BTreeMap::new(),
                    denied: false,
                },
                deadline_ms: 30_000,
            },
        )
        .unwrap();
}

fn relationship_fixture() -> (Fixture, RelationshipIds) {
    relationship_fixture_with_extra_targets(0)
}

fn relationship_fixture_with_extra_targets(extra_targets: usize) -> (Fixture, RelationshipIds) {
    relationship_fixture_with_counts_and_runtime(extra_targets, 0, None, DatabaseRuntime::default())
}

fn relationship_fixture_with_extra_targets_and_runtime(
    extra_targets: usize,
    runtime: DatabaseRuntime,
) -> (Fixture, RelationshipIds) {
    relationship_fixture_with_counts_and_runtime(extra_targets, 0, None, runtime)
}

fn relationship_fixture_with_extra_evidence(extra_evidence: usize) -> (Fixture, RelationshipIds) {
    relationship_fixture_with_counts_and_runtime(
        0,
        extra_evidence,
        None,
        DatabaseRuntime::default(),
    )
}

fn relationship_fixture_with_unlabeled_evidence() -> (Fixture, RelationshipIds) {
    relationship_fixture_with_counts_and_runtime(0, 0, Some(1), DatabaseRuntime::default())
}

fn relationship_fixture_with_counts_and_runtime(
    extra_targets: usize,
    extra_evidence: usize,
    unlabeled_evidence: Option<usize>,
    runtime: DatabaseRuntime,
) -> (Fixture, RelationshipIds) {
    let mut ids = RelationshipIds {
        claims: Vec::new(),
        evidence: Vec::new(),
    };
    let fixture = fixture_with_runtime_and_pre_anchor(
        |_| {},
        runtime,
        |database| {
            let principal = label_principal();
            for (id, canonical_id) in [
                ("relationship-subject", "entity:http:subject"),
                ("relationship-object", "entity:http:object"),
            ] {
                let request: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
                    "id":id,
                    "payload":{
                        "kind":"entity",
                        "canonical_id":canonical_id,
                        "entity_type":"relationship-http",
                        "state":"active"
                    }
                }))
                .unwrap();
                let written = database.upsert_resource("tenant-a", id, &request).unwrap();
                label_object(
                    database,
                    &principal,
                    &format!("relationship-label-{id}"),
                    ObjectLabelTarget {
                        kind: ObjectKind::Entity,
                        id: written.id,
                    },
                    1,
                    written.commit_seq,
                );
            }
            for ordinal in 0..extra_targets {
                let id = format!("relationship-extra-{ordinal:03}");
                let request: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
                    "id":id,
                    "payload":{
                        "kind":"entity",
                        "canonical_id":format!("entity:http:extra:{ordinal:03}"),
                        "entity_type":"relationship-http-extra",
                        "state":"active"
                    }
                }))
                .unwrap();
                let written = database.upsert_resource("tenant-a", &id, &request).unwrap();
                label_object(
                    database,
                    &principal,
                    &format!("relationship-label-extra-{ordinal:03}"),
                    ObjectLabelTarget {
                        kind: ObjectKind::Entity,
                        id: written.id,
                    },
                    1,
                    written.commit_seq,
                );
            }

            for ordinal in 0..3 + extra_evidence {
                let observation: crate::model::ObservationInput =
                    serde_json::from_value(serde_json::json!({
                        "subject":"entity:http:subject",
                        "predicate":format!("relationship-http-{ordinal}"),
                        "object":{"type":"resource","value":"entity:http:object"},
                        "valid_from":0,
                        "valid_to":1000,
                        "confidence":0.99,
                        "text":format!("relationship http {ordinal}"),
                        "embedding":[1.0,0.0],
                        "evidence":{
                            "artifact_uri":format!("urn:relationship-http:{ordinal}"),
                            "content_hash":format!("sha256:relationship-http-{ordinal}"),
                            "locator":format!("record:{ordinal}"),
                            "trust":0.99
                        }
                    }))
                    .unwrap();
                let written = database
                    .ingest(
                        "tenant-a",
                        &format!("relationship-http-ingest-{ordinal}"),
                        observation,
                    )
                    .unwrap();
                let claim = written.claim_ids[0].clone();
                let evidence = database.test_current_claim(&claim).unwrap().evidence_ids[0].clone();
                label_object(
                    database,
                    &principal,
                    &format!("relationship-claim-label-{ordinal}"),
                    ObjectLabelTarget {
                        kind: ObjectKind::Claim,
                        id: claim.clone(),
                    },
                    written.commit_seq,
                    written.commit_seq,
                );
                if unlabeled_evidence != Some(ordinal) {
                    label_object(
                        database,
                        &principal,
                        &format!("relationship-evidence-label-{ordinal}"),
                        ObjectLabelTarget {
                            kind: ObjectKind::Evidence,
                            id: evidence.clone(),
                        },
                        1,
                        written.commit_seq,
                    );
                }
                ids.claims.push(claim);
                ids.evidence.push(evidence);
            }
        },
    );
    ids.claims.sort();
    ids.evidence.sort();
    publish_relationship_policy(
        &fixture,
        2,
        1,
        &["subject", "object", "evidenced_by", "related"],
        "relationship-http-policy-2",
    );
    (fixture, ids)
}

fn publish_relationship_policy(
    fixture: &Fixture,
    generation: u64,
    expected_generation: u64,
    relationship_types: &[&str],
    idempotency_key: &str,
) {
    let path = fixture
        .root
        .path()
        .join(format!("relationship-policy-{generation}.json"));
    private(
        &path,
        serde_json::json!({
            "format":"cognivium.object-policy.v1",
            "tenant":"tenant-a",
            "generation":generation,
            "rules":[
                {
                    "id":"manage",
                    "effect":"allow",
                    "actions":["security.policy.manage","security.labels.manage","security.labels.read"],
                    "selector":{"subjects":["admin"]},
                    "fields":{"all":true,"names":[]}
                },
                {
                    "id":"relationship-nodes",
                    "effect":"allow",
                    "actions":["resource.read"],
                    "selector":{
                        "subjects":["reader"],
                        "purposes":["research"],
                        "workspaces":["space-a"],
                        "classifications":["private"],
                        "owners":["reader"],
                        "kinds":["claim","entity","evidence"]
                    },
                    "fields":{"all":true,"names":[]}
                },
                {
                    "id":"relationship-edges",
                    "effect":"allow",
                    "actions":["resource.read"],
                    "selector":{
                        "subjects":["reader"],
                        "purposes":["research"],
                        "workspaces":["space-a"],
                        "classifications":["private"],
                        "owners":["reader"],
                        "kinds":["relationship"],
                        "relationship_types":relationship_types,
                        "relationship_directions":["outgoing"]
                    },
                    "fields":{"all":true,"names":[]}
                }
            ]
        })
        .to_string(),
    );
    fixture
        .control
        .publish_policy_file(
            &fixture.db,
            "tenant-a",
            &path,
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(expected_generation),
                idempotency_key,
                bootstrap: false,
            },
            &mut fixture.control.operation_budget(),
        )
        .unwrap();
    fixture
        .control
        .refresh(&fixture.db, &AtomicBool::new(false))
        .unwrap();
}

fn query_request(path: &str, key: &str, body: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(path)
        .header("authorization", format!("Bearer {key}"))
        .header("content-type", "application/json")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn execute(
    app: &axum::Router,
    path: &str,
    key: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let response = app
        .clone()
        .oneshot(query_request(path, key, body))
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

fn relationship_queries(ids: &RelationshipIds) -> Vec<(&'static str, serde_json::Value)> {
    vec![
        (
            "subject",
            serde_json::json!({
                "cypher":"MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id ORDER BY c.id LIMIT 16",
                "valid_time":1,"max_scan_rows":64,"max_join_build_rows":16
            }),
        ),
        (
            "object",
            serde_json::json!({
                "cypher":"MATCH (c:Claim)-[:OBJECT]->(r:Resource) RETURN c.id, r.id ORDER BY c.id LIMIT 16",
                "valid_time":1,"max_scan_rows":64,"max_join_build_rows":16
            }),
        ),
        (
            "evidenced_by",
            serde_json::json!({
                "cypher":"MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN c.id, e.id ORDER BY c.id LIMIT 16",
                "valid_time":1,"max_scan_rows":64,"max_join_build_rows":16
            }),
        ),
        (
            "related",
            serde_json::json!({
                "cypher":format!(
                    "MATCH (c:Claim)-[:RELATED*1..1]->(n:Claim) WHERE c.id = '{}' RETURN n.id ORDER BY n.id LIMIT 16",
                    ids.claims[0]
                ),
                "valid_time":1,"max_scan_rows":64,"max_join_build_rows":16,
                "max_path_frontier":16,"max_expanded_edges":64
            }),
        ),
    ]
}

fn streaming_relationship_query(ids: &RelationshipIds, expected_kind: &str) -> serde_json::Value {
    let (_, mut query) = relationship_queries(ids)
        .into_iter()
        .find(|(kind, _)| *kind == expected_kind)
        .unwrap();
    query["cypher"] = serde_json::Value::String(
        query["cypher"]
            .as_str()
            .unwrap()
            .replace(" ORDER BY c.id", ""),
    );
    query
}

async fn collect_pages(
    app: &axum::Router,
    query: &serde_json::Value,
    execution: &str,
    expected_execution: &str,
) -> (Vec<serde_json::Value>, Vec<serde_json::Value>) {
    let mut request = serde_json::json!({
        "query":query,
        "page_rows":1,
        "execution":execution
    });
    let mut rows = Vec::new();
    let mut pages = Vec::new();
    for ordinal in 0..16_u64 {
        let (status, page) = execute(app, "/v1/query/pages", "http-reader-key", request).await;
        assert_eq!(status, StatusCode::OK, "{execution}: {page}");
        assert_eq!(page["receipt"]["ordinal"], ordinal);
        assert_eq!(page["receipt"]["row_offset"], rows.len());
        assert_eq!(
            page["receipt"]["execution"]
                .as_str()
                .unwrap_or("materialized"),
            expected_execution
        );
        rows.extend(page["rows"].as_array().unwrap().iter().cloned());
        let continuation = page["continuation"].as_str().map(str::to_owned);
        pages.push(page);
        let Some(continuation) = continuation else {
            assert_eq!(pages.last().unwrap()["complete"], true);
            return (rows, pages);
        };
        request = serde_json::json!({"continuation":continuation});
    }
    panic!("{execution} relationship pages did not terminate");
}

#[tokio::test]
async fn governed_relationship_http_atomic_materialized_and_auto_pages_match() {
    let (fixture, ids) = relationship_fixture();
    let app = app(&fixture);
    let before = fixture.db.metrics().unwrap();
    for (kind, query) in relationship_queries(&ids) {
        let (status, atomic) = execute(&app, "/v1/query", "http-reader-key", query.clone()).await;
        assert_eq!(status, StatusCode::OK, "{kind}: {atomic}");
        let expected = atomic["rows"].as_array().unwrap();
        assert!(expected.len() >= 2, "{kind}: {atomic}");
        for execution in ["materialized", "auto"] {
            let (rows, pages) = collect_pages(&app, &query, execution, "materialized").await;
            assert_eq!(&rows, expected, "{kind}/{execution}");
            assert_eq!(pages[0]["snapshot_seq"], atomic["snapshot_seq"]);
            assert_eq!(pages.len(), expected.len(), "{kind}/{execution}");
            for page in pages {
                assert_eq!(page["snapshot_seq"], atomic["snapshot_seq"]);
                assert_eq!(
                    page["receipt"]["total_rows"].as_u64().unwrap(),
                    expected.len() as u64
                );
            }
        }
    }
    let after = fixture.db.metrics().unwrap();
    assert_eq!(
        after.query_page_auto_fallbacks_total,
        before.query_page_auto_fallbacks_total + 4
    );
    assert_eq!(
        after.query_page_active_sessions,
        before.query_page_active_sessions + 8
    );
    assert_eq!(
        after.query_page_active_tokens,
        before.query_page_active_tokens + 8
    );
}

#[tokio::test]
async fn governed_subject_object_and_evidence_streaming_pages_match_atomic_and_materialized() {
    let (fixture, ids) = relationship_fixture();
    let app = app(&fixture);
    let before = fixture.db.metrics().unwrap();
    for kind in ["subject", "object", "evidenced_by"] {
        let query = streaming_relationship_query(&ids, kind);
        let (status, atomic) = execute(&app, "/v1/query", "http-reader-key", query.clone()).await;
        assert_eq!(status, StatusCode::OK, "{kind}: {atomic}");
        let expected = atomic["rows"].as_array().unwrap();
        assert_eq!(expected.len(), 3, "{kind}: {atomic}");

        let (materialized, _) = collect_pages(&app, &query, "materialized", "materialized").await;
        assert_eq!(&materialized, expected, "{kind}/materialized");
        for execution in ["streaming", "auto"] {
            let (rows, pages) = collect_pages(&app, &query, execution, "streaming").await;
            assert_eq!(&rows, expected, "{kind}/{execution}");
            assert_eq!(pages[0]["snapshot_seq"], atomic["snapshot_seq"]);
            assert!(
                (expected.len()..=expected.len() + 1).contains(&pages.len()),
                "{kind}/{execution}: {pages:?}"
            );
            let page_count = pages.len();
            for (ordinal, page) in pages.into_iter().enumerate() {
                assert_eq!(page["snapshot_seq"], atomic["snapshot_seq"]);
                if ordinal + 1 == page_count {
                    assert_eq!(page["receipt"]["total_rows"], expected.len());
                    if page_count > expected.len() {
                        assert!(page["rows"].as_array().unwrap().is_empty());
                    }
                } else {
                    assert!(page["receipt"]["total_rows"].is_null());
                }
            }
        }
    }
    let after = fixture.db.metrics().unwrap();
    assert_eq!(
        after.query_page_auto_fallbacks_total,
        before.query_page_auto_fallbacks_total
    );
    assert_eq!(
        after.query_page_streaming_sessions_total,
        before.query_page_streaming_sessions_total + 6
    );
}

#[tokio::test]
async fn governed_evidence_streaming_filters_unlabeled_targets_and_target_predicates() {
    let (fixture, ids) = relationship_fixture_with_unlabeled_evidence();
    let app = app(&fixture);
    let query = streaming_relationship_query(&ids, "evidenced_by");
    let (status, atomic) = execute(&app, "/v1/query", "http-reader-key", query.clone()).await;
    assert_eq!(status, StatusCode::OK, "{atomic}");
    let expected = atomic["rows"].as_array().unwrap();
    assert_eq!(expected.len(), 2, "{atomic}");

    let (materialized, _) = collect_pages(&app, &query, "materialized", "materialized").await;
    assert_eq!(&materialized, expected);
    for execution in ["streaming", "auto"] {
        let (rows, pages) = collect_pages(&app, &query, execution, "streaming").await;
        assert_eq!(&rows, expected, "{execution}");
        assert_eq!(
            pages.last().unwrap()["receipt"]["source_scanned_rows"],
            8,
            "an unlabeled Evidence must be denied before its authority point read"
        );
    }

    let mut filtered = query;
    filtered["cypher"] = serde_json::Value::String(
        filtered["cypher"]
            .as_str()
            .unwrap()
            .replace(" RETURN", " WHERE e.trust = 0 RETURN"),
    );
    let (status, atomic) = execute(&app, "/v1/query", "http-reader-key", filtered.clone()).await;
    assert_eq!(status, StatusCode::OK, "{atomic}");
    assert!(atomic["rows"].as_array().unwrap().is_empty());
    let (rows, pages) = collect_pages(&app, &filtered, "streaming", "streaming").await;
    assert!(rows.is_empty());
    assert_eq!(pages.len(), 1);
    assert!(pages[0]["complete"].as_bool().unwrap());
}

#[tokio::test]
async fn governed_relationship_streaming_applies_skip_limit_and_cumulative_budgets() {
    let (fixture, ids) = relationship_fixture();
    let app = app(&fixture);
    let mut query = streaming_relationship_query(&ids, "subject");
    query["cypher"] = serde_json::Value::String(
        query["cypher"]
            .as_str()
            .unwrap()
            .replace("LIMIT 16", "SKIP 1 LIMIT 1"),
    );
    let (status, atomic) = execute(&app, "/v1/query", "http-reader-key", query.clone()).await;
    assert_eq!(status, StatusCode::OK, "{atomic}");
    let (rows, pages) = collect_pages(&app, &query, "streaming", "streaming").await;
    assert_eq!(rows, atomic["rows"].as_array().unwrap().clone());
    assert_eq!(rows.len(), 1);
    assert_eq!(pages.len(), 1);
    assert!(pages[0]["complete"].as_bool().unwrap());

    let before = fixture.db.metrics().unwrap();
    for kind in ["subject", "evidenced_by"] {
        let mut scan_limited = streaming_relationship_query(&ids, kind);
        scan_limited["max_scan_rows"] = 2.into();
        let (status, failure) = execute(
            &app,
            "/v1/query/pages",
            "http-reader-key",
            serde_json::json!({
                "query":scan_limited,"page_rows":3,"execution":"streaming"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{kind}: {failure}");
        assert!(failure.get("rows").is_none(), "{kind}: {failure}");
        assert!(failure.get("continuation").is_none(), "{kind}: {failure}");

        let mut edge_limited = streaming_relationship_query(&ids, kind);
        edge_limited["max_expanded_edges"] = 1.into();
        let (status, failure) = execute(
            &app,
            "/v1/query/pages",
            "http-reader-key",
            serde_json::json!({
                "query":edge_limited,"page_rows":2,"execution":"streaming"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{kind}: {failure}");
        assert!(failure.get("rows").is_none(), "{kind}: {failure}");
        assert!(failure.get("continuation").is_none(), "{kind}: {failure}");
    }
    let after = fixture.db.metrics().unwrap();
    assert_eq!(
        after.query_page_issued_tokens_total,
        before.query_page_issued_tokens_total
    );
}

#[tokio::test]
async fn governed_relationship_streaming_token_binds_credential_and_edge_generation() {
    let (fixture, ids) = relationship_fixture();
    let app = app(&fixture);
    let query = streaming_relationship_query(&ids, "subject");
    let (status, first) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({"query":query,"page_rows":1,"execution":"streaming"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["receipt"]["execution"], "streaming");
    let token = first["continuation"].as_str().unwrap().to_owned();

    let (status, wrong) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key-2",
        serde_json::json!({"continuation":token}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{wrong}");
    let (status, second) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({"continuation":token}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let successor = second["continuation"].as_str().unwrap().to_owned();

    publish_relationship_policy(
        &fixture,
        3,
        2,
        &["object", "evidenced_by", "related"],
        "relationship-streaming-policy-3",
    );
    let (status, revoked) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({"continuation":successor}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{revoked}");
    assert!(revoked.get("rows").is_none());
    assert!(revoked.get("continuation").is_none());

    let query = streaming_relationship_query(&ids, "subject");
    let (rows, _) = collect_pages(&app, &query, "streaming", "streaming").await;
    assert!(rows.is_empty());
    let (status, atomic) = execute(&app, "/v1/query", "http-reader-key", query).await;
    assert_eq!(status, StatusCode::OK, "{atomic}");
    assert!(atomic["rows"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn governed_evidence_streaming_token_binds_credential_and_edge_generation() {
    let (fixture, ids) = relationship_fixture();
    let app = app(&fixture);
    let query = streaming_relationship_query(&ids, "evidenced_by");
    let (status, first) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({"query":query,"page_rows":1,"execution":"streaming"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["receipt"]["execution"], "streaming");
    let token = first["continuation"].as_str().unwrap().to_owned();

    let (status, wrong) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key-2",
        serde_json::json!({"continuation":token}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{wrong}");
    let (status, second) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({"continuation":token}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let successor = second["continuation"].as_str().unwrap().to_owned();

    publish_relationship_policy(
        &fixture,
        3,
        2,
        &["subject", "object", "related"],
        "evidence-streaming-policy-3",
    );
    let (status, revoked) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({"continuation":successor}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{revoked}");
    assert!(revoked.get("rows").is_none());
    assert!(revoked.get("continuation").is_none());

    let query = streaming_relationship_query(&ids, "evidenced_by");
    let (rows, _) = collect_pages(&app, &query, "streaming", "streaming").await;
    assert!(rows.is_empty());
    let (status, atomic) = execute(&app, "/v1/query", "http-reader-key", query).await;
    assert_eq!(status, StatusCode::OK, "{atomic}");
    assert!(atomic["rows"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn governed_relationship_streaming_session_memory_does_not_scale_with_target_cardinality() {
    async fn retained(extra_targets: usize) -> usize {
        let (fixture, ids) = relationship_fixture_with_extra_targets(extra_targets);
        let app = app(&fixture);
        let query = streaming_relationship_query(&ids, "subject");
        let (status, first) = execute(
            &app,
            "/v1/query/pages",
            "http-reader-key",
            serde_json::json!({"query":query,"page_rows":1,"execution":"streaming"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert!(first["continuation"].is_string());
        assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 1);
        fixture.db.metrics().unwrap().query_result_memory.used
    }

    let small = retained(0).await;
    let large = retained(32).await;
    assert!(
        small.abs_diff(large) <= 4 * 1024,
        "relationship session retained memory scaled with targets: {small} vs {large}"
    );
}

#[tokio::test]
async fn governed_evidence_streaming_session_memory_does_not_scale_with_evidence_cardinality() {
    async fn retained(extra_evidence: usize) -> usize {
        let (fixture, ids) = relationship_fixture_with_extra_evidence(extra_evidence);
        let app = app(&fixture);
        let mut query = streaming_relationship_query(&ids, "evidenced_by");
        query["cypher"] = serde_json::Value::String(
            query["cypher"]
                .as_str()
                .unwrap()
                .replace("LIMIT 16", "LIMIT 64"),
        );
        query["max_scan_rows"] = 128.into();
        query["max_expanded_edges"] = 128.into();
        let (status, first) = execute(
            &app,
            "/v1/query/pages",
            "http-reader-key",
            serde_json::json!({"query":query,"page_rows":1,"execution":"streaming"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert!(first["continuation"].is_string());
        assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 1);
        fixture.db.metrics().unwrap().query_result_memory.used
    }

    let small = retained(0).await;
    let large = retained(32).await;
    assert!(
        small.abs_diff(large) <= 4 * 1024,
        "Evidence session retained memory scaled with targets: {small} vs {large}"
    );
}

#[tokio::test]
async fn governed_relationship_prefix_avoids_unrelated_target_scan_budget() {
    let extra_targets = 32;
    let (fixture, ids) = relationship_fixture_with_extra_targets(extra_targets);
    let metrics = fixture.db.metrics().unwrap();
    assert!(metrics.ordered_relationship_target_available);
    assert_eq!(
        metrics.ordered_relationship_target_watermark,
        metrics.commit_seq
    );
    assert!(
        metrics.ordered_relationship_target_entries >= (extra_targets + 2) * 2,
        "every Entity id and canonical_id must be indexed: {metrics:?}"
    );
    let app = app(&fixture);
    for kind in ["subject", "object"] {
        let mut oracle = streaming_relationship_query(&ids, kind);
        oracle["max_scan_rows"] = 512.into();
        oracle["max_join_build_rows"] = 128.into();
        let (status, atomic) = execute(&app, "/v1/query", "http-reader-key", oracle).await;
        assert_eq!(status, StatusCode::OK, "{kind}: {atomic}");
        let expected = atomic["rows"].as_array().unwrap().clone();
        assert_eq!(expected.len(), 3);

        let mut bounded = streaming_relationship_query(&ids, kind);
        // Three admitted Claim sources plus their three exact target rows.
        // The 32 unrelated, fully authorized Resources must not consume scan.
        bounded["max_scan_rows"] = 6.into();
        let (rows, pages) = collect_pages(&app, &bounded, "streaming", "streaming").await;
        assert_eq!(rows, expected, "{kind}");
        // Governed receipts report authority reads, including the mandatory
        // source recheck before edge publication: 3 sources × 3 reads.
        assert_eq!(pages.last().unwrap()["receipt"]["source_scanned_rows"], 9);
    }
}

#[tokio::test]
async fn governed_relationship_streaming_falls_back_for_identity_only_provider() {
    let (fixture, ids) =
        relationship_fixture_with_extra_targets_and_runtime(16, identity_only_runtime());
    let metrics = fixture.db.metrics().unwrap();
    assert!(metrics.ordered_identity_available);
    assert!(!metrics.ordered_relationship_target_available);
    assert_eq!(
        metrics.ordered_relationship_target_startup_degradations_total,
        1
    );
    let app = app(&fixture);
    let mut query = streaming_relationship_query(&ids, "subject");

    let mut bounded = query.clone();
    bounded["max_scan_rows"] = 6.into();
    let before = fixture.db.metrics().unwrap();
    let (status, failure) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({
            "query":bounded,"page_rows":3,"execution":"streaming"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{failure}");
    assert!(failure.get("rows").is_none());
    assert!(failure.get("continuation").is_none());
    assert_eq!(
        fixture.db.metrics().unwrap().query_page_issued_tokens_total,
        before.query_page_issued_tokens_total
    );

    query["max_scan_rows"] = 128.into();
    let (rows, pages) = collect_pages(&app, &query, "streaming", "streaming").await;
    assert_eq!(rows.len(), 3);
    assert!(
        pages.last().unwrap()["receipt"]["source_scanned_rows"]
            .as_u64()
            .unwrap()
            > 9
    );
}

#[tokio::test]
async fn governed_relationship_explicit_streaming_rejects_before_token_publication() {
    let (fixture, ids) = relationship_fixture();
    let app = app(&fixture);
    let before = fixture.db.metrics().unwrap();
    let mut rejected = relationship_queries(&ids);
    rejected.push((
        "related_without_order",
        streaming_relationship_query(&ids, "related"),
    ));
    for (kind, query) in rejected {
        let (status, failure) = execute(
            &app,
            "/v1/query/pages",
            "http-reader-key",
            serde_json::json!({
                "query":query,
                "page_rows":1,
                "execution":"streaming"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{kind}: {failure}");
        assert_eq!(failure["code"], "QUERY_PAGE_REQUEST", "{kind}: {failure}");
        assert!(failure.get("rows").is_none(), "{kind}: {failure}");
        assert!(failure.get("continuation").is_none(), "{kind}: {failure}");
    }
    let after = fixture.db.metrics().unwrap();
    assert_eq!(
        after.query_page_streaming_rejections_total,
        before.query_page_streaming_rejections_total + 5
    );
    assert_eq!(
        after.query_page_issued_tokens_total,
        before.query_page_issued_tokens_total
    );
    assert_eq!(after.query_page_active_sessions, 0);
    assert_eq!(after.query_page_active_tokens, 0);
}

#[tokio::test]
async fn governed_relationship_page_token_binds_credential_and_policy_generation() {
    let (fixture, ids) = relationship_fixture();
    let app = app(&fixture);
    let query = relationship_queries(&ids)
        .into_iter()
        .find(|(kind, _)| *kind == "evidenced_by")
        .unwrap()
        .1;
    let (status, first) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({
            "query":query,
            "page_rows":1,
            "execution":"materialized"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let token = first["continuation"].as_str().unwrap().to_owned();

    let (status, wrong_credential) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key-2",
        serde_json::json!({"continuation":token}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{wrong_credential}");
    let (status, second) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({"continuation":token}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let successor = second["continuation"].as_str().unwrap().to_owned();

    publish_relationship_policy(
        &fixture,
        3,
        2,
        &["subject", "object", "related"],
        "relationship-http-policy-3",
    );
    let (status, revoked) = execute(
        &app,
        "/v1/query/pages",
        "http-reader-key",
        serde_json::json!({"continuation":successor}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{revoked}");
    assert!(revoked.get("rows").is_none());
    assert!(revoked.get("continuation").is_none());

    for execution in ["materialized", "auto"] {
        let (rows, pages) = collect_pages(&app, &query, execution, "materialized").await;
        assert!(rows.is_empty(), "{execution}: {rows:?}");
        assert_eq!(pages.len(), 1);
    }
    let (status, atomic) = execute(&app, "/v1/query", "http-reader-key", query).await;
    assert_eq!(status, StatusCode::OK, "{atomic}");
    assert!(atomic["rows"].as_array().unwrap().is_empty());
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 1);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_tokens, 1);
}
