use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use cogniviumdb::api::{ApiKeys, router};
use cogniviumdb::{Database, DatabaseConfig};
use serde_json::Value;
use tower::ServiceExt;

fn write_request(uri: &str, idempotency_key: &str, body: &'static str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .header("authorization", "Bearer lifecycle-key")
        .header("idempotency-key", idempotency_key)
        .body(Body::from(body))
        .unwrap()
}

#[tokio::test]
async fn http_claim_contest_and_resolution_reach_authoritative_current_view() {
    let directory = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let app = router(
        database,
        ApiKeys::parse("lifecycle-key=tenant-a").unwrap(),
        64 * 1024,
    );

    let response = app
        .clone()
        .oneshot(write_request(
            "/v1/knowledge/external-observations",
            "create",
            r#"{"subject":"entity:a","predicate":"state","object":{"type":"string","value":"online"},"valid_from":0,"confidence":0.99,"evidence":{"artifact_uri":"urn:lifecycle:e2e","content_hash":"sha256:lifecycle-e2e","locator":"line:1","trust":0.99}}"#,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap();
    let claim_id = body["claimIds"][0].as_str().unwrap();
    let transition_uri = format!("/v1/knowledge/claims/{claim_id}/transitions");

    let contested = Request::builder()
        .method("POST")
        .uri(&transition_uri)
        .header("content-type", "application/json")
        .header("authorization", "Bearer lifecycle-key")
        .header("idempotency-key", "contest")
        .body(Body::from(
            r#"{"expected_system_from":1,"new_status":"contested","actor":"reviewer","reason":"counter evidence"}"#,
        ))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(contested).await.unwrap().status(),
        StatusCode::OK
    );

    let resolved = Request::builder()
        .method("POST")
        .uri(&transition_uri)
        .header("content-type", "application/json")
        .header("authorization", "Bearer lifecycle-key")
        .header("idempotency-key", "resolve")
        .body(Body::from(
            r#"{"expected_system_from":2,"new_status":"verified","actor":"reviewer","reason":"support accepted"}"#,
        ))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(resolved).await.unwrap().status(),
        StatusCode::OK
    );

    let current = Request::builder()
        .uri("/v1/knowledge/claims/current?valid_time=0&snapshot_seq=3&limit=10")
        .header("authorization", "Bearer lifecycle-key")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(current).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let claims: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(claims.as_array().unwrap().len(), 1);
    assert_eq!(claims[0]["id"], claim_id);
    assert_eq!(claims[0]["status"], "verified");
    assert_eq!(claims[0]["system_from"], 3);
}

#[tokio::test]
async fn http_batch_transition_is_atomic_and_idempotent() {
    let directory = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let app = router(
        database,
        ApiKeys::parse("lifecycle-key=tenant-a").unwrap(),
        64 * 1024,
    );
    let mut claims = Vec::new();
    for (ordinal, key) in [(1, "batch-create-1"), (2, "batch-create-2")] {
        let body = format!(
            "{{\"subject\":\"entity:{ordinal}\",\"predicate\":\"state\",\"object\":{{\"type\":\"string\",\"value\":\"online\"}},\"valid_from\":0,\"confidence\":0.99,\"evidence\":{{\"artifact_uri\":\"urn:batch:{ordinal}\",\"content_hash\":\"sha256:batch-{ordinal}\",\"locator\":\"line:1\",\"trust\":0.99}}}}"
        );
        let request = Request::builder()
            .method("POST")
            .uri("/v1/knowledge/external-observations")
            .header("content-type", "application/json")
            .header("authorization", "Bearer lifecycle-key")
            .header("idempotency-key", key)
            .body(Body::from(body))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let value: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap())
                .unwrap();
        claims.push((value["claimIds"][0].as_str().unwrap().to_owned(), ordinal));
    }
    let body = serde_json::json!({
        "items": claims.iter().rev().map(|(claim_id, seq)| serde_json::json!({
            "claim_id": claim_id,
            "expected_system_from": seq,
        })).collect::<Vec<_>>(),
        "new_status": "rejected",
        "actor": "reviewer",
        "reason": "source retracted",
    })
    .to_string();
    let batch_request = |body: String| {
        Request::builder()
            .method("POST")
            .uri("/v1/knowledge/claims/batch-transitions")
            .header("content-type", "application/json")
            .header("authorization", "Bearer lifecycle-key")
            .header("idempotency-key", "batch-reject")
            .body(Body::from(body))
            .unwrap()
    };
    let response = app
        .clone()
        .oneshot(batch_request(body.clone()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let committed: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(committed["commit_seq"], 3);
    assert_eq!(committed["idempotent_replay"], false);
    let response = app.clone().oneshot(batch_request(body)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let replay: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(replay["resource_id"], committed["resource_id"]);
    assert_eq!(replay["idempotent_replay"], true);

    let current = Request::builder()
        .uri("/v1/knowledge/claims/current?valid_time=0&snapshot_seq=3&limit=10")
        .header("authorization", "Bearer lifecycle-key")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(current).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let visible: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(visible.as_array().unwrap().len(), 0);
}
