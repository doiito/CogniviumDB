use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use cognivium_client::Endpoint;
use cogniviumdb::api::{ApiKeys, router};
use cogniviumdb::{Database, DatabaseConfig};
use serde_json::{Value, json};
use tower::ServiceExt;

fn request(method: &str, uri: &str, key: Option<&str>, body: Body) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", "Bearer contradiction-key");
    if key.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    if let Some(key) = key {
        builder = builder.header("idempotency-key", key);
    }
    builder.body(body).unwrap()
}

async fn json_body(response: axum::response::Response) -> Value {
    serde_json::from_slice(&to_bytes(response.into_body(), 256 * 1024).await.unwrap()).unwrap()
}

#[tokio::test]
async fn http_contradiction_lifecycle_is_atomic_pageable_and_snapshot_readable() {
    let current = std::env::current_dir().unwrap();
    let directory = tempfile::tempdir_in(current).unwrap();
    let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let app = router(
        database.clone(),
        ApiKeys::parse("contradiction-key=tenant-a").unwrap(),
        256 * 1024,
    );

    let mut claim_ids = Vec::new();
    for (ordinal, value) in [(1, "online"), (2, "offline")] {
        let body = json!({
            "subject": "entity:shared",
            "predicate": "state",
            "object": {"type": "string", "value": value},
            "valid_from": 0,
            "valid_to": 1_000,
            "confidence": 0.99,
            "evidence": {
                "artifact_uri": format!("urn:contradiction:e2e:{ordinal}"),
                "content_hash": format!("sha256:contradiction-e2e-{ordinal}"),
                "locator": "line:1",
                "trust": 0.99
            }
        });
        let response = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/knowledge/external-observations",
                Some(&format!("create-{ordinal}")),
                Body::from(body.to_string()),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let value = json_body(response).await;
        claim_ids.push(value["claimIds"][0].as_str().unwrap().to_owned());
    }
    let claims = database.current_claims("tenant-a", 1, None, 10).unwrap();
    let claim = |id: &str| claims.iter().find(|claim| claim.id == id).unwrap();
    let left_evidence = claim(&claim_ids[0]).evidence_ids[0].clone();
    let right_evidence = claim(&claim_ids[1]).evidence_ids[0].clone();
    let open_body = json!({
        "claims": [
            {"claim_id": claim_ids[1], "expected_system_from": 2},
            {"claim_id": claim_ids[0], "expected_system_from": 1}
        ],
        "evidence_links": [
            {"claim_id": claim_ids[0], "evidence_id": left_evidence, "polarity": "support"},
            {"claim_id": claim_ids[1], "evidence_id": right_evidence, "polarity": "support"},
            {"claim_id": claim_ids[0], "evidence_id": right_evidence, "polarity": "refute"},
            {"claim_id": claim_ids[1], "evidence_id": left_evidence, "polarity": "refute"}
        ],
        "actor": "reviewer-e2e",
        "reason_code": "VALUE_CONFLICT",
        "reason": "independent sources disagree"
    })
    .to_string();
    let response = app
        .clone()
        .oneshot(request(
            "POST",
            Endpoint::open_contradiction().path_and_query(),
            Some("open"),
            Body::from(open_body.clone()),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let opened = json_body(response).await;
    assert_eq!(opened["commit_seq"], 3);
    let relation_id = opened["resource_id"].as_str().unwrap();

    let replay = app
        .clone()
        .oneshot(request(
            "POST",
            Endpoint::open_contradiction().path_and_query(),
            Some("open"),
            Body::from(open_body),
        ))
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(json_body(replay).await["idempotent_replay"], true);

    let exact = Endpoint::get_contradiction(relation_id, None).unwrap();
    let response = app
        .clone()
        .oneshot(request("GET", exact.path_and_query(), None, Body::empty()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["status"], "open");

    let page = Endpoint::contradictions_for_claim(&claim_ids[0], false, None, 1).unwrap();
    let response = app
        .clone()
        .oneshot(request("GET", page.path_and_query(), None, Body::empty()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let value = json_body(response).await;
    assert_eq!(value["relations"].as_array().unwrap().len(), 1);
    assert_eq!(value["relations"][0]["id"], relation_id);

    let current = database.current_claims("tenant-a", 1, None, 10).unwrap();
    let current_version = |id: &str| {
        current
            .iter()
            .find(|claim| claim.id == id)
            .unwrap()
            .system_from
    };
    let resolution = json!({
        "expected_relation_system_from": 3,
        "claims": [
            {"claim_id": claim_ids[0], "expected_system_from": current_version(&claim_ids[0])},
            {"claim_id": claim_ids[1], "expected_system_from": current_version(&claim_ids[1])}
        ],
        "resolution": {
            "kind": "dominant_claim",
            "dominant_claim_id": claim_ids[0],
            "resolver": {"kind": "reviewer", "id": "reviewer-e2e"},
            "reason_code": "SOURCE_AUTHORITY",
            "reason": "left source is authoritative"
        }
    });
    let endpoint = Endpoint::resolve_contradiction(relation_id).unwrap();
    let response = app
        .clone()
        .oneshot(request(
            "POST",
            endpoint.path_and_query(),
            Some("resolve"),
            Body::from(resolution.to_string()),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["commit_seq"], 4);

    let historical = Endpoint::get_contradiction(relation_id, Some(3)).unwrap();
    let response = app
        .clone()
        .oneshot(request(
            "GET",
            historical.path_and_query(),
            None,
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["status"], "open");

    let open_only = Endpoint::contradictions_for_claim(&claim_ids[0], false, None, 10).unwrap();
    let response = app
        .clone()
        .oneshot(request(
            "GET",
            open_only.path_and_query(),
            None,
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(json_body(response).await["relations"], json!([]));
    let audit = Endpoint::contradictions_for_claim(&claim_ids[0], true, None, 10).unwrap();
    let response = app
        .oneshot(request("GET", audit.path_and_query(), None, Body::empty()))
        .await
        .unwrap();
    assert_eq!(
        json_body(response).await["relations"][0]["status"],
        "resolved"
    );
}
