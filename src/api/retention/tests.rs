use axum::body::to_bytes;
use axum::http::{Request, StatusCode};
use std::sync::Arc;
use tower::ServiceExt;

use super::*;
use crate::api::{ApiKeys, router};
use crate::engine::retention_control::tests::{fail, fixture, memory, unrelated};

#[cfg(target_os = "linux")]
mod process;

mod build;
mod catch_up;
mod dispatch;
mod reclamation;
mod scrub;
mod switch;
mod write;

const KEYS: &str = "legacy-key=system,reader-key=system|roles=reader,writer-key=system|roles=writer,index-key=system|roles=index_admin,operator-key=system|roles=operator,replica-key=system|roles=replica,tenant-owner=tenant-a|roles=owner,tenant-read=tenant-a|allow=retention.read,read-key=system|subject=admin-a|allow=retention.read,other-key=system|subject=admin-b|allow=retention.read,owner-key=system|roles=owner,denied-key=system|roles=owner|deny=retention.read";

fn app(db: Arc<crate::Database>) -> Router {
    router(db, ApiKeys::parse(KEYS).unwrap(), 4096)
}
fn request(uri: &str, credential: &str) -> Request<Body> {
    Request::builder()
        .uri(uri)
        .header("authorization", format!("Bearer {credential}"))
        .body(Body::empty())
        .unwrap()
}

async fn json(response: Response) -> serde_json::Value {
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    let length: usize = response.headers()[CONTENT_LENGTH]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    let bytes = to_bytes(response.into_body(), 131072).await.unwrap();
    assert_eq!(bytes.len(), length);
    serde_json::from_slice(&bytes).unwrap()
}

fn token_uri(position: &serde_json::Value, suffix: &str) -> String {
    let encoded: String = serde_json::to_string(position)
        .unwrap()
        .bytes()
        .map(|byte| format!("%{byte:02X}"))
        .collect();
    format!("/v1/retention/generations?continuation={encoded}{suffix}")
}

#[tokio::test]
async fn action_and_database_scope_authorize_before_query_and_path_parse() {
    let (_root, db) = fixture(1);
    let app = app(db);
    for key in [
        "legacy-key",
        "reader-key",
        "writer-key",
        "index-key",
        "operator-key",
        "replica-key",
        "tenant-owner",
        "tenant-read",
        "denied-key",
    ] {
        for uri in [
            "/v1/retention/generations?limit=invalid",
            "/v1/retention/generations/not-u64",
            "/v1/retention/health?unknown=value",
        ] {
            let response = app.clone().oneshot(request(uri, key)).await.unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{key} {uri}");
            assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        }
    }
    for key in ["read-key", "owner-key"] {
        let response = app
            .clone()
            .oneshot(request("/v1/retention/generations?limit=invalid", key))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/retention/generations/not-u64")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn public_http_pages_get_health_and_unrelated_commit_keep_contract() {
    let (_root, db) = fixture(3);
    let app = app(db.clone());
    let first = json(
        app.clone()
            .oneshot(request("/v1/retention/generations?limit=1", "read-key"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(first["rows"][0]["generation"], 1);
    assert_eq!(first["examined"], 1);
    assert_eq!(first["revision"], 3);
    unrelated(&db);
    let next = json(
        app.clone()
            .oneshot(request(
                &token_uri(&first["continuation"], "&limit=2"),
                "read-key",
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(next["rows"][0]["generation"], 2);
    assert_eq!(next["rows"][1]["generation"], 3);
    assert_eq!(next["continuation"], serde_json::Value::Null);
    let metadata = json(
        app.clone()
            .oneshot(request("/v1/retention/generations/2", "read-key"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(metadata["generation"], 2);
    for forbidden in [
        "provider_config",
        "descriptor",
        "manifest_digest",
        "failure_code",
        "path",
    ] {
        assert!(metadata.get(forbidden).is_none());
    }
    let health = json(
        app.clone()
            .oneshot(request("/v1/retention/health", "read-key"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(health["total_generations"], 3);
    assert_eq!(health["building"], 3);
    assert_eq!(health["runtime_phase"], "unavailable");
    assert_eq!(health["runtime_generation"], serde_json::Value::Null);
    assert_eq!(
        app.clone()
            .oneshot(request("/v1/retention/generations/4", "read-key"))
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        app.oneshot(request("/v1/retention/generations/0", "read-key"))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn public_http_stale_tampered_and_wrong_subject_are_coded_conflicts() {
    let (_root, db) = fixture(2);
    let app = app(db.clone());
    let page = json(
        app.clone()
            .oneshot(request("/v1/retention/generations?limit=1", "read-key"))
            .await
            .unwrap(),
    )
    .await;
    let uri = token_uri(&page["continuation"], "");
    let response = app
        .clone()
        .oneshot(request(&uri, "other-key"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let error: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(error["code"], "RETENTION_CATALOG_CURSOR");
    assert_eq!(error["retryable"], false);
    let mut changed = page["continuation"].clone();
    changed["after_generation"] = serde_json::json!(2);
    assert_eq!(
        app.clone()
            .oneshot(request(&token_uri(&changed, ""), "read-key"))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    fail(&db, 2);
    assert_eq!(
        app.oneshot(request(&uri, "read-key"))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn public_http_zero_match_pages_advance_by_examined_not_result_count() {
    let (_root, db) = fixture(3);
    fail(&db, 3);
    let app = app(db);
    let suffix = "&state=failed&maximum_examined=1";
    let mut page = json(
        app.clone()
            .oneshot(request(
                "/v1/retention/generations?state=failed&maximum_examined=1",
                "read-key",
            ))
            .await
            .unwrap(),
    )
    .await;
    for after in [1, 2] {
        assert_eq!(page["rows"], serde_json::json!([]));
        assert_eq!(page["examined"], 1);
        assert_eq!(page["continuation"]["after_generation"], after);
        page = json(
            app.clone()
                .oneshot(request(
                    &token_uri(&page["continuation"], suffix),
                    "read-key",
                ))
                .await
                .unwrap(),
        )
        .await;
    }
    assert_eq!(page["rows"][0]["generation"], 3);
    assert_eq!(page["continuation"], serde_json::Value::Null);
}

#[tokio::test]
async fn public_http_rejects_unknown_duplicate_oversized_and_invalid_limits() {
    let (_root, db) = fixture(1);
    let app = app(db);
    let queries = [
        "tenant=system".into(),
        "limit=1&limit=2".into(),
        "limit=257".into(),
        "maximum_examined=4097".into(),
        "maximum_output_bytes=131073".into(),
        "maximum_output_bytes=2047".into(),
        "deadline_ms=0".into(),
        "deadline_ms=30001".into(),
        "continuation=not-json".into(),
        format!("continuation={}", "x".repeat(513)),
        format!("continuation={}", "x".repeat(4097)),
    ];
    for query in queries {
        let response = app
            .clone()
            .oneshot(request(
                &format!("/v1/retention/generations?{query}"),
                "read-key",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{query}");
    }
    let response = app
        .oneshot(request(
            "/v1/retention/health?deadline_ms=1&deadline_ms=2",
            "read-key",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn public_http_changed_purpose_cannot_rebind_a_continuation() {
    let (_root, db) = fixture(2);
    let app = router(db, ApiKeys::parse("context-key=system|subject=admin-a|allow=retention.read|purposes=first+second|resources=retention|policy_generation=5").unwrap(),4096);
    let mut first = request("/v1/retention/generations?limit=1", "context-key");
    first.headers_mut().insert(
        crate::api::PURPOSE_HEADER,
        HeaderValue::from_static("first"),
    );
    let page = json(app.clone().oneshot(first).await.unwrap()).await;
    let mut next = request(&token_uri(&page["continuation"], ""), "context-key");
    next.headers_mut().insert(
        crate::api::PURPOSE_HEADER,
        HeaderValue::from_static("second"),
    );
    assert_eq!(
        app.oneshot(next).await.unwrap().status(),
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn public_http_body_and_cloned_bytes_own_fees_until_last_drop() {
    let (_root, db) = fixture(1);
    let memory = memory(&db);
    let app = app(db.clone());
    let response = app
        .clone()
        .oneshot(request("/v1/retention/health", "read-key"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(memory.usage().used > 0);
    let bytes = to_bytes(response.into_body(), 2048).await.unwrap();
    let clone = bytes.clone();
    drop(bytes);
    drop(app);
    drop(db);
    assert!(memory.usage().used > 0);
    drop(clone);
    assert_eq!(memory.usage().used, 0);
}
