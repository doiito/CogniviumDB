use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use super::*;
use crate::Database;
use crate::api::{ApiKeys, router};
use crate::engine::DatabaseConfig;
use crate::model::ContextRegistrationRequest;

fn app(database: Arc<crate::Database>) -> Router {
    router(
        database,
        ApiKeys::parse("schema-key=tenant-a|roles=reader").unwrap(),
        1024 * 1024,
    )
}

fn request(uri: &str, authorized: bool) -> Request<Body> {
    Request::builder()
        .uri(uri)
        .header(
            "authorization",
            if authorized {
                "Bearer schema-key"
            } else {
                "Bearer invalid-key"
            },
        )
        .body(Body::empty())
        .unwrap()
}

fn register(database: &crate::Database, key: &str, id: &str) {
    database
        .register_context(
            "tenant-a",
            key,
            &ContextRegistrationRequest {
                context_id: id.into(),
                document: serde_json::json!({
                    "@context":{"label":"urn:label"},
                    "fixture_id":id
                }),
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
}

#[tokio::test]
async fn context_pages_have_exact_owned_no_store_wire_and_stable_continuation() {
    let directory = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    register(&database, "page-a", "page-a");
    register(&database, "page-b", "page-b");
    let app = app(database.clone());
    let first = app
        .clone()
        .oneshot(request(
            "/v1/schema/contexts/pages?limit=1&maximum_output_bytes=4096&deadline_ms=30000",
            true,
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers()[CONTENT_TYPE], "application/json");
    assert_eq!(first.headers()[CACHE_CONTROL], "private, no-store");
    let declared: usize = first.headers()[CONTENT_LENGTH]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let active = database.metrics().unwrap().query_wire_memory.used;
    assert!(active > 0);
    let bytes = to_bytes(first.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(bytes.len(), declared);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, active);
    let first: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(first["rows"].as_array().unwrap().len(), 1);
    assert_eq!(first["examined"], 1);
    assert!(first["revision"].as_u64().unwrap() > 0);
    let continuation = first["continuation"].as_str().unwrap();
    assert!(continuation.is_ascii());
    assert!(!continuation.contains('='));
    let second_uri = format!(
        "/v1/schema/contexts/pages?limit=1&maximum_output_bytes=4096&deadline_ms=30000&continuation={continuation}"
    );
    drop(bytes);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);

    let second = app
        .clone()
        .oneshot(request(&second_uri, true))
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::OK);
    let second = to_bytes(second.into_body(), 1024 * 1024).await.unwrap();
    let second: serde_json::Value = serde_json::from_slice(&second).unwrap();
    assert_eq!(second["rows"].as_array().unwrap().len(), 1);
    assert!(second["continuation"].is_null());
    assert_ne!(
        first["rows"][0]["content_hash"],
        second["rows"][0]["content_hash"]
    );

    for path in [
        "/v1/schema/shapes/pages",
        "/v1/schema/ontologies/pages",
        "/v1/schema/projections/pages",
    ] {
        let response = app.clone().oneshot(request(path, true)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["rows"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
async fn schema_page_auth_precedes_strict_query_and_schema_change_returns_cursor_conflict() {
    let directory = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    register(&database, "page-a", "page-a");
    register(&database, "page-b", "page-b");
    let app = app(database.clone());
    let invalid = "/v1/schema/contexts/pages?unknown=1";
    assert_eq!(
        app.clone()
            .oneshot(request(invalid, false))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.clone()
            .oneshot(request(invalid, true))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        app.clone()
            .oneshot(request("/v1/schema/contexts/pages?limit=1&limit=2", true,))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let oversized_query = format!(
        "/v1/schema/contexts/pages?continuation={}",
        "x".repeat(MAX_SCHEMA_PAGE_QUERY_BYTES)
    );
    assert!(oversized_query.split_once('?').unwrap().1.len() > MAX_SCHEMA_PAGE_QUERY_BYTES);
    assert_eq!(
        app.clone()
            .oneshot(request(&oversized_query, true))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    let first = app
        .clone()
        .oneshot(request(
            "/v1/schema/contexts/pages?limit=1&maximum_output_bytes=4096&deadline_ms=30000",
            true,
        ))
        .await
        .unwrap();
    let body = to_bytes(first.into_body(), 1024 * 1024).await.unwrap();
    let first: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let token = first["continuation"].as_str().unwrap();
    register(&database, "page-c", "page-c");
    let response = app
        .oneshot(request(
            &format!(
                "/v1/schema/contexts/pages?limit=1&maximum_output_bytes=4096&deadline_ms=30000&continuation={token}"
            ),
            true,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["code"],
        "SCHEMA_PAGE_CURSOR"
    );
}

#[tokio::test]
async fn schema_page_wire_rejection_releases_page_and_publishes_no_success() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.query_wire_memory_hard_bytes = 1;
    let database = Arc::new(Database::open(config).unwrap());
    let response = app(database.clone())
        .oneshot(request("/v1/schema/contexts/pages", true))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["code"],
        "QUERY_WIRE_MEMORY"
    );
    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.query_wire_memory.used, 0);
    assert_eq!(metrics.query_wire_encoded_responses_total, 0);
}
