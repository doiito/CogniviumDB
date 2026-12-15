use super::*;
use crate::api::{ApiKeys, encrypted_database_router, encrypted_database_router_with_authorizer};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    response::Response,
};
use serde_json::Value;
use tower::ServiceExt;

mod authorization;
mod clients;
mod pressure;
mod scheduling;
mod switch;
mod tls;

const REGISTER: &str = "/v1/retention/generations";
const BUILD: &str = "/v1/retention/generations/1/build";
const REGISTER_BODY: &str =
    r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#;
fn keys() -> ApiKeys {
    ApiKeys::parse("retention-admin=system|subject=http-retention-admin|allow=retention.manage,read-only-key=system|allow=retention.read,tenant-admin=tenant|allow=retention.manage").unwrap()
}
fn app(f: &Fixture) -> Router {
    encrypted_database_router(f.db.clone(), keys(), 128 * 1024)
}
fn post(path: &str, token: &str, key: &str, body: impl Into<Body>) -> Request<Body> {
    Request::post(path)
        .header("authorization", format!("Bearer {token}"))
        .header("idempotency-key", key)
        .header("content-type", "application/json")
        .body(body.into())
        .unwrap()
}
async fn send(app: &Router, path: &str, key: &str, body: impl Into<Body>) -> Response {
    app.clone()
        .oneshot(post(path, "retention-admin", key, body))
        .await
        .unwrap()
}
async fn parsed(response: Response, status: StatusCode) -> Value {
    let actual = response.status();
    let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
    assert_eq!(actual, status, "{}", String::from_utf8_lossy(&bytes));
    serde_json::from_slice(&bytes).unwrap()
}
async fn registered(app: &Router) -> Value {
    parsed(
        send(app, REGISTER, "http-register", REGISTER_BODY).await,
        StatusCode::OK,
    )
    .await
}

#[tokio::test]
async fn real_encrypted_http_register_build_audit_wire_ownership_and_authenticated_replay() {
    let _physical = physical();
    for (empty, participants) in [
        (false, None),
        (false, Some(4)),
        (true, None),
        (true, Some(4)),
    ] {
        let f = Fixture::new(empty, participants, false);
        let router = app(&f);
        let first = registered(&router).await;
        assert_eq!(first["generation"], 1);
        assert_eq!(first["commit_seq"], f.head + 1);
        let response = send(&router, BUILD, "http-build", r#"{"deadline_ms":30000}"#).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "private, no-store");
        assert_eq!(response.headers()["content-type"], "application/json");
        let length: usize = response.headers()["content-length"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let memory = f.db.resources.retention_control_memory.clone();
        assert!(memory.usage().used > 0);
        let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
        assert_eq!(bytes.len(), length);
        let clone = bytes.clone();
        drop(bytes);
        assert!(memory.usage().used > 0);
        let mut receipt: Value = serde_json::from_slice(&clone).unwrap();
        drop(clone);
        assert_eq!(memory.usage().used, 0);
        assert_eq!(receipt["state"], "ready");
        assert_eq!(receipt["commit_seq"], f.head + 2);
        assert_eq!(actual_subject(&f.db, f.head + 1), "http-retention-admin");
        assert_eq!(actual_subject(&f.db, f.head + 2), "http-retention-admin");
        let config = f.config.clone();
        let runtime = f.runtime.clone();
        let head = f.head + 2;
        drop(router);
        drop(f.db);
        let db = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
        let router = encrypted_database_router(db.clone(), keys(), 128 * 1024);
        let outputs = f.provider.outputs.load(Ordering::Relaxed);
        f.provider.deny_outputs.store(true, Ordering::Relaxed);
        receipt["idempotent_replay"] = true.into();
        assert_eq!(
            parsed(
                send(&router, BUILD, "http-build", r#"{"deadline_ms":30000}"#).await,
                StatusCode::OK
            )
            .await,
            receipt
        );
        assert_eq!(db.commit_seq().unwrap(), head);
        assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
        let response = send(&router, BUILD, "http-build", r#"{"deadline_ms":30000}"#).await;
        let memory = db.resources.retention_control_memory.clone();
        drop((router, db));
        assert!(memory.usage().used > 0);
        drop(response);
        assert_eq!(memory.usage().used, 0);
    }
}

#[tokio::test]
async fn encrypted_retention_auth_precedes_strict_input_and_actual_database_domains_are_isolated() {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    let other = Fixture::with_database_id(false, None, false, [53; 16]);
    let router = app(&f);
    let second = app(&other);
    for path in [
        REGISTER,
        "/v1/retention/generations/not-a-number/build",
        BUILD,
    ] {
        for token in ["read-only-key", "tenant-admin", "wrong-key"] {
            let response = router
                .clone()
                .oneshot(post(path, token, "bad key", "{"))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                if token == "wrong-key" {
                    StatusCode::UNAUTHORIZED
                } else {
                    StatusCode::FORBIDDEN
                }
            );
        }
    }
    for (path, body) in [
        (
            REGISTER,
            r#"{"provider":"retention.paged","options":{},"subject":"spoof"}"#,
        ),
        (
            REGISTER,
            r#"{"provider":"retention.paged","provider":"retention.paged","options":{}}"#,
        ),
        (BUILD, r#"{"maximum_candidates":1,"maximum_candidates":2}"#),
        (BUILD, r#"{"maximum_candidates":-1}"#),
        (BUILD, r#"{"maximum_candidates":18446744073709551616}"#),
        ("/v1/retention/generations/0/build", "{}"),
        ("/v1/retention/generations/1/build?hidden=true", "{}"),
        ("/v1/retention/generations/not-a-number/build", "{}"),
        (REGISTER, "{"),
    ] {
        assert_eq!(
            send(&router, path, "strict-key", body).await.status(),
            StatusCode::BAD_REQUEST,
            "{path} {body}"
        );
    }
    let mut duplicate = post(REGISTER, "retention-admin", "strict-key", REGISTER_BODY);
    duplicate
        .headers_mut()
        .append("idempotency-key", "duplicate-key".parse().unwrap());
    assert_eq!(
        router.clone().oneshot(duplicate).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    let mut wrong = post(REGISTER, "retention-admin", "strict-key", REGISTER_BODY);
    wrong
        .headers_mut()
        .insert("content-type", "text/plain".parse().unwrap());
    assert_eq!(
        router.clone().oneshot(wrong).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(f.db.commit_seq().unwrap(), f.head);
    assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
    let first = registered(&router).await;
    let next = registered(&second).await;
    assert_eq!(first["generation"], next["generation"]);
    assert_ne!(
        f.db.runtime
            .test_integration_record(f.head + 1)
            .unwrap()
            .request_digest,
        other
            .db
            .runtime
            .test_integration_record(other.head + 1)
            .unwrap()
            .request_digest
    );
    assert_eq!(other.db.commit_seq().unwrap(), other.head + 1);
    drop(
        parsed(
            send(&router, BUILD, "http-build", r#"{"deadline_ms":30000}"#).await,
            StatusCode::OK,
        )
        .await,
    );
    assert_eq!(f.db.commit_seq().unwrap(), f.head + 2);
    assert_eq!(other.db.commit_seq().unwrap(), other.head + 1);
}

#[tokio::test]
async fn encrypted_http_original_input_and_wire_pressure_preserve_versioned_physical_failure_progress()
 {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    let router = app(&f);
    let memory = f.db.resources.retention_control_memory.clone();
    let held = memory.reserve(memory.available_bytes()).unwrap();
    assert_eq!(
        send(&router, REGISTER, "http-register", REGISTER_BODY)
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(f.db.commit_seq().unwrap(), f.head);
    drop(held);
    pressure::control_reservation_refuses_after_original_http_input(&f, &router, false).await;
    registered(&router).await;
    pressure::control_reservation_refuses_after_original_http_input(&f, &router, true).await;
    pressure::catalog_capture_refuses_before_output_or_wal(&f, &router).await;
    let response = send(
        &router,
        BUILD,
        "bounded-build",
        r#"{"maximum_metadata_operations":1,"deadline_ms":30000}"#,
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
    let clone = bytes.clone();
    drop(bytes);
    let value: Value = serde_json::from_slice(&clone).unwrap();
    assert_eq!(value["code"], "IO_OPERATION_LIMIT");
    let progress: Value = serde_json::from_str(
        value["details"]["retention_build_progress_v1"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(progress["version"], 1);
    assert_eq!(progress["io"]["metadata_operations"], 1);
    assert!(progress.get("physical_observation").is_none());
    assert_eq!(f.db.commit_seq().unwrap(), f.head + 1);
    drop((router, f.db));
    assert_eq!(memory.usage().used, 8192);
    drop(clone);
    assert_eq!(memory.usage().used, 0);
}
