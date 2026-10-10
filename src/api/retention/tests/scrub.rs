use super::*;
use crate::engine::retention_control::tests::fixture as physical;
use crate::engine::retention_control::tests::io_snapshot;

mod scheduling;

const SCRUB: &str = "/v1/retention/generations/1/scrub";

fn post(uri: &str, credential: &str, body: impl Into<Body>) -> Request<Body> {
    let mut request = super::write::post(uri, credential, "unused", body);
    request.headers_mut().remove("idempotency-key");
    request
}

struct UnreadBody;
impl futures_core::Stream for UnreadBody {
    type Item = std::result::Result<bytes::Bytes, std::io::Error>;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        panic!("unauthorized scrub must not poll the request body");
    }
}

#[tokio::test]
async fn scrub_authorizes_true_system_manage_before_path_headers_query_or_body_poll() {
    let (_root, db) = fixture(0);
    let keys = format!(
        "{KEYS},deny-scrub=system|roles=owner|deny=retention.manage,other-scrub=tenant-a|allow=retention.manage"
    );
    let app = router(db.clone(), ApiKeys::parse(&keys).unwrap(), 4096);
    let before = io_snapshot(&db);
    for credential in [
        "legacy-key",
        "reader-key",
        "writer-key",
        "index-key",
        "operator-key",
        "replica-key",
        "read-key",
        "tenant-owner",
        "tenant-read",
        "deny-scrub",
        "other-scrub",
    ] {
        let request = post(
            "/v1/retention/generations/not-u64/scrub?tenant=system",
            credential,
            Body::from_stream(UnreadBody),
        );
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{credential}");
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    }
    let mut request = post(SCRUB, "owner-key", Body::from_stream(UnreadBody));
    request.headers_mut().remove("authorization");
    assert_eq!(
        app.oneshot(request).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(memory(&db).usage().used, 0);
}

async fn failure(response: Response, status: StatusCode) -> serde_json::Value {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    let length: usize = response.headers()[CONTENT_LENGTH]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    assert_eq!(length, bytes.len());
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["details"], serde_json::json!({}));
    value
}

#[tokio::test]
async fn repeated_scrub_really_reads_without_catalog_runtime_audit_or_file_changes() {
    let (root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let before = physical::namespace_bytes(root.path());
    let head = db.metrics().unwrap().commit_seq;
    let health = db
        .retention_health("system", Deadline::unbounded())
        .unwrap();
    for _ in 0..2 {
        let io = io_snapshot(&db);
        let response = app
            .clone()
            .oneshot(post(SCRUB, "owner-key", "{}"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        let length: usize = response.headers()[CONTENT_LENGTH]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let bytes = to_bytes(response.into_body(), 2048).await.unwrap();
        assert_eq!(length, bytes.len());
        let result: crate::RetentionScrubResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(result.scope, crate::RetentionScrubScope::BaseArtifact);
        assert_eq!(result.state, crate::RetentionLifecycleState::Ready);
        assert!(result.full_artifact && result.checked_pages > 0 && result.device_read_bytes > 0);
        assert_eq!(result.device_write_bytes, 0);
        assert!(
            io_snapshot(&db)
                .classes
                .values()
                .map(|c| c.completed_bytes_total)
                .sum::<u64>()
                > io.classes
                    .values()
                    .map(|c| c.completed_bytes_total)
                    .sum::<u64>()
        );
        assert!(memory(&db).usage().used > 0);
        let clone = bytes.clone();
        drop(bytes);
        assert!(memory(&db).usage().used > 0);
        drop(clone);
        assert_eq!(memory(&db).usage().used, 0);
    }
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap(),
        health
    );
    assert_eq!(physical::namespace_bytes(root.path()), before);
}

#[tokio::test]
async fn active_retired_and_explicit_manage_only_credentials_can_scrub() {
    let (_root, db) = physical::ready(2, true);
    physical::activate(&db, 1, None);
    physical::activate(&db, 2, Some(1));
    let keys = format!("{KEYS},scrub-only=system|subject=scrubber|allow=retention.manage");
    let app = router(db.clone(), ApiKeys::parse(&keys).unwrap(), 4096);
    let head = db.metrics().unwrap().commit_seq;
    for (generation, state) in [(1, "retired"), (2, "active")] {
        let result = json(
            app.clone()
                .oneshot(post(
                    &format!("/v1/retention/generations/{generation}/scrub"),
                    "scrub-only",
                    "{}",
                ))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(result["state"], state);
        assert_eq!(result["scope"], "base_artifact");
    }
    assert_eq!(db.metrics().unwrap().commit_seq, head);
}

#[tokio::test]
async fn closed_body_headers_query_and_keys_refuse_without_artifact_io() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let before = io_snapshot(&db);
    for body in [
        "",
        "null",
        r#"{"generation":1}"#,
        r#"{"tenant":"system"}"#,
        r#"{"limits":{},"limits":{}}"#,
        r#"{"limits":{"maximum_candidates":1,"maximum_candidates":2}}"#,
        r#"{"limits":{"maximum_candidates":1.0}}"#,
        r#"{"limits":{"deadline_ms":0}}"#,
        r#"{"limits":{"maximum_candidates":18446744073709551616}}"#,
        r#"{"limits":{"maximum_candidates":18446744073709551615}}"#,
    ] {
        assert_eq!(
            app.clone()
                .oneshot(post(SCRUB, "owner-key", body))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST,
            "{body}"
        );
    }
    for uri in [
        "/v1/retention/generations/0/scrub",
        "/v1/retention/generations/not-u64/scrub",
        "/v1/retention/generations/1/scrub?",
        "/v1/retention/generations/1/scrub?path=x",
    ] {
        assert_eq!(
            app.clone()
                .oneshot(post(uri, "owner-key", "{}"))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    for mode in 0..5 {
        let mut request = post(
            SCRUB,
            "owner-key",
            if mode == 4 {
                "x".repeat(4097)
            } else {
                "{}".into()
            },
        );
        match mode {
            0 => {
                request
                    .headers_mut()
                    .insert("idempotency-key", HeaderValue::from_static(""));
            }
            1 => {
                request
                    .headers_mut()
                    .append("idempotency-key", HeaderValue::from_static("first"));
                request
                    .headers_mut()
                    .append("idempotency-key", HeaderValue::from_static("second"));
            }
            2 => {
                request.headers_mut().remove(CONTENT_TYPE);
            }
            3 => {
                request
                    .headers_mut()
                    .append(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }
            _ => {}
        }
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn unavailable_lifecycle_and_metadata_limit_return_finite_errors_and_release_fees() {
    let (_root, db) = physical::ready(0, true);
    physical::register(&db, 1);
    let router = app(db.clone());
    for generation in [1, 999] {
        let before = io_snapshot(&db);
        let response = router
            .clone()
            .oneshot(post(
                &format!("/v1/retention/generations/{generation}/scrub"),
                "owner-key",
                "{}",
            ))
            .await
            .unwrap();
        failure(
            response,
            if generation == 1 {
                StatusCode::CONFLICT
            } else {
                StatusCode::NOT_FOUND
            },
        )
        .await;
        assert_eq!(io_snapshot(&db), before);
    }
    fail(&db, 1);
    failure(
        router
            .oneshot(post(SCRUB, "owner-key", "{}"))
            .await
            .unwrap(),
        StatusCode::CONFLICT,
    )
    .await;
    let (_root, db) = physical::ready(1, true);
    let response = app(db.clone())
        .oneshot(post(
            SCRUB,
            "owner-key",
            r#"{"limits":{"maximum_metadata_operations":1}}"#,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        memory(&db).usage().used,
        super::super::dispatch::DISPATCH_MEMORY_BYTES
    );
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    let clone = bytes.clone();
    drop(bytes);
    assert!(memory(&db).usage().used > 0);
    drop(clone);
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn tail_tamper_is_redacted_and_health_does_not_substitute_for_fresh_scrub() {
    let (root, db) = physical::ready(1, true);
    let app = app(db.clone());
    json(
        app.clone()
            .oneshot(post(SCRUB, "owner-key", "{}"))
            .await
            .unwrap(),
    )
    .await;
    let path = root
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            cognivium_common::Digest::blake3(b"retention").value,
            1
        ))
        .join("schedule.data");
    let original = std::fs::read(&path).unwrap();
    let mut tampered = original.clone();
    *tampered.last_mut().unwrap() ^= 1;
    std::fs::write(&path, tampered).unwrap();
    let head = db.metrics().unwrap().commit_seq;
    assert!(db.retention_health("system", Deadline::unbounded()).is_ok());
    let response = app
        .clone()
        .oneshot(post(SCRUB, "owner-key", "{}"))
        .await
        .unwrap();
    assert!(!response.status().is_success());
    let status = response.status();
    let value = failure(response, status).await;
    assert_eq!(value["message"], super::super::scrub::CONTRACT.message);
    assert!(!value.to_string().contains("schedule.data"));
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    std::fs::write(&path, original).unwrap();
    assert_eq!(
        json(app.oneshot(post(SCRUB, "owner-key", "{}")).await.unwrap()).await["full_artifact"],
        true
    );
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn readonly_replica_can_scrub_without_namespace_or_data_changes() {
    let (root, db) = physical::ready(1, true);
    drop(db);
    let before = physical::namespace_bytes(root.path());
    let mut config = crate::engine::test_config::bounded_database_fixture(root.path());
    config.access_mode = crate::DatabaseAccessMode::ReadOnlyReplica;
    let db = Arc::new(crate::Database::open(config).unwrap());
    assert_eq!(
        json(
            app(db.clone())
                .oneshot(post(SCRUB, "owner-key", "{}"))
                .await
                .unwrap()
        )
        .await["full_artifact"],
        true
    );
    drop(db);
    assert_eq!(physical::namespace_bytes(root.path()), before);
}
