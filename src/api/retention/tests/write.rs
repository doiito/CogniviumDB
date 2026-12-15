use super::*;

pub(super) mod body_deadline;
#[cfg(feature = "fault-injection")]
mod faults;
mod scheduling;

pub(super) const REGISTER: &str = r#"{"provider":"retention.paged","options":{"version":1}}"#;
pub(super) const REGISTER_WITH_TEST_DEADLINE: &str =
    r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#;
pub(super) const FAIL_WITH_TEST_DEADLINE: &str =
    r#"{"failure_code":"BUILD_FAILED","deadline_ms":30000}"#;

pub(super) fn post(uri: &str, credential: &str, key: &str, body: impl Into<Body>) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("authorization", format!("Bearer {credential}"))
        .header("idempotency-key", key)
        .header("content-type", "application/json")
        .body(body.into())
        .unwrap()
}

#[tokio::test]
async fn actual_public_registration_creates_building_at_frozen_server_head() {
    let (_root, db) = fixture(0);
    let response = app(db.clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/retention/generations")
                .header("authorization", "Bearer owner-key")
                .header("idempotency-key", "public-register")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"provider":"retention.paged","options":{"version":1}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = json(response).await;
    assert_eq!(body["generation"], 1);
    assert_eq!(body["state"], "building");
    assert_eq!(body["commit_seq"], 2);
    let metadata = db
        .retention_generation("system", 1, Deadline::unbounded())
        .unwrap();
    assert_eq!(metadata.target_seq, 1);
    assert_eq!(metadata.base_seq, 0);
    assert_eq!(metadata.artifact_bytes, None);
}

#[tokio::test]
async fn write_authorization_precedes_malformed_path_headers_query_and_large_body() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    for key in [
        "legacy-key",
        "reader-key",
        "writer-key",
        "index-key",
        "operator-key",
        "replica-key",
        "read-key",
        "tenant-owner",
        "tenant-read",
    ] {
        for uri in [
            "/v1/retention/generations?unknown=1",
            "/v1/retention/generations/not-u64/fail",
        ] {
            let response = app
                .clone()
                .oneshot(post(uri, key, "", "x".repeat(8192)))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{key} {uri}");
            assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        }
    }
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap()
            .total_generations,
        0
    );
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn explicit_manage_allow_denial_true_system_and_actual_subject_are_enforced() {
    let (_root, db) = fixture(0);
    let keys = ApiKeys::parse("manage-key=system|subject=admin-http|allow=retention.manage,denied-key=system|roles=owner|deny=retention.manage,other-key=tenant-a|allow=retention.manage").unwrap();
    let app = router(db.clone(), keys, 4096);
    for key in ["denied-key", "other-key"] {
        assert_eq!(
            app.clone()
                .oneshot(post("/v1/retention/generations", key, "register", REGISTER))
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    let result = json(
        app.clone()
            .oneshot(post(
                "/v1/retention/generations",
                "manage-key",
                "register",
                REGISTER_WITH_TEST_DEADLINE,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(result["commit_seq"], 2);
    let audits = db.audit("system", 0, 16).unwrap();
    assert_eq!(
        audits
            .iter()
            .find(|event| event.commit_seq == 2)
            .unwrap()
            .subject,
        "admin-http"
    );
    assert_eq!(
        app.oneshot(request("/v1/retention/generations/1", "manage-key"))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn public_wire_replay_preserves_registration_receipt_after_explicit_failure() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    let first = json(
        app.clone()
            .oneshot(post(
                "/v1/retention/generations",
                "owner-key",
                "register",
                REGISTER_WITH_TEST_DEADLINE,
            ))
            .await
            .unwrap(),
    )
    .await;
    let failure = json(
        app.clone()
            .oneshot(post(
                "/v1/retention/generations/1/fail",
                "owner-key",
                "fail",
                FAIL_WITH_TEST_DEADLINE,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(failure["state"], "failed");
    assert_eq!(failure["commit_seq"], 3);
    let mut expected = first;
    expected["idempotent_replay"] = true.into();
    let replay = json(
        app.clone()
            .oneshot(post(
                "/v1/retention/generations",
                "owner-key",
                "register",
                r#"{"deadline_ms":30000,"options":{"data":{},"version":1,"tree":{}},"provider":"retention.paged"}"#,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(replay, expected);
    let mut expected = failure;
    expected["idempotent_replay"] = true.into();
    assert_eq!(
        json(
            app.clone()
                .oneshot(post(
                    "/v1/retention/generations/1/fail",
                    "owner-key",
                    "fail",
                    FAIL_WITH_TEST_DEADLINE
                ))
                .await
                .unwrap()
        )
        .await,
        expected
    );
    assert_eq!(
        app.clone()
            .oneshot(post(
                "/v1/retention/generations/1/fail",
                "owner-key",
                "new-fail",
                FAIL_WITH_TEST_DEADLINE
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        app.oneshot(post(
            "/v1/retention/generations/8/fail",
            "owner-key",
            "missing",
            FAIL_WITH_TEST_DEADLINE
        ))
        .await
        .unwrap()
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn strict_body_header_contract_and_server_body_cap_do_not_consume_key() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    for body in [
        r#"{"provider":"retention.paged","options":{"version":1},"generation":1}"#.into(),
        r#"{"provider":"retention.paged","options":{"version":1,"base_seq":1}}"#.into(),
        r#"{"provider":"retention.paged","provider":"retention.paged","options":{"version":1}}"#.into(),
        r#"{"provider":"retention.paged","options":[],"deadline_ms":0}"#.into(),
        r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":18446744073709551616}"#.into(),
        "x".repeat(4097),
    ] {
        let response = app.clone().oneshot(post("/v1/retention/generations", "owner-key", "retry", body)).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(memory(&db).usage().used, 0);
    }
    for case in 0..5 {
        let mut request = post("/v1/retention/generations", "owner-key", "retry", REGISTER);
        match case {
            0 => {
                request.headers_mut().remove("idempotency-key");
            }
            1 => {
                request
                    .headers_mut()
                    .append("idempotency-key", "duplicate".parse().unwrap());
            }
            2 => {
                request
                    .headers_mut()
                    .insert("content-type", "text/plain".parse().unwrap());
            }
            3 => {
                request
                    .headers_mut()
                    .append("content-type", "application/json".parse().unwrap());
            }
            4 => {
                *request.uri_mut() = "/v1/retention/generations?tenant=system".parse().unwrap();
            }
            _ => unreachable!(),
        }
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }
    let tiny = router(
        db.clone(),
        ApiKeys::parse(KEYS).unwrap(),
        REGISTER.len() - 1,
    );
    assert_eq!(
        tiny.oneshot(post(
            "/v1/retention/generations",
            "owner-key",
            "retry",
            REGISTER
        ))
        .await
        .unwrap()
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap()
            .total_generations,
        0
    );
    assert_eq!(
        json(
            app.oneshot(post(
                "/v1/retention/generations",
                "owner-key",
                "retry",
                REGISTER_WITH_TEST_DEADLINE
            ))
            .await
            .unwrap()
        )
        .await["generation"],
        1
    );
}

#[tokio::test]
async fn response_last_owner_and_shared_input_pressure_are_accounted() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    let parent = memory(&db);
    let held = parent.reserve(parent.usage().limit).unwrap();
    assert_eq!(
        app.clone()
            .oneshot(post(
                "/v1/retention/generations",
                "owner-key",
                "retry",
                REGISTER_WITH_TEST_DEADLINE
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    drop(held);
    let response = app
        .oneshot(post(
            "/v1/retention/generations",
            "owner-key",
            "retry",
            REGISTER_WITH_TEST_DEADLINE,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(parent.usage().used > 0);
    let bytes = to_bytes(response.into_body(), 2048).await.unwrap();
    let last = bytes.clone();
    drop(bytes);
    assert!(parent.usage().used > 0);
    drop(last);
    assert_eq!(parent.usage().used, 0);
}
