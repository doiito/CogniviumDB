use super::write::{FAIL_WITH_TEST_DEADLINE, REGISTER_WITH_TEST_DEADLINE, post};
use super::*;

const BUILD: &str = "/v1/retention/generations/1/build";

#[cfg(feature = "fault-injection")]
mod faults;
mod scheduling;

async fn registered(db: Arc<crate::Database>) -> Router {
    let app = app(db);
    assert_eq!(
        json(
            app.clone()
                .oneshot(post(
                    "/v1/retention/generations",
                    "owner-key",
                    "register",
                    REGISTER_WITH_TEST_DEADLINE
                ))
                .await
                .unwrap()
        )
        .await["state"],
        "building"
    );
    app
}

async fn failure(response: Response, status: StatusCode) -> serde_json::Value {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    let length: usize = response.headers()[CONTENT_LENGTH]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(length <= 4096);
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    assert_eq!(bytes.len(), length);
    serde_json::from_slice(&bytes).unwrap()
}

fn progress(
    error: &serde_json::Value,
) -> cognivium_retention_control_api::RetentionBuildProgressResponse {
    serde_json::from_str(
        error["details"]["retention_build_progress_v1"]
            .as_str()
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn build_authorizes_true_system_manage_before_any_untrusted_input() {
    let (_root, db) = fixture(0);
    let keys = format!(
        "{KEYS},manage-key=system|subject=builder|allow=retention.manage,deny-manage=system|roles=owner|deny=retention.manage,other-manage=tenant-a|allow=retention.manage"
    );
    let app = router(db.clone(), ApiKeys::parse(&keys).unwrap(), 4096);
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
        "deny-manage",
        "other-manage",
    ] {
        let response = app
            .clone()
            .oneshot(post(
                "/v1/retention/generations/not-u64/build?tenant=system",
                key,
                "",
                "x".repeat(8192),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{key}");
    }
    let mut missing = post(BUILD, "owner-key", "build", "bad");
    missing.headers_mut().remove("authorization");
    assert_eq!(
        app.clone().oneshot(missing).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    json(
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
    json(
        app.clone()
            .oneshot(post(BUILD, "manage-key", "build", "{}"))
            .await
            .unwrap(),
    )
    .await;
    let audit = db.audit("system", 0, 16).unwrap();
    assert_eq!(
        audit.iter().find(|a| a.commit_seq == 3).unwrap().subject,
        "builder"
    );
    assert_eq!(
        app.oneshot(request("/v1/retention/generations/1", "manage-key"))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn build_rejects_strict_body_headers_and_caps_without_consuming_key() {
    let (_root, db) = fixture(0);
    let app = registered(db.clone()).await;
    for body in [
        "{\"provider\":\"x\"}".into(),
        "{\"maximum_candidates\":1,\"maximum_candidates\":2}".into(),
        "{\"maximum_candidates\":-1}".into(),
        "{\"maximum_candidates\":1.5}".into(),
        "{\"maximum_candidates\":18446744073709551616}".into(),
        "{\"maximum_candidates\":0}".into(),
        "x".repeat(4097),
    ] {
        assert_eq!(
            app.clone()
                .oneshot(post(BUILD, "owner-key", "retry", body))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(memory(&db).usage().used, 0);
    }
    for case in 0..5 {
        let mut req = post(BUILD, "owner-key", "retry", "{}");
        match case {
            0 => {
                req.headers_mut().remove("idempotency-key");
            }
            1 => {
                req.headers_mut()
                    .append("idempotency-key", "duplicate".parse().unwrap());
            }
            2 => {
                req.headers_mut()
                    .insert("content-type", "text/plain".parse().unwrap());
            }
            3 => {
                req.headers_mut()
                    .append("content-type", "application/json".parse().unwrap());
            }
            _ => {
                *req.uri_mut() = format!("{BUILD}?unknown=1").parse().unwrap();
            }
        }
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }
    for field in [
        "maximum_workspace_bytes",
        "maximum_external_scratch_bytes",
        "maximum_combined_device_bytes",
        "maximum_operation_memory_bytes",
        "maximum_candidates",
        "maximum_logical_io_bytes",
        "maximum_device_io_bytes",
        "maximum_metadata_operations",
    ] {
        let error = failure(
            app.clone()
                .oneshot(post(
                    BUILD,
                    "owner-key",
                    "retry",
                    format!("{{\"{field}\":18446744073709551615}}"),
                ))
                .await
                .unwrap(),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(progress(&error).io, None);
    }
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    assert_eq!(
        json(
            app.oneshot(post(BUILD, "owner-key", "retry", "{}"))
                .await
                .unwrap()
        )
        .await["state"],
        "ready"
    );
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn build_physical_failure_retains_observation_and_last_wire_owner() {
    let (_root, db) = fixture(0);
    let app = registered(db.clone()).await;
    let parent = memory(&db);
    let response = app
        .clone()
        .oneshot(post(
            BUILD,
            "owner-key",
            "retry",
            r#"{"maximum_metadata_operations":1}"#,
        ))
        .await
        .unwrap();
    assert_ne!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    let last = bytes.clone();
    let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(progress(&error).version, 1);
    assert_eq!(progress(&error).io.unwrap().metadata_operations, 1);
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    assert_eq!(
        db.retention_generation("system", 1, Deadline::unbounded())
            .unwrap()
            .artifact_bytes,
        None
    );
    assert_eq!(parent.usage().used, 8192);
    drop(bytes);
    assert_eq!(parent.usage().used, 8192);
    drop(last);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(
        json(
            app.oneshot(post(BUILD, "owner-key", "retry", "{}"))
                .await
                .unwrap()
        )
        .await["state"],
        "ready"
    );
}

#[tokio::test]
async fn build_missing_state_and_semantic_drift_never_replace_original_ready() {
    let (_root, db) = fixture(0);
    let app = registered(db.clone()).await;
    let missing = failure(
        app.clone()
            .oneshot(post(
                "/v1/retention/generations/2/build",
                "owner-key",
                "missing",
                "{}",
            ))
            .await
            .unwrap(),
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(progress(&missing).io, None);
    let mut ready = json(
        app.clone()
            .oneshot(post(BUILD, "owner-key", "ready", "{}"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        app.clone()
            .oneshot(post(
                BUILD,
                "owner-key",
                "ready",
                r#"{"maximum_candidates":9999999}"#
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        app.clone()
            .oneshot(post(BUILD, "owner-key", "new-key", "{}"))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    json(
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
    ready["idempotent_replay"] = true.into();
    assert_eq!(
        json(
            app.oneshot(post(BUILD, "owner-key", "ready", "{}"))
                .await
                .unwrap()
        )
        .await,
        ready
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 4);
}

#[tokio::test]
async fn actual_http_registered_generation_builds_ready_and_replays_original_receipt() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    let registered = json(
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
    assert_eq!(registered["commit_seq"], 2);
    let ready = json(
        app.clone()
            .oneshot(post(BUILD, "owner-key", "build", "{}"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(ready["state"], "ready");
    assert_eq!(ready["generation"], 1);
    assert_eq!(ready["commit_seq"], 3);
    let metadata = db
        .retention_generation("system", 1, Deadline::unbounded())
        .unwrap();
    assert_eq!(metadata.base_seq, 1);
    assert_eq!(metadata.delta_seq, 1);
    assert!(metadata.artifact_bytes.unwrap() > 0);
    let mut expected = ready;
    expected["idempotent_replay"] = true.into();
    assert_eq!(
        json(
            app.oneshot(post(BUILD, "owner-key", "build", "{}"))
                .await
                .unwrap()
        )
        .await,
        expected
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 3);
    assert_eq!(memory(&db).usage().used, 0);
}
