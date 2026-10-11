use super::*;

struct UnreadBody;
impl futures_core::Stream for UnreadBody {
    type Item = std::result::Result<bytes::Bytes, std::io::Error>;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        panic!("unauthorized session must not poll body")
    }
}

#[tokio::test]
async fn all_seven_paths_authorize_system_manage_before_untrusted_input() {
    let (_root, db) = fixture(0);
    let app = router(db.clone(), ApiKeys::parse(&format!("{KEYS},denied-manage=system|roles=owner|deny=retention.manage,tenant-manage=tenant-a|allow=retention.manage")).unwrap(), 4096);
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
        "denied-manage",
        "tenant-manage",
    ] {
        for suffix in [
            "",
            "/status",
            "/advance",
            "/refresh",
            "/cancel",
            "/activate",
            "/rollback",
        ] {
            let mut request = post(suffix, credential, Body::from_stream(UnreadBody));
            *request.uri_mut() = format!("/v1/retention/catch-up{suffix}?unknown=1")
                .parse()
                .unwrap();
            request.headers_mut().remove("content-type");
            assert_eq!(
                app.clone().oneshot(request).await.unwrap().status(),
                StatusCode::FORBIDDEN,
                "{suffix} {credential}"
            );
        }
    }
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn invalid_initial_limits_and_input_never_open_artifacts() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let before = io_snapshot(&db);
    for body in [
        "{}",
        r#"{"generation":0}"#,
        r#"{"generation":1,"generation":2}"#,
        r#"{"generation":1.0}"#,
        r#"{"generation":18446744073709551616}"#,
        r#"{"generation":1,"limits":{"maximum_candidates":0}}"#,
        r#"{"generation":1,"limits":{"maximum_tail_commits":65}}"#,
        r#"{"generation":1,"limits":{"maximum_device_io_bytes":1}}"#,
        r#"{"generation":1,"head":1}"#,
    ] {
        assert!(
            !app.clone()
                .oneshot(post("", "owner-key", body))
                .await
                .unwrap()
                .status()
                .is_success(),
            "{body}"
        );
        wait_zero(&db).await;
    }
    assert_eq!(io_snapshot(&db), before);
    drop(physical::claim_generation(&db, 1).unwrap());
}

#[tokio::test]
async fn invalid_continuations_cannot_refill_or_destroy_an_owned_session() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let value = prepare(&app, 1).await;
    let token = value["session"].as_str().unwrap();
    let before = io_snapshot(&db);
    for body in [
        format!(r#"{{"session":"{token}","limits":{{}}}}"#),
        format!(r#"{{"session":"{token}","deadline_ms":30000}}"#),
        format!(r#"{{"session":"{token}","session":"{token}"}}"#),
        format!(r#"{{"session":"{token}","sessio\u006e":"{token}"}}"#),
        format!(r#"{{"session":"{token}","head":100}}"#),
    ] {
        assert_eq!(
            app.clone()
                .oneshot(post("/advance", "owner-key", body))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    for suffix in ["/activate", "/rollback"] {
        for cas in [
            "",
            ",\"expected_active\":0",
            ",\"expected_active\":1",
            ",\"expected_active\":1.0",
            ",\"expected_active\":18446744073709551616",
        ] {
            let body = format!(r#"{{"session":"{token}"{cas}}}"#);
            assert_eq!(
                app.clone()
                    .oneshot(post(suffix, "owner-key", body))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
    }
    assert_eq!(invoke(&app, "/status", session(&value)).await, value);
    assert_eq!(io_snapshot(&db), before);
    invoke(&app, "/cancel", session(&value)).await;
}

#[tokio::test]
async fn header_query_and_parent_refusals_are_bounded_and_preserve_existing_owner() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let value = prepare(&app, 1).await;
    for suffix in ["", "/status", "/advance", "/refresh", "/cancel"] {
        let mut request = post(suffix, "owner-key", session(&value).to_string());
        request
            .headers_mut()
            .insert("idempotency-key", "forbidden".parse().unwrap());
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }
    let mut request = post("/status", "owner-key", session(&value).to_string());
    request.headers_mut().remove("content-type");
    assert_eq!(
        app.clone().oneshot(request).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    let mut request = post("/status", "owner-key", session(&value).to_string());
    *request.uri_mut() = "/v1/retention/catch-up/status?unknown=1".parse().unwrap();
    assert_eq!(
        app.clone().oneshot(request).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    let before = io_snapshot(&db);
    let parent = memory(&db);
    let held = parent
        .reserve(parent.usage().limit - parent.usage().used)
        .unwrap();
    assert_eq!(
        app.clone()
            .oneshot(post("", "owner-key", r#"{"generation":1}"#))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    drop(held);
    assert_eq!(invoke(&app, "/status", session(&value)).await, value);
    assert_eq!(io_snapshot(&db), before);
    invoke(&app, "/cancel", session(&value)).await;
}

#[tokio::test]
async fn wrong_role_cas_and_target_drift_consume_failed_work_without_new_control_commit() {
    for mode in ["role", "cas", "drift"] {
        let (_root, db) = physical::ready(1, true);
        let app = app(db.clone());
        let value = prepare(&app, 1).await;
        if mode == "drift" {
            fail(&db, 1);
        }
        let head = db.metrics().unwrap().commit_seq;
        let response = match mode {
            "role" => app
                .clone()
                .oneshot(post("/refresh", "owner-key", session(&value).to_string()))
                .await
                .unwrap(),
            "cas" => app
                .clone()
                .oneshot(post(
                    "/activate",
                    "owner-key",
                    serde_json::json!({"session":value["session"],"expected_active":99})
                        .to_string(),
                ))
                .await
                .unwrap(),
            _ => app
                .clone()
                .oneshot(post("/advance", "owner-key", session(&value).to_string()))
                .await
                .unwrap(),
        };
        assert!(!response.status().is_success());
        drop(response);
        wait_zero(&db).await;
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        drop(physical::claim_generation(&db, 1).unwrap());
    }
}
