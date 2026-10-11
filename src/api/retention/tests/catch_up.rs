use super::*;
use crate::engine::retention_control::tests::fixture as physical;
use crate::engine::retention_control::tests::{io_snapshot, reopen_readonly};
use std::time::Duration;

mod admission;
mod boundaries;
#[cfg(feature = "fault-injection")]
mod faults;
mod scheduling;

fn post(suffix: &str, credential: &str, body: impl Into<Body>) -> Request<Body> {
    let mut request = super::write::post(
        &format!("/v1/retention/catch-up{suffix}"),
        credential,
        "prepared-switch",
        body,
    );
    if !matches!(suffix, "/activate" | "/rollback") {
        request.headers_mut().remove("idempotency-key");
    }
    request
}

async fn invoke(app: &Router, suffix: &str, body: serde_json::Value) -> serde_json::Value {
    json(
        app.clone()
            .oneshot(post(
                suffix,
                "owner-key",
                serde_json::to_string(&body).unwrap(),
            ))
            .await
            .unwrap(),
    )
    .await
}

async fn prepare(app: &Router, generation: u64) -> serde_json::Value {
    invoke(app, "", serde_json::json!({"generation":generation})).await
}

fn session(value: &serde_json::Value) -> serde_json::Value {
    serde_json::json!({"session":value["session"]})
}

async fn wait_zero(db: &crate::Database) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while memory(db).usage().used != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("real session/response ownership must release");
}

async fn failure(response: Response, expected: StatusCode) -> serde_json::Value {
    assert_eq!(response.status(), expected);
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn seven_http_catch_up_routes_have_real_closed_request_admission() {
    let (_root, db) = fixture(0);
    let app = app(db);
    let mut observed = Vec::new();
    for (suffix, body) in [
        ("", r#"{"generation":0}"#),
        ("/status", r#"{"session":"invalid"}"#),
        ("/advance", r#"{"session":"invalid"}"#),
        ("/refresh", r#"{"session":"invalid"}"#),
        ("/cancel", r#"{"session":"invalid"}"#),
        (
            "/activate",
            r#"{"session":"invalid","expected_active":null}"#,
        ),
        ("/rollback", r#"{"session":"invalid","expected_active":2}"#),
    ] {
        let mut request = super::write::post(
            &format!("/v1/retention/catch-up{suffix}"),
            "owner-key",
            "closed-surface",
            body,
        );
        if !matches!(suffix, "/activate" | "/rollback") {
            request.headers_mut().remove("idempotency-key");
        }
        let status = app.clone().oneshot(request).await.unwrap().status();
        println!("CATCH_UP_SURFACE suffix={suffix:?} status={status}");
        observed.push(status);
    }
    assert_eq!(observed, vec![StatusCode::BAD_REQUEST; 7]);
}

#[tokio::test]
async fn actual_session_owns_pin_and_budget_same_head_zero_io_and_cancel_releases_before_ack() {
    let (root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let files = physical::namespace_bytes(root.path());
    let head = db.metrics().unwrap().commit_seq;
    let value = prepare(&app, 1).await;
    assert_eq!(value["observation"]["state"], "ready");
    assert_eq!(value["observation"]["observed_head"], head);
    assert_eq!(value["observation"]["full_artifact"], true);
    assert!(
        matches!(physical::claim_generation(&db, 1), Err(error) if error.code == "ARTIFACT_GENERATION_BUSY")
    );
    let before = io_snapshot(&db);
    assert_eq!(invoke(&app, "/status", session(&value)).await, value);
    assert_eq!(invoke(&app, "/advance", session(&value)).await, value);
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(
        invoke(&app, "/cancel", session(&value)).await["released"],
        true
    );
    drop(physical::claim_generation(&db, 1).unwrap());
    wait_zero(&db).await;
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(physical::namespace_bytes(root.path()), files);
    assert_eq!(
        app.clone()
            .oneshot(post(
                "/status",
                "owner-key",
                serde_json::to_string(&session(&value)).unwrap()
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let fresh = prepare(&app, 1).await;
    assert_ne!(fresh["session"], value["session"]);
    invoke(&app, "/cancel", session(&fresh)).await;
}

#[tokio::test]
async fn true_business_suffix_then_prepared_activation_and_original_http_receipt_replay() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let first = prepare(&app, 1).await;
    let resource = crate::model::ResourceWriteRequest {
        id: Some("http-later-artifact".into()),
        payload: crate::model::ResourcePayload::Artifact {
            uri: "urn:http-later".into(),
            content_digest: "sha256:httplater0000".into(),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("standard".into()),
            retention_until: Some(5000),
            legal_hold: false,
        },
        attributes: Default::default(),
        expected_version: None,
    };
    db.upsert_resource("tenant-a", "http-later", &resource)
        .unwrap();
    let advanced = invoke(&app, "/advance", session(&first)).await;
    assert_eq!(advanced["session"], first["session"]);
    assert_eq!(
        advanced["observation"]["applied_mutations"]
            .as_u64()
            .unwrap(),
        first["observation"]["applied_mutations"].as_u64().unwrap() + 1
    );
    let receipt = invoke(
        &app,
        "/activate",
        serde_json::json!({"session":first["session"],"expected_active":null}),
    )
    .await;
    assert_eq!(
        receipt["commit_seq"].as_u64().unwrap(),
        advanced["observation"]["observed_head"].as_u64().unwrap() + 1
    );
    let mut expected = receipt;
    expected["idempotent_replay"] = true.into();
    let replay = json(
        app.clone()
            .oneshot(super::write::post(
                "/v1/retention/generations/1/activate",
                "owner-key",
                "prepared-switch",
                r#"{"expected_active":null}"#,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(replay, expected);
    db.verify().unwrap();
}

#[tokio::test]
async fn retired_prepared_rollback_and_active_refresh_preserve_real_lifecycle() {
    let (root, db) = physical::ready(2, true);
    physical::activate(&db, 1, None);
    physical::activate(&db, 2, Some(1));
    let app = app(db.clone());
    let retired = prepare(&app, 1).await;
    assert_eq!(retired["observation"]["state"], "retired");
    let receipt = invoke(
        &app,
        "/rollback",
        serde_json::json!({"session":retired["session"],"expected_active":2}),
    )
    .await;
    assert_eq!(receipt["generation"], 1);
    let active = prepare(&app, 1).await;
    assert_eq!(active["observation"]["state"], "active");
    let head = db.metrics().unwrap().commit_seq;
    let files = physical::namespace_bytes(root.path());
    let refreshed = invoke(&app, "/refresh", session(&active)).await;
    assert_eq!(refreshed["observed_head"], head);
    assert!(refreshed.get("session").is_none());
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(physical::namespace_bytes(root.path()), files);
    wait_zero(&db).await;
    db.verify().unwrap();
}

#[tokio::test]
async fn scope_router_and_consumed_token_do_not_reveal_or_steal_current_session() {
    let (_root, db) = physical::ready(1, true);
    let keys = ApiKeys::parse(&format!(
        "{KEYS},other-admin=system|subject=other|allow=retention.manage"
    ))
    .unwrap();
    let app = router(db.clone(), keys, 4096);
    let value = prepare(&app, 1).await;
    let before = io_snapshot(&db);
    for suffix in ["/status", "/advance", "/refresh", "/cancel"] {
        let wrong = app
            .clone()
            .oneshot(post(
                suffix,
                "other-admin",
                serde_json::to_string(&session(&value)).unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(wrong.status(), StatusCode::NOT_FOUND);
    }
    let other_router = super::app(db.clone());
    assert_eq!(
        other_router
            .oneshot(post(
                "/cancel",
                "owner-key",
                serde_json::to_string(&session(&value)).unwrap()
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(io_snapshot(&db), before);
    let mut changed_context = post(
        "/cancel",
        "owner-key",
        serde_json::to_string(&session(&value)).unwrap(),
    );
    changed_context.headers_mut().insert(
        crate::api::WORKSPACE_HEADER,
        "other-workspace".parse().unwrap(),
    );
    assert_eq!(
        app.clone().oneshot(changed_context).await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(invoke(&app, "/status", session(&value)).await, value);
    invoke(&app, "/cancel", session(&value)).await;
}

#[tokio::test]
async fn idle_expiry_and_router_drop_release_real_pin_and_shared_admission() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let value = invoke(
        &app,
        "",
        serde_json::json!({"generation":1,"limits":{"deadline_ms":1000}}),
    )
    .await;
    assert!(memory(&db).usage().used > 0);
    wait_zero(&db).await;
    drop(physical::claim_generation(&db, 1).unwrap());
    assert_eq!(
        app.clone()
            .oneshot(post(
                "/status",
                "owner-key",
                serde_json::to_string(&session(&value)).unwrap()
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let value = prepare(&app, 1).await;
    assert!(value["session"].is_string());
    drop(app);
    wait_zero(&db).await;
    drop(physical::claim_generation(&db, 1).unwrap());
}

#[tokio::test]
async fn readonly_observation_is_allowed_but_native_consumption_is_not() {
    let (root, db) = physical::ready(1, true);
    let head = db.metrics().unwrap().commit_seq;
    drop(db);
    let db = reopen_readonly(root.path());
    let app = app(db.clone());
    let value = prepare(&app, 1).await;
    assert_eq!(invoke(&app, "/advance", session(&value)).await, value);
    let response = app
        .clone()
        .oneshot(post(
            "/activate",
            "owner-key",
            serde_json::json!({"session":value["session"],"expected_active":null}).to_string(),
        ))
        .await
        .unwrap();
    assert!(!response.status().is_success());
    drop(response);
    wait_zero(&db).await;
    assert_eq!(db.metrics().unwrap().commit_seq, head);
}
