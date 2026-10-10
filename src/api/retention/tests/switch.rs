use super::write::{REGISTER, post};
use super::*;
use crate::engine::retention_control::tests::io_snapshot;

#[cfg(feature = "fault-injection")]
mod faults;
mod scheduling;

fn uri(generation: u64, rollback: bool) -> String {
    format!(
        "/v1/retention/generations/{generation}/{}",
        if rollback { "rollback" } else { "activate" }
    )
}

fn body(active: Option<u64>) -> String {
    serde_json::json!({"expected_active": active}).to_string()
}

async fn ready(app: &Router, generation: u64) {
    let mut register: serde_json::Value = serde_json::from_str(REGISTER).unwrap();
    register["deadline_ms"] = 30_000.into();
    assert_eq!(
        json(
            app.clone()
                .oneshot(post(
                    "/v1/retention/generations",
                    "owner-key",
                    &format!("register-{generation}"),
                    register.to_string(),
                ))
                .await
                .unwrap()
        )
        .await["generation"],
        generation
    );
    assert_eq!(
        json(
            app.clone()
                .oneshot(post(
                    &format!("/v1/retention/generations/{generation}/build"),
                    "owner-key",
                    &format!("build-{generation}"),
                    r#"{"deadline_ms":30000}"#,
                ))
                .await
                .unwrap()
        )
        .await["state"],
        "ready"
    );
}

async fn apply(
    app: &Router,
    generation: u64,
    active: Option<u64>,
    rollback: bool,
    key: &str,
    credential: &str,
) -> serde_json::Value {
    json(
        app.clone()
            .oneshot(post(
                &uri(generation, rollback),
                credential,
                key,
                body(active),
            ))
            .await
            .unwrap(),
    )
    .await
}

pub(super) async fn error(response: Response, status: StatusCode) -> serde_json::Value {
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

async fn rollback_ready(app: &Router) {
    ready(app, 1).await;
    apply(app, 1, None, false, "first", "owner-key").await;
    ready(app, 2).await;
    apply(app, 2, Some(1), false, "second", "owner-key").await;
}

#[tokio::test]
async fn switch_routes_authorize_true_system_manage_before_any_untrusted_input() {
    let (_root, db) = fixture(0);
    let keys = format!(
        "{KEYS},manage-key=system|subject=http-switch-admin|allow=retention.manage,deny-manage=system|roles=owner|deny=retention.manage,other-manage=tenant-a|allow=retention.manage"
    );
    let app = router(db.clone(), ApiKeys::parse(&keys).unwrap(), 4096);
    let before = io_snapshot(&db);
    for action in ["activate", "rollback"] {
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
            "deny-manage",
            "other-manage",
        ] {
            let response = app
                .clone()
                .oneshot(post(
                    &format!("/v1/retention/generations/not-u64/{action}?tenant=system"),
                    credential,
                    "",
                    "x".repeat(8192),
                ))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "{credential} {action}"
            );
            assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        }
        let mut missing = post(
            &format!("/v1/retention/generations/1/{action}"),
            "owner-key",
            "key",
            "{}",
        );
        missing.headers_mut().remove("authorization");
        assert_eq!(
            app.clone().oneshot(missing).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            app.clone()
                .oneshot(post(
                    &format!("/v1/retention/generations/1/{action}?unknown=1"),
                    "manage-key",
                    "key",
                    "{}",
                ))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(memory(&db).usage().used, 0);
    assert_eq!(db.metrics().unwrap().commit_seq, 1);
}

#[tokio::test]
async fn two_generation_http_switch_and_rollback_audit_subject_and_replay_original_receipts() {
    let (_root, db) = fixture(0);
    let keys = format!(
        "{KEYS},switch-key=system|subject=http-switch-subject|allow=retention.manage,other-switch=system|subject=other-subject|allow=retention.manage"
    );
    let app = router(db.clone(), ApiKeys::parse(&keys).unwrap(), 4096);
    ready(&app, 1).await;
    let first = apply(&app, 1, None, false, "first", "switch-key").await;
    assert_eq!(first["commit_seq"], 4);
    assert_eq!(first["state"], "active");
    ready(&app, 2).await;
    let second = apply(&app, 2, Some(1), false, "second", "switch-key").await;
    assert_eq!(second["commit_seq"], 7);
    let rollback = apply(&app, 1, Some(2), true, "rollback", "switch-key").await;
    assert_eq!(rollback["commit_seq"], 8);
    for (generation, active, action, key, mut original) in [
        (1, None, false, "first", first),
        (2, Some(1), false, "second", second),
        (1, Some(2), true, "rollback", rollback),
    ] {
        original["idempotent_replay"] = true.into();
        assert_eq!(
            apply(&app, generation, active, action, key, "switch-key").await,
            original
        );
    }
    for (credential, changed) in [
        ("other-switch", body(None)),
        (
            "switch-key",
            r#"{"expected_active":null,"limits":{"maximum_tail_commits":63}}"#.into(),
        ),
    ] {
        let failure = error(
            app.clone()
                .oneshot(post(&uri(1, false), credential, "first", changed))
                .await
                .unwrap(),
            StatusCode::CONFLICT,
        )
        .await;
        assert_eq!(failure["code"], "CONFLICT");
    }
    let health = json(
        app.clone()
            .oneshot(request("/v1/retention/health", "read-key"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(health["catalog_active_generation"], 1);
    assert_eq!(health["runtime_generation"], 1);
    assert_eq!(health["runtime_phase"], "active");
    for (seq, action) in [(4, "activate"), (7, "activate"), (8, "rollback")] {
        let audits = db.audit("system", 0, 16).unwrap();
        let audit = audits.iter().find(|event| event.commit_seq == seq).unwrap();
        assert_eq!(audit.subject, "http-switch-subject");
        assert_eq!(audit.action, format!("retention.generation.{action}"));
    }
    assert_eq!(db.metrics().unwrap().commit_seq, 8);
    assert_eq!(memory(&db).usage().used, 0);
    db.verify().unwrap();
}

#[tokio::test]
async fn strict_switch_body_headers_path_and_server_limits_reject_without_io_or_consuming_key() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    let before = io_snapshot(&db);
    for invalid in [
        "{}".into(),
        r#"{"expected_active":null,"generation":1}"#.into(),
        r#"{"expected_active":null,"tenant":"system"}"#.into(),
        r#"{"expected_active":null,"expected_active":2}"#.into(),
        r#"{"expected_active":-1}"#.into(),
        r#"{"expected_active":1.5}"#.into(),
        r#"{"expected_active":18446744073709551616}"#.into(),
        r#"{"expected_active":"1"}"#.into(),
        r#"{"expected_active":0}"#.into(),
        r#"{"expected_active":1}"#.into(),
        r#"{"expected_active":null,"limits":{"maximum_candidates":0}}"#.into(),
        r#"{"expected_active":null,"limits":{"maximum_tail_commits":65}}"#.into(),
        r#"{"expected_active":null,"limits":{"maximum_device_io_bytes":18446744073709551615}}"#
            .into(),
        r#"{"expected_active":null,"limits":{"deadline_ms":86400001}}"#.into(),
        r#"{"expected_active":null,"limits":{"deadline_ms":1,"deadline_ms":2}}"#.into(),
        "x".repeat(4097),
    ] {
        assert_eq!(
            app.clone()
                .oneshot(post(&uri(1, false), "owner-key", "retry", invalid))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(memory(&db).usage().used, 0);
    }
    for path in [
        "/v1/retention/generations/0/activate",
        "/v1/retention/generations/not-u64/activate",
        "/v1/retention/generations/18446744073709551616/rollback",
        "/v1/retention/generations/1/rollback",
    ] {
        assert_eq!(
            app.clone()
                .oneshot(post(path, "owner-key", "retry", body(None)))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    for case in 0..5 {
        let mut req = post(&uri(1, false), "owner-key", "retry", body(None));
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
                *req.uri_mut() = format!("{}?tenant=system", uri(1, false)).parse().unwrap();
            }
        }
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }
    let missing = error(
        app.clone()
            .oneshot(post(
                &uri(u64::MAX, false),
                "owner-key",
                "retry",
                body(None),
            ))
            .await
            .unwrap(),
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(missing["code"], "NOT_FOUND");
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(db.metrics().unwrap().commit_seq, 1);
    assert_eq!(memory(&db).usage().used, 0);
    ready(&app, 1).await;
    assert_eq!(
        apply(&app, 1, None, false, "retry", "owner-key").await["commit_seq"],
        4
    );
}

#[tokio::test]
async fn cas_lifecycle_errors_do_not_open_artifacts_and_error_and_success_bodies_own_their_fees() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    ready(&app, 1).await;
    let before = io_snapshot(&db);
    let parent = memory(&db);
    for (active, rollback) in [(Some(2), false), (Some(2), true)] {
        let response = app
            .clone()
            .oneshot(post(&uri(1, rollback), "owner-key", "cas", body(active)))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(parent.usage().used, 8192);
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        let clone = bytes.clone();
        let failure: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(failure["code"], "RETENTION_SWITCH_CAS");
        assert_eq!(failure["details"], serde_json::json!({}));
        assert!(!failure.to_string().contains("provider_config"));
        drop(bytes);
        assert_eq!(parent.usage().used, 8192);
        drop(clone);
        assert_eq!(parent.usage().used, 0);
    }
    assert_eq!(io_snapshot(&db), before);
    let response = app
        .clone()
        .oneshot(post(&uri(1, false), "owner-key", "cas", body(None)))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let used = parent.usage().used;
    assert!(used > 0);
    let bytes = to_bytes(response.into_body(), 2048).await.unwrap();
    let clone = bytes.clone();
    drop(bytes);
    assert_eq!(parent.usage().used, used);
    drop(clone);
    assert_eq!(parent.usage().used, 0);
    let before = io_snapshot(&db);
    let error = error(
        app.oneshot(post(&uri(1, false), "owner-key", "again", body(None)))
            .await
            .unwrap(),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(error["code"], "RETENTION_SWITCH_CAS");
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(db.metrics().unwrap().commit_seq, 4);
}
