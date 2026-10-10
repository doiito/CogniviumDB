use super::*;
use crate::engine::retention_control::tests::{fixture as physical, io_snapshot};
use cognivium_index_api::{ArtifactKey, ArtifactStore};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_types::{Generation, IndexId};

#[cfg(feature = "fault-injection")]
mod faults;
mod scheduling;

const PLAN: &str = "/v1/retention/reclamation-plan";
const RECLAIM: &str = "/v1/retention/reclaim";
const DISCARD: &str = "/v1/retention/discard-failed";

fn post(uri: &str, credential: &str, body: impl Into<Body>) -> Request<Body> {
    let mut request = super::write::post(uri, credential, "terminal-http", body);
    if uri.starts_with(PLAN) {
        request.headers_mut().remove("idempotency-key");
    }
    request
}

#[tokio::test]
async fn three_public_lifecycle_routes_reach_strict_contract_instead_of_not_found() {
    let (_root, db) = fixture(0);
    let app = app(db);
    let mut statuses = Vec::new();
    for path in [PLAN, RECLAIM, DISCARD] {
        statuses.push(
            app.clone()
                .oneshot(post(path, "owner-key", "{}"))
                .await
                .unwrap()
                .status(),
        );
    }
    assert_eq!(statuses, [StatusCode::BAD_REQUEST; 3]);
}

pub(super) fn prepared(discard: bool) -> (tempfile::TempDir, Arc<crate::Database>) {
    let (root, db) = physical::ready(if discard { 1 } else { 2 }, true);
    if discard {
        fail(&db, 1);
        physical::register(&db, 2);
        fail(&db, 2);
    } else {
        physical::activate(&db, 1, None);
        physical::activate(&db, 2, Some(1));
        physical::register(&db, 3);
    }
    (root, db)
}
pub(super) fn terminal_body(db: &crate::Database, discard: bool) -> serde_json::Value {
    serde_json::json!({
        "generations": if discard { vec![1, 2] } else { vec![1] },
        "expected_catalog_revision": db.retention_health("system", Deadline::unbounded()).unwrap().catalog_revision,
    })
}
fn path(discard: bool) -> &'static str {
    if discard { DISCARD } else { RECLAIM }
}
fn plan_body(discard: bool) -> serde_json::Value {
    serde_json::json!({"operation": if discard { "discard_failed" } else { "reclaim_retired" }, "limit":1})
}

fn pin(db: &crate::Database, root: &std::path::Path) -> cognivium_index_api::ArtifactRangeSnapshot {
    let binding = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(1))
        .unwrap()
        .unwrap()
        .artifact
        .unwrap();
    LocalArtifactStore::open(root.join("index-artifacts"))
        .unwrap()
        .open_range(
            &ArtifactKey {
                index_id: IndexId::parse("retention").unwrap(),
                generation: Generation(1),
            },
            &binding.manifest_digest,
        )
        .unwrap()
}

async fn error(response: Response, status: StatusCode) -> serde_json::Value {
    let value = super::switch::error(response, status).await;
    assert_eq!(value["details"], serde_json::json!({}));
    value
}

struct UnreadBody;
impl futures_core::Stream for UnreadBody {
    type Item = std::result::Result<bytes::Bytes, std::io::Error>;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        panic!("unauthorized lifecycle request must never poll the body");
    }
}

#[tokio::test]
async fn all_three_authorize_true_system_manage_before_headers_query_and_unread_body() {
    let (_root, db) = fixture(0);
    let keys = format!(
        "{KEYS},terminal-denied=system|roles=owner|deny=retention.manage,terminal-other=tenant-a|allow=retention.manage"
    );
    let app = router(db.clone(), ApiKeys::parse(&keys).unwrap(), 4096);
    let before = io_snapshot(&db);
    for route in [PLAN, RECLAIM, DISCARD] {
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
            "terminal-denied",
            "terminal-other",
        ] {
            let response = app
                .clone()
                .oneshot(post(
                    &format!("{route}?path=x"),
                    credential,
                    Body::from_stream(UnreadBody),
                ))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "{route} {credential}"
            );
            assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        }
        let mut request = post(route, "owner-key", Body::from_stream(UnreadBody));
        request.headers_mut().remove("authorization");
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
    }
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn strict_input_methods_headers_and_exact_integer_sets_refuse_before_device_work() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    let before = io_snapshot(&db);
    for route in [PLAN, RECLAIM, DISCARD] {
        for body in [
            "",
            "null",
            "{}",
            r#"{"tenant":"system"}"#,
            r#"{"operation":"reclaim_retired","operation":"discard_failed"}"#,
            r#"{"generations":[1,1],"expected_catalog_revision":1}"#,
            r#"{"generations":[2,1],"expected_catalog_revision":1}"#,
            r#"{"generations":[0],"expected_catalog_revision":1}"#,
            r#"{"generations":[1.0],"expected_catalog_revision":1}"#,
            r#"{"generations":[1],"expected_catalog_revision":18446744073709551616}"#,
            r#"{"generations":[1],"expected_catalog_revision":0}"#,
            r#"{"operation":"reclaim_retired","limit":0}"#,
            r#"{"operation":"reclaim_retired","limits":{"deadline_ms":0}}"#,
        ] {
            error(
                app.clone()
                    .oneshot(post(route, "owner-key", body))
                    .await
                    .unwrap(),
                StatusCode::BAD_REQUEST,
            )
            .await;
        }
        for mode in 0..6 {
            let mut request = post(
                route,
                "owner-key",
                if mode == 5 {
                    "x".repeat(4097)
                } else {
                    "{}".into()
                },
            );
            match mode {
                0 => {
                    request.headers_mut().remove(CONTENT_TYPE);
                }
                1 => {
                    request
                        .headers_mut()
                        .append(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                }
                2 => {
                    request
                        .headers_mut()
                        .insert("idempotency-key", HeaderValue::from_static(""));
                }
                3 => {
                    request
                        .headers_mut()
                        .append("idempotency-key", HeaderValue::from_static("duplicate"));
                }
                4 => {
                    *request.uri_mut() = format!("{route}?").parse().unwrap();
                }
                _ => {}
            }
            error(
                app.clone().oneshot(request).await.unwrap(),
                StatusCode::BAD_REQUEST,
            )
            .await;
        }
        assert_eq!(
            app.clone()
                .oneshot(request(route, "owner-key"))
                .await
                .unwrap()
                .status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
    }
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn readonly_plan_pages_freeze_head_bind_policy_subject_and_leave_exact_namespace() {
    let (root, db) = prepared(false);
    let keys =
        format!("{KEYS},terminal-manager=system|subject=terminal-manager|allow=retention.manage");
    let app = router(db.clone(), ApiKeys::parse(&keys).unwrap(), 4096);
    let head = db.metrics().unwrap().commit_seq;
    let files = physical::namespace_bytes(root.path());
    let first = json(
        app.clone()
            .oneshot(post(PLAN, "terminal-manager", plan_body(false).to_string()))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(first["rows"][0]["disposition"], "eligible");
    assert_eq!(first["observed_head"], head);
    assert_eq!(physical::namespace_bytes(root.path()), files);
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    let mut next = plan_body(false);
    next["continuation"] = serde_json::to_string(&first["continuation"])
        .unwrap()
        .into();
    unrelated(&db);
    let second = json(
        app.clone()
            .oneshot(post(PLAN, "terminal-manager", next.to_string()))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(second["observed_head"], head);
    assert_eq!(second["rows"][0]["disposition"], "incompatible_lifecycle");
    error(
        app.clone()
            .oneshot(post(PLAN, "owner-key", next.to_string()))
            .await
            .unwrap(),
        StatusCode::CONFLICT,
    )
    .await;
    next["minimum_retired_commits"] = 2.into();
    error(
        app.clone()
            .oneshot(post(PLAN, "terminal-manager", next.to_string()))
            .await
            .unwrap(),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn actual_pin_blocks_plan_and_whole_terminal_without_writes_then_original_key_succeeds() {
    for discard in [false, true] {
        let (root, db) = prepared(discard);
        let app = app(db.clone());
        let request = terminal_body(&db, discard).to_string();
        let range = pin(&db, root.path());
        let retained = range.files.values().next().unwrap().source.clone();
        drop(range);
        let head = db.metrics().unwrap().commit_seq;
        let files = physical::namespace_bytes(root.path());
        let planned = json(
            app.clone()
                .oneshot(post(PLAN, "owner-key", plan_body(discard).to_string()))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(planned["rows"][0]["disposition"], "busy");
        let failure = error(
            app.clone()
                .oneshot(post(path(discard), "owner-key", request.clone()))
                .await
                .unwrap(),
            StatusCode::SERVICE_UNAVAILABLE,
        )
        .await;
        assert_eq!(failure["code"], "ARTIFACT_GENERATION_BUSY");
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        assert_eq!(physical::namespace_bytes(root.path()), files);
        drop(retained);
        let fresh = json(
            app.clone()
                .oneshot(post(path(discard), "owner-key", request.clone()))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(fresh["receipt"]["commit_seq"], head + 1);
        assert_eq!(fresh["physical_progress"]["quarantined"], 1);
        assert_eq!(fresh["physical_progress"]["physical_pending"], 0);
        assert_eq!(fresh["receipt"]["idempotent_replay"], false);
        let replay = json(
            app.clone()
                .oneshot(post(path(discard), "owner-key", request.clone()))
                .await
                .unwrap(),
        )
        .await;
        let mut expected = fresh["receipt"].clone();
        expected["idempotent_replay"] = true.into();
        assert_eq!(replay["receipt"], expected);
        assert!(replay["physical_progress"].is_null());
        assert_eq!(db.metrics().unwrap().commit_seq, head + 1);
        let mut drift: serde_json::Value = serde_json::from_str(&request).unwrap();
        drift["expected_catalog_revision"] = 1.into();
        error(
            app.clone()
                .oneshot(post(path(discard), "owner-key", drift.to_string()))
                .await
                .unwrap(),
            StatusCode::CONFLICT,
        )
        .await;
        if !discard {
            assert_eq!(
                db.retention_health("system", Deadline::unbounded())
                    .unwrap()
                    .runtime_generation,
                Some(2)
            );
        }
        assert_eq!(memory(&db).usage().used, 0);
        db.verify().unwrap();
    }
}

#[tokio::test]
async fn success_bytes_retain_parent_fee_and_configured_budget_refusal_is_sanitized() {
    for route in [PLAN, RECLAIM, DISCARD] {
        let (_root, db) = prepared(route == DISCARD);
        let body = if route == PLAN {
            plan_body(false)
        } else {
            terminal_body(&db, route == DISCARD)
        };
        let response = app(db.clone())
            .oneshot(post(route, "owner-key", body.to_string()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 131072).await.unwrap();
        assert!(memory(&db).usage().used > 0);
        let copy = bytes.clone();
        drop(bytes);
        assert!(memory(&db).usage().used > 0);
        drop(copy);
        assert_eq!(memory(&db).usage().used, 0);
    }
    let (root, db) = prepared(false);
    let before = physical::namespace_bytes(root.path());
    let mut body = plan_body(false);
    body["limits"] = serde_json::json!({"maximum_metadata_operations":1});
    let failure = error(
        app(db.clone())
            .oneshot(post(PLAN, "owner-key", body.to_string()))
            .await
            .unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    let text = failure.to_string();
    assert!(!text.contains(root.path().to_str().unwrap()));
    assert_eq!(physical::namespace_bytes(root.path()), before);
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn plan_corrupt_manifest_is_never_eligible_and_error_does_not_leak_path() {
    let (root, db) = prepared(false);
    let generation = root
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            cognivium_common::Digest::blake3(b"retention").value,
            1
        ));
    let manifest = generation.join("MANIFEST.json");
    let original = std::fs::read(&manifest).unwrap();
    std::fs::write(&manifest, b"private-secret-broken-manifest").unwrap();
    let failure = error(
        app(db.clone())
            .oneshot(post(PLAN, "owner-key", plan_body(false).to_string()))
            .await
            .unwrap(),
        StatusCode::INTERNAL_SERVER_ERROR,
    )
    .await;
    let text = failure.to_string();
    assert!(!text.contains("private-secret") && !text.contains(root.path().to_str().unwrap()));
    std::fs::write(manifest, original).unwrap();
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn explicit_grace_cas_and_mixed_lifecycle_fail_atomically_without_namespace_changes() {
    let (root, db) = prepared(false);
    let app = app(db.clone());
    let head = db.metrics().unwrap().commit_seq;
    let files = physical::namespace_bytes(root.path());
    let mut plan = plan_body(false);
    plan["minimum_retired_commits"] = u64::MAX.into();
    plan["maximum_output_bytes"] = 4096.into();
    let planned = json(
        app.clone()
            .oneshot(post(PLAN, "owner-key", plan.to_string()))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(planned["rows"][0]["disposition"], "grace_pending");
    for mode in 0..3 {
        let mut body = terminal_body(&db, false);
        match mode {
            0 => body["minimum_retired_commits"] = u64::MAX.into(),
            1 => body["generations"] = serde_json::json!([1, 2]),
            _ => body["expected_catalog_revision"] = 1.into(),
        }
        error(
            app.clone()
                .oneshot(post(RECLAIM, "owner-key", body.to_string()))
                .await
                .unwrap(),
            StatusCode::CONFLICT,
        )
        .await;
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        assert_eq!(physical::namespace_bytes(root.path()), files);
    }
    assert_eq!(memory(&db).usage().used, 0);
}

#[tokio::test]
async fn readonly_replica_http_can_plan_without_writes_but_cannot_reclaim() {
    let (root, db) = prepared(false);
    let body = terminal_body(&db, false).to_string();
    drop(db);
    let mut config = crate::engine::test_config::bounded_database_fixture(root.path());
    config.access_mode = crate::DatabaseAccessMode::ReadOnlyReplica;
    let db = Arc::new(crate::Database::open(config).unwrap());
    let before = physical::namespace_bytes(root.path());
    let app = app(db.clone());
    let plan = json(
        app.clone()
            .oneshot(post(PLAN, "owner-key", plan_body(false).to_string()))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(plan["rows"][0]["disposition"], "eligible");
    let response = app.oneshot(post(RECLAIM, "owner-key", body)).await.unwrap();
    assert!(!response.status().is_success());
    drop(response);
    assert_eq!(physical::namespace_bytes(root.path()), before);
    assert_eq!(memory(&db).usage().used, 0);
}
