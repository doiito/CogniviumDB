use super::*;
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use cognivium_storage_local::{FaultAction, FaultPoint};
use tower::ServiceExt;

fn request() -> ResourceWriteRequest {
    serde_json::from_value(serde_json::json!({
        "id": "publication", "payload": {"kind": "resource", "iri": "urn:publication", "scope": "test"}
    })).unwrap()
}

fn wal_bytes(directory: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut result = BTreeMap::new();
    let mut pending = vec![directory.join("wal")];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                result.insert(path.clone(), fs::read(path).unwrap());
            }
        }
    }
    result
}

fn assert_recovery<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result.unwrap_err(), Error::RecoveryRequired { ref code, .. } if code == "STORAGE_RECOVERY_REQUIRED")
    );
}

#[test]
fn publication_optional_post_wal_freeze_preserves_success_and_fences_next_commit() {
    for point in [
        FaultPoint::BeforeReplace,
        FaultPoint::ManifestReplaced,
        FaultPoint::BeforeInstall,
        FaultPoint::Installed,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(directory.path());
        config.storage.freeze_rows = 1;
        let db = Database::open(config.clone()).unwrap();
        db.publication_faults()
            .arm(point, 1, FaultAction::Error)
            .unwrap();
        let success = db.upsert_resource("tenant", "first", &request()).unwrap();
        assert_eq!(success.commit_seq, 1);
        assert!(!db.is_ready());
        let metrics = db.metrics().unwrap();
        assert!(!metrics.ready);
        assert!(metrics.storage_publication.recovery_required);
        assert_eq!(metrics.commit_seq, 1);
        assert_eq!(
            db.resource("tenant", "publication", None).unwrap().id,
            "publication"
        );
        let before = wal_bytes(directory.path());
        assert_recovery(db.upsert_resource("tenant", "second", &request()));
        assert_recovery(db.checkpoint());
        assert_recovery(db.checkpoint_range(
            &cognivium_storage_api::CheckpointRange {
                start: None,
                end: None,
            },
            None,
        ));
        assert_recovery(db.backup(&directory.path().join("backup")));
        assert_recovery(db.verify());
        assert_recovery(db.run_index_maintenance("system"));
        assert_eq!(wal_bytes(directory.path()), before);
        assert!(!directory.path().join("backup").exists());
        drop(db);
        let reopened = Database::open(config).unwrap();
        assert!(reopened.is_ready());
        let replay = reopened
            .upsert_resource("tenant", "first", &request())
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(replay.commit_seq, success.commit_seq);
        let mut second = request();
        second.expected_version = Some(1);
        assert_eq!(
            reopened
                .upsert_resource("tenant", "second", &second)
                .unwrap()
                .commit_seq,
            2
        );
    }
}

#[test]
fn publication_pre_wal_prepare_failure_leaves_wal_and_business_head_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.storage.memtable_retained_hard_bytes = 20_000;
    let db = Database::open(config.clone()).unwrap();
    let mut value = request();
    value
        .attributes
        .insert("body".into(), serde_json::json!("x".repeat(4096)));
    db.upsert_resource("tenant", "first", &value).unwrap();
    // Find the actual next preparation boundary without guessing projection row counts.
    db.publication_faults()
        .arm(FaultPoint::BeforeInstall, 1, FaultAction::Error)
        .unwrap();
    let mut rejected = None;
    for seq in 2..=64 {
        let before = wal_bytes(directory.path());
        value.expected_version = Some(seq - 1);
        let outcome = db.upsert_resource("tenant", &format!("key-{seq}"), &value);
        if matches!(outcome, Err(Error::RecoveryRequired { .. })) {
            assert_eq!(wal_bytes(directory.path()), before);
            assert_eq!(db.metrics().unwrap().commit_seq, seq - 1);
            assert_eq!(db.storage.head().unwrap(), CommitSeq(seq - 1));
            rejected = Some((seq, value.clone()));
            break;
        }
        assert!(
            db.is_ready(),
            "fixture must fail inside pre-WAL prepare, not optional auto-freeze"
        );
        outcome.unwrap();
    }
    let (seq, rejected_value) = rejected.expect("fixture reaches pre-WAL publication failure");
    assert!(db.publication_faults().was_triggered());
    drop(db);
    let reopened = Database::open(config).unwrap();
    let key = format!("key-{seq}");
    let committed = reopened
        .upsert_resource("tenant", &key, &rejected_value)
        .unwrap();
    assert_eq!(committed.commit_seq, seq);
    assert!(
        !committed.idempotent_replay,
        "rejected key was not consumed"
    );
    assert!(
        reopened
            .upsert_resource("tenant", &key, &rejected_value)
            .unwrap()
            .idempotent_replay
    );
}

async fn http(
    app: axum::Router,
    method: &str,
    uri: &str,
    key: &str,
    body: serde_json::Value,
) -> (u16, serde_json::Value) {
    let response = app
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("authorization", "Bearer test-key-publication")
                .header("idempotency-key", key)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn publication_http_readiness_read_only_and_nonretryable_503() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.storage.freeze_rows = 1;
    let db = Arc::new(Database::open(config).unwrap());
    let app = crate::api::router(
        db.clone(),
        crate::api::ApiKeys::parse("test-key-publication=tenant").unwrap(),
        1024 * 1024,
    );
    assert_eq!(
        http(
            app.clone(),
            "GET",
            "/health/ready",
            "",
            serde_json::Value::Null
        )
        .await
        .0,
        200
    );
    db.publication_faults()
        .arm(FaultPoint::BeforeInstall, 1, FaultAction::Error)
        .unwrap();
    assert_eq!(
        http(
            app.clone(),
            "POST",
            "/v1/resources",
            "first",
            serde_json::to_value(request()).unwrap()
        )
        .await
        .0,
        201
    );
    assert_eq!(
        http(
            app.clone(),
            "GET",
            "/health/ready",
            "",
            serde_json::Value::Null
        )
        .await
        .0,
        503
    );
    assert_eq!(
        http(
            app.clone(),
            "GET",
            "/health/live",
            "",
            serde_json::Value::Null
        )
        .await
        .0,
        200
    );
    assert_eq!(
        http(
            app.clone(),
            "GET",
            "/v1/resources/publication",
            "",
            serde_json::Value::Null
        )
        .await
        .0,
        200
    );
    let (status, body) = http(
        app,
        "POST",
        "/v1/resources",
        "second",
        serde_json::to_value(request()).unwrap(),
    )
    .await;
    assert_eq!(status, 503);
    assert_eq!(body["code"], "STORAGE_RECOVERY_REQUIRED");
    assert_eq!(body["retryable"], false);
}
