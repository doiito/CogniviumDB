use super::*;

/// A valid request can pay for authentication, decoding and dispatch while the
/// original control reservation is under pressure. This is retryable admission,
/// not malformed input; no provider output or durable mutation may be attempted.
pub(super) async fn control_reservation_refuses_after_original_http_input(
    fixture: &Fixture,
    router: &Router,
    build: bool,
) {
    let memory = &fixture.db.resources.retention_control_memory;
    let held = memory
        .reserve(memory.available_bytes() - 300 * 1024)
        .unwrap();
    let before = memory.usage().used;
    let head = fixture.db.commit_seq().unwrap();
    let outputs = fixture.provider.outputs.load(Ordering::SeqCst);
    let wal = fixture.provider.wal.load(Ordering::SeqCst);
    let response = send(
        router,
        if build { BUILD } else { REGISTER },
        if build {
            "bounded-build"
        } else {
            "http-register"
        },
        if build {
            r#"{"maximum_metadata_operations":1,"deadline_ms":30000}"#
        } else {
            REGISTER_BODY
        },
    )
    .await;
    let error = parsed(response, StatusCode::SERVICE_UNAVAILABLE).await;
    assert_eq!(error["code"], "RETENTION_READ_MEMORY");
    assert_eq!(error["retryable"], true);
    let progress: Value = serde_json::from_str(
        error["details"]["retention_build_progress_v1"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(progress["version"], 1);
    assert!(progress["io"].is_null());
    assert_eq!(fixture.db.commit_seq().unwrap(), head);
    fixture.db.ready().unwrap();
    assert_eq!(fixture.provider.outputs.load(Ordering::SeqCst), outputs);
    assert_eq!(fixture.provider.wal.load(Ordering::SeqCst), wal);
    assert_eq!(memory.usage().used, before);
    drop(held);
    assert_eq!(memory.usage().used, 0);
}

pub(super) async fn catalog_capture_refuses_before_output_or_wal(
    fixture: &Fixture,
    router: &Router,
) {
    let memory = fixture.db.runtime.test_retention_catalog_memory().unwrap();
    let before = memory.usage().used;
    // This is the process parent, also funding HTTP/control children. Leave
    // enough for their original fees so failure occurs at source capture.
    let held = memory
        .reserve(memory.available_bytes() - 512 * 1024)
        .unwrap();
    let head = fixture.db.commit_seq().unwrap();
    let outputs = fixture.provider.outputs.load(Ordering::SeqCst);
    let wal = fixture.provider.wal.load(Ordering::SeqCst);
    let error = parsed(
        send(
            router,
            BUILD,
            "bounded-build",
            r#"{"maximum_metadata_operations":1,"deadline_ms":30000}"#,
        )
        .await,
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(error["code"], "MEMORY_BUDGET_EXCEEDED");
    assert_eq!(error["retryable"], true);
    let progress: Value = serde_json::from_str(
        error["details"]["retention_build_progress_v1"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(progress["version"], 1);
    assert!(progress["io"].is_null());
    assert_eq!(fixture.db.commit_seq().unwrap(), head);
    assert_eq!(fixture.provider.outputs.load(Ordering::SeqCst), outputs);
    assert_eq!(fixture.provider.wal.load(Ordering::SeqCst), wal);
    drop(held);
    assert_eq!(memory.usage().used, before);
    fixture.db.ready().unwrap();
    assert_eq!(
        fixture.db.resources.retention_control_memory.usage().used,
        0
    );
}
