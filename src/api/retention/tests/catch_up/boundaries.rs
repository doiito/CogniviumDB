use super::*;

struct PendingBody;
impl futures_core::Stream for PendingBody {
    type Item = std::result::Result<bytes::Bytes, std::io::Error>;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Pending
    }
}

#[tokio::test]
async fn session_response_clone_retains_only_bounded_fee_after_real_cancel() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let response = app
        .clone()
        .oneshot(post("", "owner-key", r#"{"generation":1}"#))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    let length: usize = response.headers()[CONTENT_LENGTH]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    assert_eq!(length, bytes.len());
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let clone = bytes.clone();
    drop(bytes);
    invoke(&app, "/cancel", session(&value)).await;
    drop(physical::claim_generation(&db, 1).unwrap());
    // The encoder retains actual capacity plus its common owner policy charge.
    // Completion may still be dropping its last tiny metadata owner after notify.
    tokio::time::timeout(Duration::from_secs(5), async {
        while memory(&db).usage().used > length * 2 + crate::wire_json::OWNER_POLICY_BYTES {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(length > 0 && length <= 4096);
    assert!(memory(&db).usage().used >= length + crate::wire_json::OWNER_POLICY_BYTES);
    drop(clone);
    wait_zero(&db).await;
}

#[tokio::test]
async fn pending_continuation_body_cannot_extend_original_session_deadline() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let value = invoke(
        &app,
        "",
        serde_json::json!({"generation":1,"limits":{"deadline_ms":1000}}),
    )
    .await;
    let before = io_snapshot(&db);
    let started = std::time::Instant::now();
    let body = Body::from_stream(PendingBody);
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        app.clone().oneshot(post("/advance", "owner-key", body)),
    )
    .await
    .unwrap()
    .unwrap();
    failure(response, StatusCode::REQUEST_TIMEOUT).await;
    assert!(started.elapsed() < Duration::from_secs(5));
    wait_zero(&db).await;
    assert_eq!(io_snapshot(&db), before);
    drop(physical::claim_generation(&db, 1).unwrap());
    assert_eq!(
        app.oneshot(post("/status", "owner-key", session(&value).to_string()))
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn original_tail_cap_is_not_replaced_by_a_continuation_default() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let value = invoke(
        &app,
        "",
        serde_json::json!({"generation":1,"limits":{"maximum_tail_commits":1}}),
    )
    .await;
    for generation in 2..=3 {
        physical::register(&db, generation);
    }
    let head = db.metrics().unwrap().commit_seq;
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
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap()
            .runtime_generation,
        None
    );
    drop(physical::claim_generation(&db, 1).unwrap());
    let fresh = prepare(&app, 1).await;
    invoke(&app, "/cancel", session(&fresh)).await;
}

#[tokio::test]
async fn tampered_base_is_rejected_before_a_real_session_can_escape() {
    let (root, db) = physical::ready(1, true);
    let app = app(db.clone());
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
    let mut damaged = original.clone();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&path, damaged).unwrap();
    let head = db.metrics().unwrap().commit_seq;
    let response = app
        .clone()
        .oneshot(post("", "owner-key", r#"{"generation":1}"#))
        .await
        .unwrap();
    assert!(!response.status().is_success());
    drop(response);
    wait_zero(&db).await;
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    drop(physical::claim_generation(&db, 1).unwrap());
    std::fs::write(&path, original).unwrap();
    let value = prepare(&app, 1).await;
    invoke(&app, "/cancel", session(&value)).await;
}
