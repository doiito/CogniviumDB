use super::*;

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
