use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

#[tokio::test]
async fn actual_short_write_wal_error_and_unwind_refund_and_recover_original_key() {
    for is_failure in [false, true] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let (root, db) = fixture(0);
            let router = app(db.clone());
            let register =
                r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#;
            if is_failure {
                json(
                    router
                        .clone()
                        .oneshot(post(
                            "/v1/retention/generations",
                            "owner-key",
                            "setup",
                            register,
                        ))
                        .await
                        .unwrap(),
                )
                .await;
            }
            let (uri, body, commit_seq) = if is_failure {
                (
                    "/v1/retention/generations/1/fail",
                    r#"{"failure_code":"BUILD_FAILED","deadline_ms":30000}"#,
                    3,
                )
            } else {
                ("/v1/retention/generations", register, 2)
            };
            let parent = memory(&db);
            let controller = db.wal_faults().unwrap();
            controller.arm(FaultPoint::AppendBegin, 1, action).unwrap();
            let response = router
                .clone()
                .oneshot(post(uri, "owner-key", "fault", body))
                .await
                .unwrap();
            assert!(!response.status().is_success());
            assert!(controller.was_triggered());
            if matches!(action, FaultAction::Panic) {
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
                let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
                let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(error["code"], "RETENTION_WRITE_WORKER_FAILED");
                assert_eq!(error["retryable"], false);
            } else {
                drop(response);
            }
            assert_eq!(parent.usage().used, 0);
            drop(router);
            drop(db);
            let db = crate::engine::retention_control::tests::reopen(root.path());
            let receipt = json(
                app(db.clone())
                    .oneshot(post(uri, "owner-key", "fault", body))
                    .await
                    .unwrap(),
            )
            .await;
            assert_eq!(receipt["commit_seq"], commit_seq);
            assert_eq!(db.metrics().unwrap().commit_seq, commit_seq);
            db.verify().unwrap();
            assert_eq!(memory(&db).usage().used, 0);
        }
    }
}
