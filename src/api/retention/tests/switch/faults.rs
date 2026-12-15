use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

#[tokio::test]
async fn actual_http_activate_and_rollback_wal_error_and_unwind_fence_and_recover_original_key() {
    for rollback in [false, true] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let (root, db) = fixture(0);
            let app = app(db.clone());
            if rollback {
                rollback_ready(&app).await;
            } else {
                ready(&app, 1).await;
            }
            let expected = rollback.then_some(2);
            let head = db.metrics().unwrap().commit_seq;
            let parent = memory(&db);
            let controller = db.wal_faults().unwrap();
            controller.arm(FaultPoint::AppendBegin, 1, action).unwrap();
            let response = app
                .clone()
                .oneshot(post(
                    &uri(1, rollback),
                    "owner-key",
                    "fault",
                    body(expected),
                ))
                .await
                .unwrap();
            assert!(!response.status().is_success());
            assert!(controller.was_triggered());
            if matches!(action, FaultAction::Panic) {
                let failure = error(response, StatusCode::SERVICE_UNAVAILABLE).await;
                assert_eq!(failure["code"], "RETENTION_SWITCH_WORKER_FAILED");
                assert_eq!(failure["retryable"], false);
                assert_eq!(failure["details"], serde_json::json!({}));
            } else {
                drop(response);
            }
            assert!(!db.is_ready());
            assert_eq!(
                db.retention_health("system", Deadline::unbounded())
                    .unwrap()
                    .runtime_phase,
                crate::RetentionReadRuntimePhase::Fenced
            );
            assert_eq!(parent.usage().used, 0);
            drop(app);
            drop(db);
            let db = crate::engine::retention_control::tests::reopen(root.path());
            let recovered = apply(
                &super::super::app(db.clone()),
                1,
                expected,
                rollback,
                "fault",
                "owner-key",
            )
            .await;
            assert_eq!(recovered["commit_seq"], head + 1);
            assert_eq!(db.metrics().unwrap().commit_seq, head + 1);
            assert!(db.is_ready());
            assert_eq!(
                db.retention_health("system", Deadline::unbounded())
                    .unwrap()
                    .runtime_generation,
                Some(1)
            );
            db.verify().unwrap();
            assert_eq!(memory(&db).usage().used, 0);
        }
    }
}
