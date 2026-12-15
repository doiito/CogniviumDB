use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

#[tokio::test]
async fn actual_http_ready_wal_error_and_unwind_preserve_fence_and_restart_recovery() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        let (root, db) = fixture(0);
        let app = registered(db.clone()).await;
        let parent = memory(&db);
        let controller = db.wal_faults().unwrap();
        controller.arm(FaultPoint::AppendBegin, 1, action).unwrap();
        let response = app
            .clone()
            .oneshot(post(BUILD, "owner-key", "fault", "{}"))
            .await
            .unwrap();
        assert!(!response.status().is_success());
        assert!(controller.was_triggered());
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        if matches!(action, FaultAction::Panic) {
            assert_eq!(error["code"], "RETENTION_BUILD_WORKER_FAILED");
            assert_eq!(error["retryable"], false);
            assert_eq!(progress(&error).io, None);
        } else {
            assert!(progress(&error).io.unwrap().metadata_operations > 0);
        }
        drop(bytes);
        assert_eq!(parent.usage().used, 0);
        drop(app);
        drop(db);
        let db = crate::engine::retention_control::tests::reopen(root.path());
        let ready = json(
            app_for(db.clone())
                .oneshot(post(BUILD, "owner-key", "fault", "{}"))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(ready["commit_seq"], 3);
        db.verify().unwrap();
    }
}

fn app_for(db: Arc<crate::Database>) -> Router {
    super::super::app(db)
}
