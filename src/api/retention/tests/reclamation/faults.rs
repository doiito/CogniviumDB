use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

#[tokio::test]
async fn actual_terminal_http_wal_error_unwind_fence_and_original_key_recovery() {
    for discard in [false, true] {
        for point in [FaultPoint::AppendBegin, FaultPoint::Installed] {
            for action in [FaultAction::Error, FaultAction::Panic] {
                let (root, db) = prepared(discard);
                let app = app(db.clone());
                let body = terminal_body(&db, discard).to_string();
                let head = db.metrics().unwrap().commit_seq;
                let controller = db.wal_faults().unwrap();
                controller.arm(point, 1, action).unwrap();
                let response = app
                    .clone()
                    .oneshot(post(path(discard), "owner-key", body.clone()))
                    .await
                    .unwrap();
                let status = response.status();
                assert!(!status.is_success());
                let failure = error(response, status).await;
                assert!(!failure.to_string().contains(root.path().to_str().unwrap()));
                if matches!(action, FaultAction::Panic) {
                    assert_eq!(failure["code"], "RETENTION_TERMINAL_WORKER_FAILED");
                    assert_eq!(failure["retryable"], false);
                }
                assert!(controller.was_triggered());
                assert!(!db.is_ready());
                assert_eq!(memory(&db).usage().used, 0);
                drop(app);
                drop(db);
                let db = crate::engine::retention_control::tests::reopen(root.path());
                let result = json(
                    super::super::app(db.clone())
                        .oneshot(post(path(discard), "owner-key", body))
                        .await
                        .unwrap(),
                )
                .await;
                assert_eq!(result["receipt"]["commit_seq"], head + 1);
                assert_eq!(
                    result["receipt"]["idempotent_replay"],
                    matches!(point, FaultPoint::Installed)
                );
                assert_eq!(db.metrics().unwrap().commit_seq, head + 1);
                assert!(db.is_ready());
                db.verify().unwrap();
            }
        }
    }
}
