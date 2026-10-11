use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

#[tokio::test]
async fn prepared_http_consumers_all_wal_error_and_unwind_boundaries_keep_original_receipts() {
    for rollback in [false, true] {
        for point in FaultPoint::APPEND {
            for action in [FaultAction::Error, FaultAction::Panic] {
                let (root, db) = physical::ready(if rollback { 2 } else { 1 }, true);
                if rollback {
                    physical::activate(&db, 1, None);
                    physical::activate(&db, 2, Some(1));
                }
                let head = db.metrics().unwrap().commit_seq;
                let app = super::super::app(db.clone());
                let value = prepare(&app, 1).await;
                let faults = db.wal_faults().unwrap();
                faults.arm(point, 1, action).unwrap();
                let response = app.clone().oneshot(post(if rollback { "/rollback" } else { "/activate" }, "owner-key", serde_json::json!({"session":value["session"],"expected_active":rollback.then_some(2)}).to_string())).await.unwrap();
                assert!(!response.status().is_success(), "{point:?} {action:?}");
                let error: serde_json::Value =
                    serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap())
                        .unwrap();
                assert_eq!(error["details"], serde_json::json!({}));
                assert!(faults.was_triggered());
                assert!(!db.is_ready());
                wait_zero(&db).await;
                drop(app);
                drop(db);
                let db = crate::engine::retention_control::tests::reopen(root.path());
                let recovered = db.metrics().unwrap().commit_seq;
                assert!([head, head + 1].contains(&recovered));
                let app = super::super::app(db.clone());
                let body = serde_json::json!({"expected_active":rollback.then_some(2)}).to_string();
                let receipt = json(
                    app.oneshot(super::super::write::post(
                        if rollback {
                            "/v1/retention/generations/1/rollback"
                        } else {
                            "/v1/retention/generations/1/activate"
                        },
                        "owner-key",
                        "prepared-switch",
                        body,
                    ))
                    .await
                    .unwrap(),
                )
                .await;
                assert_eq!(receipt["commit_seq"], head + 1);
                assert_eq!(receipt["idempotent_replay"], recovered == head + 1);
                db.verify().unwrap();
                println!(
                    "HTTP_CATCH_UP_WAL rollback={rollback} point={point:?} action={action:?} recovered_head={recovered}"
                );
            }
        }
    }
}
