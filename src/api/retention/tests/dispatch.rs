use super::*;
use axum::response::IntoResponse;
use std::sync::atomic::{AtomicBool, Ordering};

fn worker_error() -> crate::Error {
    crate::Error::RecoveryRequired {
        code: "RETENTION_WRITE_WORKER_FAILED".into(),
        message: "recover using the original key".into(),
    }
}

#[tokio::test]
async fn actual_worker_unwind_refunds_owned_input_and_dispatch_and_maps_join_error() {
    let (_root, db) = fixture(0);
    let parent = memory(&db);
    let input = db.reserve_retention_input(4096).unwrap();
    let error = super::super::dispatch::run(
        db,
        input,
        |_, _| -> () {
            panic!("injected HTTP dispatch worker unwind");
        },
        worker_error,
    )
    .await
    .unwrap_err();
    assert_eq!(parent.usage().used, 0);
    let response = error.into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["code"], "RETENTION_WRITE_WORKER_FAILED");
}

#[tokio::test]
async fn dispatch_admission_failure_never_queues_work_and_refunds_input() {
    let (_root, db) = fixture(0);
    let parent = memory(&db);
    let held = parent.reserve(parent.usage().limit - 4096).unwrap();
    let input = db.reserve_retention_input(4096).unwrap();
    let entered = Arc::new(AtomicBool::new(false));
    let observer = entered.clone();
    let result = super::super::dispatch::run(
        db,
        input,
        move |_, _| {
            observer.store(true, Ordering::Release);
        },
        worker_error,
    )
    .await;
    assert!(result.is_err());
    assert!(!entered.load(Ordering::Acquire));
    assert_eq!(parent.usage().used, parent.usage().limit - 4096);
    drop(held);
    assert_eq!(parent.usage().used, 0);
}
