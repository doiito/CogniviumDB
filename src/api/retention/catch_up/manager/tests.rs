use super::*;
use crate::engine::retention_control::tests::fixture;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Wake, Waker},
    time::Duration,
};

// Observe the slot synchronously when the oneshot sender wakes its consumer.
// Scheduling the next HTTP request independently can conceal a late release.
struct ObserveRelease {
    manager: SessionManager,
    observed: mpsc::Sender<bool>,
}

impl Wake for ObserveRelease {
    fn wake(self: Arc<Self>) {
        let released = self
            .manager
            .slot
            .try_lock()
            .is_ok_and(|slot| slot.is_none());
        let _ = self.observed.send(released);
    }
}

fn observe_slot_at_wake(
    manager: &SessionManager,
    result: &mut oneshot::Receiver<Result<Response, ApiError>>,
) -> mpsc::Receiver<bool> {
    let (observed, report) = mpsc::channel();
    let waker = Waker::from(Arc::new(ObserveRelease {
        manager: manager.clone(),
        observed,
    }));
    assert!(
        Pin::new(result)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    report
}

#[tokio::test]
async fn rollback_releases_session_before_waking_the_next_request() {
    let (_root, db) = fixture::ready(2, true);
    fixture::activate(&db, 1, None);
    fixture::activate(&db, 2, Some(1));
    let manager = SessionManager::default();
    let (reply, prepared) = oneshot::channel();
    let request = RetentionCatchUpRequest {
        generation: 1,
        limits: Default::default(),
    };
    let reserve = || db.reserve_retention_input(8192).unwrap();
    manager
        .prepare(
            db.clone(),
            Prepare {
                request,
                scope: fixture::manage(),
                input: reserve(),
                dispatch: reserve(),
                reply,
            },
            write::deadline(Instant::now(), request.limits.deadline_ms),
        )
        .unwrap();
    assert!(prepared.await.unwrap().unwrap().status().is_success());

    let id = manager.slot.lock().unwrap().as_ref().unwrap().id;
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let mut result = manager
        .submit(
            id,
            fixture::manage(),
            Operation::Rollback {
                key: "observe-terminal-rollback".into(),
                expected: 2,
            },
            reserve(),
            reserve(),
        )
        .unwrap();
    let bound = Duration::from_secs(30);
    entered.recv_timeout(bound).unwrap();
    let report = observe_slot_at_wake(&manager, &mut result);
    release.send(()).unwrap();
    let released = report.recv_timeout(bound).unwrap();
    assert!(result.await.unwrap().unwrap().status().is_success());
    assert!(
        released,
        "successful rollback exposed an occupied session slot"
    );
}

#[tokio::test]
async fn failed_prepare_releases_session_before_publishing_the_error() {
    let (_root, db) = fixture::ready(0, true);
    let manager = SessionManager::default();
    let (reply, mut result) = oneshot::channel();
    let report = observe_slot_at_wake(&manager, &mut result);
    let request = RetentionCatchUpRequest {
        generation: 1,
        limits: Default::default(),
    };
    manager
        .prepare(
            db.clone(),
            Prepare {
                request,
                scope: fixture::manage(),
                input: db.reserve_retention_input(8192).unwrap(),
                dispatch: db.reserve_retention_input(8192).unwrap(),
                reply,
            },
            write::deadline(Instant::now(), request.limits.deadline_ms),
        )
        .unwrap();
    assert!(report.recv_timeout(Duration::from_secs(30)).unwrap());
    assert_eq!(
        result.await.unwrap().unwrap().status(),
        axum::http::StatusCode::NOT_FOUND
    );
}
