use super::*;
use cognivium_resource_governor::{IoClass, IoRequest, WorkloadId};
use std::sync::mpsc::sync_channel;

async fn wait_until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("bounded observation of actual session ownership");
}

#[test]
fn real_blocking_queue_expiry_and_abort_hold_original_finite_admission_until_work_exits() {
    for abort in [false, true] {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let (_root, db) = physical::ready(1, true);
        let app = app(db.clone());
        let before = io_snapshot(&db);
        let (entered, seen) = sync_channel(1);
        let (release, released) = sync_channel(1);
        let blocker = runtime.spawn_blocking(move || {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(30)).unwrap();
        });
        seen.recv_timeout(Duration::from_secs(30)).unwrap();
        runtime.block_on(async {
            let parent = memory(&db);
            let attempt = tokio::spawn(app.clone().oneshot(post(
                "",
                "owner-key",
                r#"{"generation":1,"limits":{"deadline_ms":1000}}"#,
            )));
            wait_until(|| parent.usage().used >= 4096 * 4 + 4096 + 8192 * 2).await;
            assert_eq!(
                app.clone()
                    .oneshot(post("", "owner-key", r#"{"generation":1}"#))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
            if abort {
                attempt.abort();
                assert!(attempt.await.unwrap_err().is_cancelled());
                assert!(parent.usage().used > 0);
                release.send(()).unwrap();
                blocker.await.unwrap();
            } else {
                tokio::time::sleep(Duration::from_millis(1100)).await;
                release.send(()).unwrap();
                blocker.await.unwrap();
                failure(attempt.await.unwrap().unwrap(), StatusCode::REQUEST_TIMEOUT).await;
            }
            wait_zero(&db).await;
            assert_eq!(io_snapshot(&db), before);
            drop(physical::claim_generation(&db, 1).unwrap());
        });
    }
}

#[tokio::test(flavor = "current_thread")]
async fn cancel_waits_for_actual_inflight_switch_without_undoing_commit_and_executor_stays_live() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let value = prepare(&app, 1).await;
    assert!(
        matches!(physical::claim_generation(&db, 1), Err(error) if error.code == "ARTIFACT_GENERATION_BUSY")
    );
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let (observed, reached) = tokio::sync::oneshot::channel();
    let observer = std::thread::spawn(move || {
        let entered = entered.recv_timeout(Duration::from_secs(30)).is_ok();
        let _ = observed.send(entered);
    });
    let running = tokio::spawn(app.clone().oneshot(post(
        "/activate",
        "owner-key",
        serde_json::json!({"session":value["session"],"expected_active":null}).to_string(),
    )));
    assert!(
        tokio::time::timeout(Duration::from_secs(30), reached)
            .await
            .unwrap()
            .unwrap()
    );
    observer.join().unwrap();
    assert_eq!(
        app.clone()
            .oneshot(post("/status", "owner-key", session(&value).to_string()))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let cancel = tokio::spawn(app.clone().oneshot(post(
        "/cancel",
        "owner-key",
        session(&value).to_string(),
    )));
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let response = app
                .clone()
                .oneshot(post("/status", "owner-key", session(&value).to_string()))
                .await
                .unwrap();
            if response.status() == StatusCode::NOT_FOUND {
                break;
            }
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!cancel.is_finished());
    assert!(memory(&db).usage().used > 0);
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(1),
            app.clone().oneshot(request("/health/live", "owner-key"))
        )
        .await
        .unwrap()
        .unwrap()
        .status(),
        StatusCode::OK
    );
    release.send(()).unwrap();
    let receipt = json(running.await.unwrap().unwrap()).await;
    assert_eq!(json(cancel.await.unwrap().unwrap()).await["released"], true);
    let mut expected = receipt;
    expected["idempotent_replay"] = true.into();
    assert_eq!(
        json(
            app.clone()
                .oneshot(super::super::write::post(
                    "/v1/retention/generations/1/activate",
                    "owner-key",
                    "prepared-switch",
                    r#"{"expected_active":null}"#,
                ))
                .await
                .unwrap()
        )
        .await,
        expected
    );
    // The installed Active runtime legitimately retains its own read lease.
    // A fresh real candidate proves the session's shared admission was freed.
    wait_zero(&db).await;
    let fresh = prepare(&app, 1).await;
    invoke(&app, "/cancel", session(&fresh)).await;
    wait_zero(&db).await;
}

#[tokio::test(flavor = "current_thread")]
async fn aborted_preparation_refunds_pin_input_and_shared_permit_after_real_metadata_unblocks() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    let governor = crate::engine::retention_control::tests::io_governor(&db);
    let held: Vec<_> = (0..governor.config().max_inflight_operations)
        .map(|_| {
            governor
                .acquire(
                    IoRequest::metadata(IoClass::Maintenance, WorkloadId(998)),
                    Deadline::unbounded(),
                )
                .unwrap()
        })
        .collect();
    let running = tokio::spawn(
        app.clone()
            .oneshot(post("", "owner-key", r#"{"generation":1}"#)),
    );
    wait_until(|| {
        governor
            .snapshot()
            .unwrap()
            .classes
            .values()
            .any(|value| value.queued > 0)
    })
    .await;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    assert!(memory(&db).usage().used > 0);
    drop(held);
    wait_zero(&db).await;
    drop(physical::claim_generation(&db, 1).unwrap());
    let value = prepare(&app, 1).await;
    invoke(&app, "/cancel", session(&value)).await;
}
