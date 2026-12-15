use super::*;
use cognivium_resource_governor::{IoClass, IoRequest, WorkloadId};
use std::{sync::mpsc::sync_channel, time::Duration};

async fn wait_until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("bounded observation of actual scrub ownership");
}

#[tokio::test]
async fn slow_body_consumes_original_scrub_deadline_before_artifact_io() {
    let (_root, db) = physical::ready(1, true);
    let head = db.metrics().unwrap().commit_seq;
    // metrics() resolves governed storage metadata; snapshot only afterwards.
    let before = io_snapshot(&db);
    let body = super::super::write::body_deadline::delayed_json(br#"{"limits":{"deadline_ms":1}}"#);
    let value = failure(
        app(db.clone())
            .oneshot(post(SCRUB, "owner-key", body))
            .await
            .unwrap(),
        StatusCode::REQUEST_TIMEOUT,
    )
    .await;
    assert_eq!(value["code"], "DEADLINE_EXCEEDED");
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(memory(&db).usage().used, 0);
}

#[test]
fn real_blocking_queue_deadline_and_abort_keep_finite_parent_admission() {
    for abort in [false, true] {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let (_root, db) = physical::ready(1, true);
        let app = app(db.clone());
        let parent = memory(&db);
        let head = db.metrics().unwrap().commit_seq;
        let before = io_snapshot(&db);
        let (entered, seen) = sync_channel(1);
        let (release, released) = sync_channel(1);
        let blocker = runtime.spawn_blocking(move || {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(30)).unwrap();
        });
        seen.recv_timeout(Duration::from_secs(30)).unwrap();
        runtime.block_on(async {
            let held = parent.reserve(parent.usage().limit - (4096 * 4 + 4096 + 8192)).unwrap();
            let scrub = tokio::spawn(app.clone().oneshot(post(SCRUB, "owner-key", r#"{"limits":{"deadline_ms":1}}"#)));
            wait_until(|| parent.usage().used == parent.usage().limit).await;
            assert_eq!(app.clone().oneshot(post(SCRUB, "owner-key", "{}")).await.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
            tokio::time::sleep(Duration::from_millis(20)).await;
            if abort {
                scrub.abort();
                assert!(scrub.await.unwrap_err().is_cancelled());
                assert_eq!(parent.usage().used, parent.usage().limit);
                drop(held);
                release.send(()).unwrap();
                blocker.await.unwrap();
                wait_until(|| parent.usage().used == 0).await;
            } else {
                drop(held);
                release.send(()).unwrap();
                blocker.await.unwrap();
                let value = failure(scrub.await.unwrap().unwrap(), StatusCode::REQUEST_TIMEOUT).await;
                assert_eq!(value["code"], "DEADLINE_EXCEEDED");
            }
            assert_eq!(io_snapshot(&db), before);
            assert_eq!(db.metrics().unwrap().commit_seq, head);
            assert_eq!(parent.usage().used, 0);
            assert_eq!(json(app.oneshot(post(SCRUB, "owner-key", "{}")).await.unwrap()).await["full_artifact"], true);
        });
    }
}

#[tokio::test(flavor = "current_thread")]
async fn real_metadata_admission_pause_keeps_executor_live_and_native_ownership_after_abort() {
    let (_root, db) = physical::ready(1, true);
    let app = app(db.clone());
    // Do not run metrics() while all actual device slots are deliberately held.
    let head = db.metrics().unwrap().commit_seq;
    let governor = crate::engine::retention_control::tests::io_governor(&db);
    let permits: Vec<_> = (0..governor.config().max_inflight_operations)
        .map(|_| {
            governor
                .acquire(
                    IoRequest::metadata(IoClass::Maintenance, WorkloadId(991)),
                    Deadline::unbounded(),
                )
                .unwrap()
        })
        .collect();
    let parent = memory(&db);
    let scrub = tokio::spawn(app.clone().oneshot(post(SCRUB, "owner-key", "{}")));
    wait_until(|| {
        governor
            .snapshot()
            .unwrap()
            .classes
            .values()
            .any(|class| class.queued > 0)
    })
    .await;
    let live = tokio::time::timeout(
        Duration::from_secs(1),
        app.clone().oneshot(request("/health/live", "owner-key")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(live.status(), StatusCode::OK);
    let busy = failure(
        app.clone()
            .oneshot(post(SCRUB, "owner-key", "{}"))
            .await
            .unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(busy["code"], "RETENTION_OPERATION_BUSY");
    let retained = parent.usage().used;
    assert!(retained >= 8192);
    scrub.abort();
    assert!(scrub.await.unwrap_err().is_cancelled());
    assert_eq!(parent.usage().used, retained);
    assert!(
        matches!(db.scrub_retention_generation("system", 1, &Default::default(), &physical::manage(), Deadline::unbounded()), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_OPERATION_BUSY")
    );
    drop(permits);
    wait_until(|| parent.usage().used == 0).await;
    assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(
        json(app.oneshot(post(SCRUB, "owner-key", "{}")).await.unwrap()).await["full_artifact"],
        true
    );
}
