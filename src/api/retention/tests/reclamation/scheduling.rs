use super::*;
use std::{sync::mpsc::sync_channel, time::Duration};

async fn wait_until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("bounded observation of real lifecycle worker ownership");
}

#[tokio::test]
async fn three_slow_bodies_consume_original_deadline_before_any_device_work() {
    for (route, bytes) in [
        (
            PLAN,
            br#"{"operation":"reclaim_retired","limits":{"deadline_ms":1}}"#.as_slice(),
        ),
        (
            RECLAIM,
            br#"{"generations":[1],"expected_catalog_revision":1,"limits":{"deadline_ms":1}}"#
                .as_slice(),
        ),
        (
            DISCARD,
            br#"{"generations":[1,2],"expected_catalog_revision":1,"limits":{"deadline_ms":1}}"#
                .as_slice(),
        ),
    ] {
        let (_root, db) = prepared(route == DISCARD);
        let head = db.metrics().unwrap().commit_seq;
        let before = io_snapshot(&db);
        let body = super::super::write::body_deadline::delayed_json(bytes);
        let failure = error(
            app(db.clone())
                .oneshot(post(route, "owner-key", body))
                .await
                .unwrap(),
            StatusCode::REQUEST_TIMEOUT,
        )
        .await;
        assert_eq!(failure["code"], "DEADLINE_EXCEEDED");
        assert_eq!(io_snapshot(&db), before);
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        assert_eq!(memory(&db).usage().used, 0);
    }
}

#[test]
fn three_real_blocking_queues_keep_deadline_and_admission_after_http_abort() {
    for route in [PLAN, RECLAIM, DISCARD] {
        for abort in [false, true] {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .build()
                .unwrap();
            let (_root, db) = prepared(route == DISCARD);
            let app = app(db.clone());
            let mut body = if route == PLAN {
                plan_body(false)
            } else {
                terminal_body(&db, route == DISCARD)
            };
            body["limits"] = serde_json::json!({"deadline_ms":1});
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
                let held = parent
                    .reserve(parent.usage().limit - (4096 * 4 + 4096 + 8192))
                    .unwrap();
                let queued = tokio::spawn(app.clone().oneshot(post(
                    route,
                    "owner-key",
                    body.to_string(),
                )));
                wait_until(|| parent.usage().used == parent.usage().limit).await;
                let refused = app
                    .clone()
                    .oneshot(post(route, "owner-key", body.to_string()))
                    .await
                    .unwrap();
                error(refused, StatusCode::SERVICE_UNAVAILABLE).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
                if abort {
                    queued.abort();
                    assert!(queued.await.unwrap_err().is_cancelled());
                    assert_eq!(parent.usage().used, parent.usage().limit);
                    drop(held);
                    release.send(()).unwrap();
                    blocker.await.unwrap();
                    wait_until(|| parent.usage().used == 0).await;
                } else {
                    drop(held);
                    release.send(()).unwrap();
                    blocker.await.unwrap();
                    let failure =
                        error(queued.await.unwrap().unwrap(), StatusCode::REQUEST_TIMEOUT).await;
                    assert_eq!(failure["code"], "DEADLINE_EXCEEDED");
                }
                assert_eq!(parent.usage().used, 0);
                assert_eq!(io_snapshot(&db), before);
                assert_eq!(db.metrics().unwrap().commit_seq, head);
            });
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn both_terminal_storage_pauses_keep_executor_live_and_commit_after_caller_abort() {
    for discard in [false, true] {
        let (_root, db) = prepared(discard);
        let app = app(db.clone());
        let parent = memory(&db);
        let body = terminal_body(&db, discard).to_string();
        let head = db.metrics().unwrap().commit_seq;
        let (entered, release) = db.arm_integration_storage_prepared_pause();
        let (observed, reached) = tokio::sync::oneshot::channel();
        let (continue_worker, can_continue) = sync_channel(1);
        let observer = std::thread::spawn(move || {
            let entered = entered.recv_timeout(Duration::from_secs(30)).is_ok();
            let _ = observed.send(());
            let responsive = entered && can_continue.recv_timeout(Duration::from_secs(2)).is_ok();
            let _ = release.send(());
            responsive
        });
        let working = tokio::spawn(app.clone().oneshot(post(
            path(discard),
            "owner-key",
            body.clone(),
        )));
        tokio::time::timeout(Duration::from_secs(30), reached)
            .await
            .unwrap()
            .unwrap();
        let live = tokio::time::timeout(
            Duration::from_secs(1),
            app.clone().oneshot(request("/health/live", "owner-key")),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(live.status(), StatusCode::OK);
        let retained = parent.usage().used;
        working.abort();
        assert!(working.await.unwrap_err().is_cancelled());
        assert!(retained >= 8192 + 4096);
        assert_eq!(parent.usage().used, retained);
        continue_worker.send(()).unwrap();
        assert!(
            observer.join().unwrap(),
            "terminal worker stalled async executor"
        );
        wait_until(|| parent.usage().used == 0).await;
        let replay = json(
            app.oneshot(post(path(discard), "owner-key", body))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(replay["receipt"]["commit_seq"], head + 1);
        assert_eq!(replay["receipt"]["idempotent_replay"], true);
        assert!(replay["physical_progress"].is_null());
        assert_eq!(parent.usage().used, 0);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn plan_real_metadata_wait_keeps_executor_live_and_fee_owned_after_abort() {
    use cognivium_resource_governor::{IoClass, IoRequest, WorkloadId};
    let (_root, db) = prepared(false);
    let app = app(db.clone());
    let governor = crate::engine::retention_control::tests::io_governor(&db);
    let head = db.metrics().unwrap().commit_seq;
    let parent = memory(&db);
    let permits: Vec<_> = (0..governor.config().max_inflight_operations)
        .map(|_| {
            governor
                .acquire(
                    IoRequest::metadata(IoClass::Maintenance, WorkloadId(993)),
                    Deadline::unbounded(),
                )
                .unwrap()
        })
        .collect();
    let planning = tokio::spawn(app.clone().oneshot(post(
        PLAN,
        "owner-key",
        plan_body(false).to_string(),
    )));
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
        app.oneshot(request("/health/live", "owner-key")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(live.status(), StatusCode::OK);
    let retained = parent.usage().used;
    planning.abort();
    assert!(planning.await.unwrap_err().is_cancelled());
    assert!(retained >= 8192);
    assert_eq!(parent.usage().used, retained);
    drop(permits);
    wait_until(|| parent.usage().used == 0).await;
    assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
    assert_eq!(db.metrics().unwrap().commit_seq, head);
}
