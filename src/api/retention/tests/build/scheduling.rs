use super::*;
use crate::engine::retention_control::tests::io_snapshot;
use std::{sync::mpsc::sync_channel, time::Duration};

async fn wait_until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("bounded observation of actual worker progress");
}

#[tokio::test(flavor = "current_thread")]
async fn actual_storage_prepared_worker_does_not_block_executor_and_survives_caller_abort() {
    let (_root, db) = fixture(0);
    let app = registered(db.clone()).await;
    let parent = memory(&db);
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let (observed, reached) = tokio::sync::oneshot::channel();
    let observer = std::thread::spawn(move || {
        entered.recv_timeout(Duration::from_secs(30)).unwrap();
        observed.send(()).unwrap();
    });
    let build = tokio::spawn(app.clone().oneshot(post(BUILD, "owner-key", "abort", "{}")));
    tokio::time::timeout(Duration::from_secs(30), reached)
        .await
        .unwrap()
        .unwrap();
    observer.join().unwrap();
    let live = tokio::time::timeout(
        Duration::from_secs(1),
        app.clone().oneshot(request("/health/live", "owner-key")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(live.status(), StatusCode::OK);
    let retained = parent.usage().used;
    assert!(retained >= 8192 + 4096);
    build.abort();
    assert!(build.await.unwrap_err().is_cancelled());
    assert_eq!(parent.usage().used, retained);
    release.send(()).unwrap();
    wait_until(|| parent.usage().used == 0).await;
    let ready = json(
        app.oneshot(post(BUILD, "owner-key", "abort", "{}"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(ready["state"], "ready");
    assert_eq!(ready["commit_seq"], 3);
    assert_eq!(ready["idempotent_replay"], true);
    assert_eq!(db.metrics().unwrap().commit_seq, 3);
}

// Saturate the actual runtime blocking queue, not a simulated build permit.
#[test]
fn queued_build_keeps_absolute_deadline_and_finite_admission_after_abort() {
    for abort in [false, true] {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let (_root, db) = fixture(0);
        let app = runtime.block_on(registered(db.clone()));
        let parent = memory(&db);
        let before = io_snapshot(&db);
        let (entered, seen) = sync_channel(1);
        let (release, released) = sync_channel(1);
        let held_thread = runtime.spawn_blocking(move || {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(30)).unwrap();
        });
        seen.recv_timeout(Duration::from_secs(30)).unwrap();
        runtime.block_on(async {
            let fee = 4096 * 4 + 4096 + 8192;
            let held = parent.reserve(parent.usage().limit - fee).unwrap();
            let build = tokio::spawn(app.clone().oneshot(post(
                BUILD,
                "owner-key",
                "queue",
                r#"{"deadline_ms":1}"#,
            )));
            wait_until(|| parent.usage().used == parent.usage().limit).await;
            assert_eq!(
                app.clone()
                    .oneshot(post(BUILD, "owner-key", "denied", "{}"))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
            if abort {
                build.abort();
                assert!(build.await.unwrap_err().is_cancelled());
                assert_eq!(parent.usage().used, parent.usage().limit);
                drop(held);
                release.send(()).unwrap();
                held_thread.await.unwrap();
                wait_until(|| parent.usage().used == 0).await;
            } else {
                drop(held);
                release.send(()).unwrap();
                held_thread.await.unwrap();
                let error =
                    failure(build.await.unwrap().unwrap(), StatusCode::REQUEST_TIMEOUT).await;
                assert_eq!(error["code"], "DEADLINE_EXCEEDED");
                assert_eq!(progress(&error).io, None);
            }
            assert_eq!(io_snapshot(&db), before);
            assert_eq!(db.metrics().unwrap().commit_seq, 2);
            assert_eq!(parent.usage().used, 0);
            assert_eq!(
                json(
                    app.oneshot(post(BUILD, "owner-key", "queue", "{}"))
                        .await
                        .unwrap()
                )
                .await["state"],
                "ready"
            );
        });
    }
}
