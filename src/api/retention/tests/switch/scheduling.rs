use super::*;
use std::{sync::mpsc::sync_channel, time::Duration};

async fn prepared(app: &Router, rollback: bool) {
    if rollback {
        rollback_ready(app).await;
    } else {
        ready(app, 1).await;
    }
}

fn expected(rollback: bool) -> Option<u64> {
    rollback.then_some(2)
}
fn sequence(rollback: bool) -> u64 {
    if rollback { 8 } else { 4 }
}

async fn wait_until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("bounded observation of actual switch ownership");
}

async fn paused(rollback: bool) {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    prepared(&app, rollback).await;
    let parent = memory(&db);
    let old = db
        .retention_health("system", Deadline::unbounded())
        .unwrap();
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
    let switching = tokio::spawn(app.clone().oneshot(post(
        &uri(1, rollback),
        "owner-key",
        "paused",
        body(expected(rollback)),
    )));
    tokio::time::timeout(Duration::from_secs(30), reached)
        .await
        .unwrap()
        .unwrap();
    let health = tokio::time::timeout(
        Duration::from_secs(1),
        app.clone().oneshot(request("/health/live", "owner-key")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap(),
        old
    );
    let before = io_snapshot(&db);
    let busy = error(
        app.clone()
            .oneshot(post(
                &uri(1, rollback),
                "owner-key",
                "busy",
                body(expected(rollback)),
            ))
            .await
            .unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(busy["code"], "RETENTION_WRITE_BUSY");
    assert_eq!(io_snapshot(&db), before);
    let retained = parent.usage().used;
    switching.abort();
    assert!(switching.await.unwrap_err().is_cancelled());
    assert!(retained >= 8192 + 4096);
    assert_eq!(parent.usage().used, retained);
    let _ = continue_worker.send(());
    assert!(
        observer.join().unwrap(),
        "switch stalled the async executor"
    );
    wait_until(|| parent.usage().used == 0).await;
    let replay = apply(&app, 1, expected(rollback), rollback, "paused", "owner-key").await;
    assert_eq!(replay["commit_seq"], sequence(rollback));
    assert_eq!(replay["idempotent_replay"], true);
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap()
            .runtime_generation,
        Some(1)
    );
    assert_eq!(parent.usage().used, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn actual_http_activation_storage_pause_keeps_executor_live_and_abort_ownership() {
    paused(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn actual_http_rollback_storage_pause_keeps_executor_live_and_abort_ownership() {
    paused(true).await;
}

#[test]
fn actual_blocking_queue_keeps_switch_absolute_deadline_and_finite_admission_after_abort() {
    for rollback in [false, true] {
        for abort in [false, true] {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .build()
                .unwrap();
            let (_root, db) = fixture(0);
            let app = app(db.clone());
            runtime.block_on(prepared(&app, rollback));
            let parent = memory(&db);
            let head = db.metrics().unwrap().commit_seq;
            let before = io_snapshot(&db);
            let (entered, seen) = sync_channel(1);
            let (release, released) = sync_channel(1);
            let held_thread = runtime.spawn_blocking(move || {
                entered.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(30)).unwrap();
            });
            seen.recv_timeout(Duration::from_secs(30)).unwrap();
            runtime.block_on(async {
                let held = parent.reserve(parent.usage().limit - (4096 * 4 + 4096 + 8192)).unwrap();
                let queued_body = serde_json::json!({"expected_active": expected(rollback), "limits": {"deadline_ms": 1}}).to_string();
                let switching = tokio::spawn(app.clone().oneshot(post(&uri(1, rollback), "owner-key", "queued", queued_body)));
                wait_until(|| parent.usage().used == parent.usage().limit).await;
                assert_eq!(app.clone().oneshot(post(&uri(1, rollback), "owner-key", "denied", body(expected(rollback)))).await.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
                tokio::time::sleep(Duration::from_millis(20)).await;
                if abort {
                    switching.abort();
                    assert!(switching.await.unwrap_err().is_cancelled());
                    assert_eq!(parent.usage().used, parent.usage().limit);
                    drop(held);
                    release.send(()).unwrap();
                    held_thread.await.unwrap();
                    wait_until(|| parent.usage().used == 0).await;
                } else {
                    drop(held);
                    release.send(()).unwrap();
                    held_thread.await.unwrap();
                    let failure = error(switching.await.unwrap().unwrap(), StatusCode::REQUEST_TIMEOUT).await;
                    assert_eq!(failure["code"], "DEADLINE_EXCEEDED");
                    assert_eq!(failure["details"], serde_json::json!({}));
                }
                assert_eq!(io_snapshot(&db), before);
                assert_eq!(parent.usage().used, 0);
                assert_eq!(db.metrics().unwrap().commit_seq, head);
                let receipt = apply(&app, 1, expected(rollback), rollback, "queued", "owner-key").await;
                assert_eq!(receipt["commit_seq"], head + 1);
                assert_eq!(receipt["idempotent_replay"], false);
            });
        }
    }
}

#[tokio::test]
async fn slow_switch_body_consumes_original_deadline_before_any_artifact_io() {
    for rollback in [false, true] {
        let (_root, db) = fixture(0);
        let app = app(db.clone());
        prepared(&app, rollback).await;
        let head = db.metrics().unwrap().commit_seq;
        let before = io_snapshot(&db);
        let body = super::super::write::body_deadline::delayed_json(if rollback {
            br#"{"expected_active":2,"limits":{"deadline_ms":1}}"#
        } else {
            br#"{"expected_active":null,"limits":{"deadline_ms":1}}"#
        });
        let failure = error(
            app.clone()
                .oneshot(post(&uri(1, rollback), "owner-key", "slow", body))
                .await
                .unwrap(),
            StatusCode::REQUEST_TIMEOUT,
        )
        .await;
        assert_eq!(failure["code"], "DEADLINE_EXCEEDED");
        assert_eq!(io_snapshot(&db), before);
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        assert_eq!(memory(&db).usage().used, 0);
        assert_eq!(
            apply(&app, 1, expected(rollback), rollback, "slow", "owner-key").await["idempotent_replay"],
            false
        );
    }
}
