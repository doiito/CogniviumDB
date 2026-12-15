use super::*;
use crate::engine::retention_control::tests::io_snapshot;
use std::{sync::mpsc::sync_channel, time::Duration};

#[derive(Clone, Copy)]
enum Operation {
    Register,
    Fail,
}

impl Operation {
    fn uri(self) -> &'static str {
        match self {
            Self::Register => "/v1/retention/generations",
            Self::Fail => "/v1/retention/generations/1/fail",
        }
    }
    fn body(self, millis: u64) -> String {
        let mut value: serde_json::Value = serde_json::from_str(match self {
            Self::Register => REGISTER,
            Self::Fail => r#"{"failure_code":"BUILD_FAILED"}"#,
        })
        .unwrap();
        value["deadline_ms"] = millis.into();
        value.to_string()
    }
    async fn prepare(self, db: Arc<crate::Database>) -> Router {
        let app = app(db);
        if matches!(self, Self::Fail) {
            json(
                app.clone()
                    .oneshot(post(
                        Self::Register.uri(),
                        "owner-key",
                        "setup",
                        Self::Register.body(30_000),
                    ))
                    .await
                    .unwrap(),
            )
            .await;
        }
        app
    }
    fn commit_seq(self) -> u64 {
        match self {
            Self::Register => 2,
            Self::Fail => 3,
        }
    }
}

async fn wait_until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("bounded observation of actual worker ownership");
}

async fn paused_write(operation: Operation) {
    let (_root, db) = fixture(0);
    let app = operation.prepare(db.clone()).await;
    let parent = memory(&db);
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let (observed, reached) = tokio::sync::oneshot::channel();
    let (continue_worker, can_continue) = sync_channel(1);
    // This independent backstop ALWAYS releases Storage, even if the old
    // synchronous handler stalls the only async executor thread.
    let observer = std::thread::spawn(move || {
        let entered = entered.recv_timeout(Duration::from_secs(30)).is_ok();
        let _ = observed.send(());
        let responsive = entered && can_continue.recv_timeout(Duration::from_secs(2)).is_ok();
        let _ = release.send(());
        responsive
    });
    let write = tokio::spawn(app.clone().oneshot(post(
        operation.uri(),
        "owner-key",
        "paused",
        operation.body(30_000),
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
    let retained = parent.usage().used;
    write.abort();
    let cancelled = write.await.is_err_and(|error| error.is_cancelled());
    let still_retained = parent.usage().used == retained && retained >= 8192 + 4096;
    let _ = continue_worker.send(());
    assert!(
        observer.join().unwrap(),
        "synchronous Storage blocked the async executor"
    );
    assert!(cancelled, "caller must abort before paused worker exits");
    assert!(
        still_retained,
        "caller abort must not refund actual worker owners"
    );
    wait_until(|| parent.usage().used == 0).await;
    let replay = json(
        app.oneshot(post(
            operation.uri(),
            "owner-key",
            "paused",
            operation.body(30_000),
        ))
        .await
        .unwrap(),
    )
    .await;
    assert_eq!(replay["commit_seq"], operation.commit_seq());
    assert_eq!(replay["idempotent_replay"], true);
    assert_eq!(db.metrics().unwrap().commit_seq, operation.commit_seq());
    assert_eq!(parent.usage().used, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn actual_register_storage_pause_keeps_executor_live_and_abort_ownership() {
    paused_write(Operation::Register).await;
}

#[tokio::test(flavor = "current_thread")]
async fn actual_fail_storage_pause_keeps_executor_live_and_abort_ownership() {
    paused_write(Operation::Fail).await;
}

#[test]
fn queued_short_writes_keep_absolute_deadline_and_finite_admission_after_abort() {
    for operation in [Operation::Register, Operation::Fail] {
        for abort in [false, true] {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .build()
                .unwrap();
            let (_root, db) = fixture(0);
            let app = runtime.block_on(operation.prepare(db.clone()));
            let parent = memory(&db);
            let head = db.metrics().unwrap().commit_seq;
            // metrics includes a governed Storage directory inventory. Freeze
            // the baseline AFTER that observation, not before its own I/O.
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
                let write = tokio::spawn(app.clone().oneshot(post(
                    operation.uri(),
                    "owner-key",
                    "queue",
                    operation.body(1),
                )));
                wait_until(|| parent.usage().used == parent.usage().limit).await;
                assert_eq!(
                    app.clone()
                        .oneshot(post(
                            operation.uri(),
                            "owner-key",
                            "denied",
                            operation.body(1),
                        ))
                        .await
                        .unwrap()
                        .status(),
                    StatusCode::SERVICE_UNAVAILABLE
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
                if abort {
                    write.abort();
                    assert!(write.await.unwrap_err().is_cancelled());
                    assert_eq!(parent.usage().used, parent.usage().limit);
                    drop(held);
                    release.send(()).unwrap();
                    held_thread.await.unwrap();
                    wait_until(|| parent.usage().used == 0).await;
                } else {
                    drop(held);
                    release.send(()).unwrap();
                    held_thread.await.unwrap();
                    let response = write.await.unwrap().unwrap();
                    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
                    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
                    let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                    assert_eq!(error["code"], "DEADLINE_EXCEEDED");
                }
                assert_eq!(io_snapshot(&db), before);
                assert_eq!(db.metrics().unwrap().commit_seq, head);
                assert_eq!(parent.usage().used, 0);
                let receipt = json(
                    app.oneshot(post(
                        operation.uri(),
                        "owner-key",
                        "queue",
                        operation.body(30_000),
                    ))
                    .await
                    .unwrap(),
                )
                .await;
                assert_eq!(receipt["idempotent_replay"], false);
                assert_eq!(receipt["commit_seq"], head + 1);
                assert_eq!(parent.usage().used, 0);
            });
        }
    }
}
