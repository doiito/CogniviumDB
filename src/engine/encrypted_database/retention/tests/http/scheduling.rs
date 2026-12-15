use super::*;
use cognivium_envelope_crypto::ObjectKind;
use std::{
    sync::{Condvar, Mutex},
    time::Duration,
};

#[derive(Default)]
pub(super) struct Gate {
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}
impl Gate {
    pub fn enter(&self) {
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        self.changed.notify_all();
        while !state.1 {
            state = self.changed.wait(state).unwrap();
        }
    }
    pub async fn wait(&self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !self.state.lock().unwrap().0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("original five-second physical-provider observation window");
    }
    pub fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}
pub(super) struct Release(pub Arc<Gate>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}
pub(super) async fn until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("bounded worker ownership observation");
}

#[tokio::test(flavor = "current_thread")]
async fn actual_accepted_encrypted_worker_stays_live_and_keeps_input_identity_and_dispatch_after_abort()
 {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    let router = app(&f);
    registered(&router).await;
    let gate = Arc::new(Gate::default());
    let release = Release(gate.clone());
    let entered = gate.clone();
    let once = std::sync::atomic::AtomicBool::new(true);
    f.provider.set(move |context, generate| {
        if generate
            && context[64] == ObjectKind::Scratch as u8
            && once.swap(false, Ordering::SeqCst)
        {
            entered.enter();
        }
    });
    let worker = tokio::spawn(router.clone().oneshot(post(
        BUILD,
        "retention-admin",
        "accepted-build",
        r#"{"deadline_ms":30000}"#,
    )));
    gate.wait().await;
    assert!(f.db.runtime.test_retention_engine_available());
    let health = tokio::time::timeout(
        Duration::from_secs(1),
        router
            .clone()
            .oneshot(Request::get("/health/live").body(Body::empty()).unwrap()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    let memory = f.db.resources.retention_control_memory.clone();
    let held = memory.usage().used;
    assert!(held > 8192 + 4096);
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    assert_eq!(memory.usage().used, held);
    release.0.release();
    until(|| memory.usage().used == 0).await;
    assert_eq!(f.db.commit_seq().unwrap(), f.head + 2);
    let outputs = f.provider.outputs.load(Ordering::Relaxed);
    f.provider.deny_outputs.store(true, Ordering::Relaxed);
    let receipt = parsed(
        send(&router, BUILD, "accepted-build", r#"{"deadline_ms":30000}"#).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(receipt["idempotent_replay"], true);
    assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
}

#[test]
fn queued_encrypted_requests_cancel_without_late_mutations_or_early_payload_refunds() {
    let _physical = physical();
    for building in [false, true] {
        let f = Fixture::new(false, None, false);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let router = app(&f);
            if building {
                registered(&router).await;
            }
            let original = f.db.commit_seq().unwrap();
            let memory = f.db.resources.retention_control_memory.clone();
            let gate = Arc::new(Gate::default());
            let release = Release(gate.clone());
            let occupied = gate.clone();
            let blocker = tokio::task::spawn_blocking(move || occupied.enter());
            gate.wait().await;
            let path = if building { BUILD } else { REGISTER };
            let body = if building {
                r#"{"deadline_ms":30000}"#
            } else {
                REGISTER_BODY
            };
            let request = tokio::spawn(router.clone().oneshot(post(
                path,
                "retention-admin",
                "cancel-before-worker",
                body,
            )));
            until(|| memory.usage().used > 8192 * 2).await;
            request.abort();
            assert!(request.await.unwrap_err().is_cancelled());
            until(|| memory.usage().used <= 8192).await;
            release.0.release();
            blocker.await.unwrap();
            until(|| memory.usage().used == 0).await;
            assert_eq!(f.db.commit_seq().unwrap(), original);
            let response = parsed(
                send(&router, path, "cancel-before-worker", body).await,
                StatusCode::OK,
            )
            .await;
            assert_eq!(response["idempotent_replay"], false);
            assert_eq!(f.db.commit_seq().unwrap(), original + 1);
        });
    }
}
