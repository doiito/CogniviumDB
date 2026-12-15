use super::super::authorization::Live;
use super::*;
use std::sync::atomic::AtomicBool;

#[tokio::test]
async fn encrypted_http_switch_revocation_during_actual_artifact_key_open_refuses_final_commit_and_same_key_retries()
 {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    first_activation::prepare(&f);
    let auth = Live::new();
    let router = encrypted_database_router_with_authorizer(f.db.clone(), auth.clone(), 128 * 1024);
    for (index, (path, key, body)) in operations().into_iter().enumerate() {
        if index == 1 {
            super::super::super::native_switch::second_ready(&f);
        }
        let head = f.db.commit_seq().unwrap();
        let once = Arc::new(AtomicBool::new(true));
        let fired = once.clone();
        let revoked = auth.clone();
        let weak = Arc::downgrade(&f.db);
        f.provider.set(move |context, generate| {
            if !generate
                && context[64] == cognivium_envelope_crypto::ObjectKind::Index as u8
                && fired.swap(false, Ordering::SeqCst)
            {
                assert!(
                    weak.upgrade()
                        .unwrap()
                        .runtime
                        .test_retention_engine_available()
                );
                revoked.available.store(false, Ordering::SeqCst);
            }
        });
        let error = parsed(send(&router, path, key, body).await, StatusCode::FORBIDDEN).await;
        assert_eq!(error["code"], "FORBIDDEN");
        assert_eq!(error["details"], serde_json::json!({}));
        assert!(
            !once.load(Ordering::SeqCst),
            "actual artifact key callback must run"
        );
        assert_eq!(f.db.commit_seq().unwrap(), head);
        f.db.ready().unwrap();
        if let Some(runtime) = f.db.runtime.test_retention_original_runtime().unwrap() {
            assert!(runtime.test_switch_slot().is_none());
        }
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
        f.provider.set(|_, _| {});
        auth.reset();
        let receipt = parsed(send(&router, path, key, body).await, StatusCode::OK).await;
        assert_eq!(receipt["commit_seq"], head + 1);
        assert_eq!(receipt["idempotent_replay"], false);
        assert_eq!(actual_subject(&f.db, head + 1), "live-retention-admin");
    }
    assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
}
