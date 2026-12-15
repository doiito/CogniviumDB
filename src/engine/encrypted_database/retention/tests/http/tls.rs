use super::scheduling::{Gate, Release};
use super::*;
use crate::api::{Action, EncryptedObservabilityRuntime, encrypted_database_router_with_runtime};
use cognivium_envelope_crypto::ObjectKind;
use cognivium_transport_tls::{
    ReloadableTls, TlsMaterial, TransportSession, TransportSnapshot, TransportTlsConfig,
};
use std::sync::atomic::AtomicBool;

fn snapshot(generation: u64) -> TransportSnapshot {
    let config=TransportTlsConfig::from_json(format!(r#"{{"format":"cognivium.transport-tls.v1","generation":{generation},"mode":"server","certificateChainFile":"/run/tls/server.pem","privateKeyFile":"/run/tls/server.key"}}"#).as_bytes(),|action|Action::parse(action).is_some()).unwrap();
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    TransportSnapshot::build(
        &config,
        TlsMaterial {
            certificate_chain_pem: cert.pem().as_bytes(),
            private_key_pem: key_pair.serialize_pem().as_bytes(),
            client_ca_pem: None,
            client_crl_pem: None,
        },
        [generation as u8; 32],
    )
    .unwrap()
}
fn request(path: &str, key: &str, body: &'static str, generation: u64) -> Request<Body> {
    let mut request = post(path, "retention-admin", key, body);
    request
        .extensions_mut()
        .insert(TransportSession::server_authenticated(generation));
    request
}
#[tokio::test]
async fn original_tls_session_and_data_identity_are_revalidated_after_kms_before_encrypted_wal() {
    let _physical = physical();
    for building in [false, true] {
        let f = Fixture::new(false, None, !building);
        let transport = Arc::new(ReloadableTls::new(snapshot(1)));
        let router = encrypted_database_router_with_runtime(
            f.db.clone(),
            keys().authorizer(),
            128 * 1024,
            EncryptedObservabilityRuntime {
                readiness: None,
                transport: Some(transport.clone()),
            },
        );
        assert_eq!(
            send(&router, REGISTER, "missing-tls", "{").await.status(),
            StatusCode::FORBIDDEN
        );
        if building {
            parsed(
                router
                    .clone()
                    .oneshot(request(REGISTER, "tls-register", REGISTER_BODY, 1))
                    .await
                    .unwrap(),
                StatusCode::OK,
            )
            .await;
        } else {
            f.db.ingest(
                "tenant",
                "tls-rotation-prefix",
                crate::engine::tests::input(),
            )
            .unwrap();
        }
        let head = f.db.commit_seq().unwrap();
        let gate = Arc::new(Gate::default());
        let release = Release(gate.clone());
        let entered = gate.clone();
        let once = AtomicBool::new(true);
        f.provider.set(move |context, generate| {
            if generate
                && context[64]
                    == if building {
                        ObjectKind::Scratch as u8
                    } else {
                        ObjectKind::Wal as u8
                    }
                && once.swap(false, Ordering::SeqCst)
            {
                entered.enter();
            }
        });
        let path = if building { BUILD } else { REGISTER };
        let body = if building {
            r#"{"deadline_ms":30000}"#
        } else {
            REGISTER_BODY
        };
        let worker = tokio::spawn(router.clone().oneshot(request(
            path,
            "tls-final-check",
            body,
            1,
        )));
        gate.wait().await;
        assert!(f.db.runtime.test_retention_engine_available());
        transport.activate(snapshot(2)).unwrap();
        release.0.release();
        assert_eq!(
            worker.await.unwrap().unwrap().status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(f.db.commit_seq().unwrap(), head);
        f.db.ready().unwrap();
        assert_eq!(
            router
                .clone()
                .oneshot(request(path, "tls-final-check", "{", 1))
                .await
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let receipt = parsed(
            router
                .oneshot(request(path, "tls-final-check", body, 2))
                .await
                .unwrap(),
            StatusCode::OK,
        )
        .await;
        assert_eq!(receipt["commit_seq"], head + 1);
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
    }
}
