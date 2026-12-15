use cognivium_transport_tls::{
    ReloadableTls, TlsMaterial, TransportSession, TransportSnapshot, TransportTlsConfig,
};
use rcgen::{CertifiedKey, generate_simple_self_signed};

use super::*;

fn snapshot(generation: u64) -> TransportSnapshot {
    let config = TransportTlsConfig::from_json(
        format!(
            r#"{{
                "format":"cognivium.transport-tls.v1",
                "generation":{generation},
                "mode":"server",
                "certificateChainFile":"/run/tls/server.pem",
                "privateKeyFile":"/run/tls/server.key"
            }}"#
        )
        .as_bytes(),
        |action| Action::parse(action).is_some(),
    )
    .unwrap();
    let CertifiedKey { cert, key_pair } =
        generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate = cert.pem();
    let key = key_pair.serialize_pem();
    TransportSnapshot::build(
        &config,
        TlsMaterial {
            certificate_chain_pem: certificate.as_bytes(),
            private_key_pem: key.as_bytes(),
            client_ca_pem: None,
            client_crl_pem: None,
        },
        [generation as u8; 32],
    )
    .unwrap()
}

fn metrics_request(session: Option<TransportSession>) -> Request<Body> {
    let mut request = Request::builder()
        .uri("/metrics")
        .header("authorization", "Bearer transport-key")
        .body(Body::empty())
        .unwrap();
    if let Some(session) = session {
        request.extensions_mut().insert(session);
    }
    request
}

#[tokio::test]
async fn transport_generation_is_required_and_fences_old_connections() {
    let directory = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let keys =
        ApiKeys::parse("transport-key=tenant-a|allow=metrics.read|policy_generation=1").unwrap();
    let transport = Arc::new(ReloadableTls::new(snapshot(1)));
    let app = router_with_authorizer_readiness_and_transport(
        database,
        keys.authorizer(),
        1024,
        Arc::new(AtomicBool::new(true)),
        transport.clone(),
    );

    assert_eq!(
        app.clone()
            .oneshot(metrics_request(None))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let session_v1 = TransportSession::server_authenticated(1);
    assert_eq!(
        app.clone()
            .oneshot(metrics_request(Some(session_v1.clone())))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    transport.activate(snapshot(2)).unwrap();
    assert_eq!(
        app.clone()
            .oneshot(metrics_request(Some(session_v1)))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let response = app
        .clone()
        .oneshot(metrics_request(Some(
            TransportSession::server_authenticated(2),
        )))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["transport"]["configurationGeneration"], 2);
    assert_eq!(value["transport"]["staleSessions"], 1);
    assert_eq!(value["transport"]["authorizationDenied"], 1);

    assert!(transport.mark_unavailable());
    assert_eq!(
        app.oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap()
        )
        .await
        .unwrap()
        .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

fn resource_write(session: TransportSession) -> Request<Body> {
    let mut request = Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("content-type", "application/json")
        .header("authorization", "Bearer transport-write-key")
        .header("idempotency-key", "tls-resource-write")
        .body(Body::from(
            r#"{"id":"tls-resource","payload":{"kind":"resource","iri":"urn:tls:resource","scope":"test"}}"#,
        ))
        .unwrap();
    request.extensions_mut().insert(session);
    request
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_rotation_before_wal_rejects_old_resource_write_session() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let keys = ApiKeys::parse(
        "transport-write-key=tenant-a|subject=tls-writer|allow=resource.write|policy_generation=1",
    )
    .unwrap();
    let transport = Arc::new(ReloadableTls::new(snapshot(1)));
    let app = router_with_authorizer_readiness_and_transport(
        db.clone(),
        keys.authorizer(),
        16 * 1024,
        Arc::new(AtomicBool::new(true)),
        transport.clone(),
    );
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let pending_app = app.clone();
    let pending = tokio::spawn(async move {
        pending_app
            .oneshot(resource_write(TransportSession::server_authenticated(1)))
            .await
            .unwrap()
    });
    tokio::task::spawn_blocking(move || {
        entered
            .recv_timeout(std::time::Duration::from_secs(30))
            .unwrap()
    })
    .await
    .unwrap();
    transport.activate(snapshot(2)).unwrap();
    release.send(()).unwrap();
    assert_eq!(pending.await.unwrap().status(), StatusCode::FORBIDDEN);
    assert_eq!(db.metrics().unwrap().commit_seq, 0);

    let response = app
        .oneshot(resource_write(TransportSession::server_authenticated(2)))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(db.metrics().unwrap().commit_seq, 1);
}
