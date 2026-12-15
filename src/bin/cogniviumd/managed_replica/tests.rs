use super::*;
use axum::{body::Body, http::Request, http::StatusCode};
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_transport_tls::{ReloadableTls, TlsMaterial, TransportSnapshot, TransportTlsConfig};
use cogniviumdb::{Database, DatabaseAccessMode, DatabaseConfig, ManagedReplicaSeedRequest};
use tower::ServiceExt;

async fn ready(router: &HotRouter) -> StatusCode {
    router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn managed_route_replacement_preserves_transport_and_identity_readiness_gates() {
    let root = tempfile::tempdir().unwrap();
    let mut writer_config = DatabaseConfig::new(root.path().join("writer"));
    let segment = 16 * 1024 * 1024;
    writer_config.storage.columnar.max_segment_bytes = segment;
    writer_config.storage.columnar.max_cached_row_group_bytes = segment;
    writer_config.storage.columnar.max_row_group_bytes = segment;
    writer_config.storage.columnar.max_column_bytes = segment;
    writer_config.storage.max_base_segment_bytes = segment;
    writer_config.storage.base_segment_target_bytes = segment / 2;
    let writer = Database::open(writer_config.clone()).unwrap();
    let backup = root.path().join("backup");
    writer.backup(&backup).unwrap();
    let mut replica_config = writer_config;
    replica_config.data_dir = root.path().join("managed");
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    Database::initialize_managed_replica(
        replica_config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("route-lineage").unwrap(),
            source_id: SourceId::parse("route-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let service = Arc::new(ManagedReplicaService::open(replica_config).unwrap());
    let db = service.acquire().unwrap().database().clone();
    let identity = Arc::new(
        api::ReloadableAuthorizer::new(
            api::ApiKeys::parse("health-key=tenant-a|allow=metrics.read")
                .unwrap()
                .authorizer(),
        )
        .unwrap(),
    );
    let authorizer: SharedAuthorizer = identity.clone();
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = cert.pem();
    let key = key_pair.serialize_pem();
    let tls_config = TransportTlsConfig::from_json(
        br#"{"format":"cognivium.transport-tls.v1","generation":1,"mode":"server","certificateChainFile":"/run/server.pem","privateKeyFile":"/run/server.key"}"#,
        |_| true,
    ).unwrap();
    let tls = Arc::new(ReloadableTls::new(
        TransportSnapshot::build(
            &tls_config,
            TlsMaterial {
                certificate_chain_pem: cert.as_bytes(),
                private_key_pem: key.as_bytes(),
                client_ca_pem: None,
                client_crl_pem: None,
            },
            [0x55; 32],
        )
        .unwrap(),
    ));
    let readiness = Arc::new(AtomicBool::new(true));
    let security = api::RouterRuntimeSecurity {
        readiness: Some(readiness.clone()),
        transport: Some(tls.clone()),
        object_security: None,
    };
    let router = HotRouter::new(api::router_with_runtime_security(
        db,
        authorizer.clone(),
        2 * 1024 * 1024,
        security.clone(),
    ));
    assert_eq!(ready(&router).await, StatusCode::OK);
    tls.mark_unavailable();
    readiness.store(false, Ordering::Release);
    run_refresh(
        &service,
        &router,
        &authorizer,
        &readiness,
        &Arc::new(AtomicBool::new(false)),
        &ManagedReplicaTaskConfig {
            refresh_interval: Duration::from_millis(100),
            reclaim_interval: None,
            reclaim_max_generations: 1,
            max_body_bytes: 2 * 1024 * 1024,
            runtime_security: security,
        },
    )
    .await;
    assert!(
        readiness.load(Ordering::Acquire),
        "actual router replacement did not finish"
    );
    assert_eq!(ready(&router).await, StatusCode::SERVICE_UNAVAILABLE);
    assert!(tls.recover_same_snapshot(&[0x55; 32]));
    assert_eq!(ready(&router).await, StatusCode::OK);
    identity.mark_unavailable();
    assert_eq!(ready(&router).await, StatusCode::SERVICE_UNAVAILABLE);
    assert!(identity.recover_same_snapshot());
    assert_eq!(ready(&router).await, StatusCode::OK);
}
