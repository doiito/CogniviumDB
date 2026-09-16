use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::Response;
use cognivium_common::Deadline;
use cognivium_replication_api::{LineageId, PackageWriter, SourceId};
use cognivium_replication_http::{
    ReplicationHttpClient, ReplicationHttpConfig, ReplicationMirrorError,
};
use cognivium_replication_local::{LocalPackageStore, LocalReplicationConfig};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cogniviumdb::api::{ApiKeys, router};
use cogniviumdb::engine::{
    Database, DatabaseConfig, ReplicationExportEncoding, ReplicationExportRequest,
    ReplicationSourceEnableRequest,
};
use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};

fn persistent_directory() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::current_dir().expect("current directory"))
        .expect("persistent test directory")
}

fn observation(text: &str) -> ObservationInput {
    ObservationInput {
        subject: "entity:source".into(),
        predicate: "related".into(),
        object: TypedValue::Resource("entity:target".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:replication:e2e".into(),
            content_hash: "sha256:replication-e2e".into(),
            locator: "row:1".into(),
            trust: 0.99,
        },
        text: text.into(),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

async fn inject_replication_page_failures(
    State(attempt): State<Arc<AtomicUsize>>,
    request: Request,
    next: Next,
) -> Response {
    if !request.uri().path().ends_with("/pages/1") {
        return next.run(request).await;
    }
    match attempt.fetch_add(1, Ordering::SeqCst) {
        0 => Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"code":"SOURCE_BUSY","retryable":true,"trace_id":"injected-503"}"#,
            ))
            .unwrap(),
        1 => {
            let response = next.run(request).await;
            let (parts, _) = response.into_parts();
            Response::from_parts(parts, Body::from(vec![0_u8]))
        }
        2 => Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"code":"REPLICATION_PACKAGE_MISSING","retryable":false,"trace_id":"injected-404"}"#,
            ))
            .unwrap(),
        _ => next.run(request).await,
    }
}

#[tokio::test]
async fn production_server_and_strict_client_transfer_exact_package() {
    let root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("replication-http-e2e-seed");
    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
    database
        .ingest("tenant-a", "seed", observation("seed"))
        .unwrap();
    database.backup(&backup).unwrap();
    let source = database
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("e2e-lineage").unwrap(),
            source_id: SourceId::parse("e2e-source").unwrap(),
            term: 1,
        })
        .unwrap();
    database
        .ingest(
            "tenant-a",
            "next",
            observation(&"compressible-replication-page-".repeat(2_048)),
        )
        .unwrap();
    database
        .ingest(
            "tenant-a",
            "next-2",
            observation(&"second-compressible-replication-page-".repeat(2_048)),
        )
        .unwrap();
    database
        .ingest(
            "tenant-a",
            "next-3",
            observation(&"third-compressible-replication-page-".repeat(2_048)),
        )
        .unwrap();
    let export = ReplicationExportRequest {
        target_page_bytes: 16 * 1024,
        maximum_pages: 128,
        maximum_payload_bytes: 4 * 1024 * 1024,
        encoding: ReplicationExportEncoding::adaptive_lz4_fast(),
        ..ReplicationExportRequest::default()
    };
    let expected = database
        .export_replication_package(export, Deadline::after(Duration::from_secs(30)))
        .unwrap()
        .unwrap();
    let payload = std::fs::read(
        root.path()
            .join("replication/packages")
            .join(format!("p-{}", expected.package_digest.value))
            .join("PAYLOAD.bin"),
    )
    .unwrap();

    let page_attempt = Arc::new(AtomicUsize::new(0));
    let app = router(
        Arc::new(database),
        ApiKeys::parse("replica-secret=tenant-a|roles=replica").unwrap(),
        1024 * 1024,
    )
    .layer(axum::middleware::from_fn_with_state(
        page_attempt.clone(),
        inject_replication_page_failures,
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let config = ReplicationHttpConfig::builder(format!("http://{address}"), "replica-secret")
        .allow_insecure_loopback(true)
        .request_timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let client = ReplicationHttpClient::new(config).unwrap();
    let replica_root = persistent_directory();
    let replica_store = LocalPackageStore::open(
        replica_root.path(),
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        LocalReplicationConfig {
            capacity_emergency_reserve_bytes: 0,
            ..LocalReplicationConfig::default()
        },
    )
    .unwrap();
    assert!(expected.pages.len() >= 2);
    let first_page = &expected.pages[0];
    let first_start = first_page.encoded_offset as usize;
    let first_end = first_start + first_page.encoded_bytes as usize;
    let mut interrupted = replica_store.begin_resumable(&expected).unwrap();
    interrupted
        .write_page(first_page, &payload[first_start..first_end])
        .unwrap();
    drop(interrupted);

    let status = client.source_status().await.unwrap();
    assert_eq!(status.exported_head, expected.last_commit_seq);
    for injected in 0..3 {
        let error = client
            .mirror_next(&replica_store, source.exported_head)
            .await
            .unwrap_err();
        match (injected, &error) {
            (0, ReplicationMirrorError::Http(error)) => assert!(error.retryable()),
            (1, ReplicationMirrorError::Http(error)) => assert!(error.retryable()),
            (2, ReplicationMirrorError::Http(error)) => assert!(!error.retryable()),
            _ => panic!("unexpected injected failure {injected}: {error:?}"),
        }
        let resumed = replica_store.begin_resumable(&expected).unwrap();
        assert_eq!(resumed.verified_pages(), 1);
        drop(resumed);
    }
    let transferred = client
        .mirror_next(&replica_store, source.exported_head)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(transferred, expected);
    assert_eq!(
        replica_store.verify(&expected.package_digest).unwrap(),
        expected
    );
    let installed_payload = std::fs::read(
        replica_root
            .path()
            .join("packages")
            .join(format!("p-{}", expected.package_digest.value))
            .join("PAYLOAD.bin"),
    )
    .unwrap();
    assert_eq!(installed_payload, payload);
    assert!(
        client
            .mirror_next(&replica_store, expected.last_commit_seq)
            .await
            .unwrap()
            .is_none()
    );
    server.abort();
}
