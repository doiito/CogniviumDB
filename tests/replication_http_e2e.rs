use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_http::{ReplicationHttpClient, ReplicationHttpConfig};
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

    let app = router(
        Arc::new(database),
        ApiKeys::parse("replica-secret=tenant-a|roles=replica").unwrap(),
        1024 * 1024,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let config = ReplicationHttpConfig::builder(format!("http://{address}"), "replica-secret")
        .allow_insecure_loopback(true)
        .build()
        .unwrap();
    let client = ReplicationHttpClient::new(config).unwrap();

    let status = client.source_status().await.unwrap();
    assert_eq!(status.exported_head, expected.last_commit_seq);
    let transferred = client
        .next_batch(source.exported_head)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(transferred, expected);
    for page in &expected.pages {
        let encoded = client.page(&transferred, page.ordinal).await.unwrap();
        assert_eq!(encoded.descriptor, *page);
        let start = page.encoded_offset as usize;
        let end = start + page.encoded_bytes as usize;
        assert_eq!(encoded.bytes, payload[start..end]);
    }
    assert!(
        client
            .next_batch(expected.last_commit_seq)
            .await
            .unwrap()
            .is_none()
    );
    server.abort();
}
