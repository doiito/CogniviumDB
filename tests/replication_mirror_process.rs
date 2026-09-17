use std::collections::BTreeMap;
use std::fs;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::{LocalPackageStore, LocalReplicationConfig};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cogniviumdb::api::{ApiKeys, router};
use cogniviumdb::engine::{
    Database, DatabaseConfig, ReplicationExportEncoding, ReplicationExportRequest,
    ReplicationSourceEnableRequest,
};
use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};
use serde_json::Value;

fn persistent_directory() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::current_dir().expect("current directory"))
        .expect("persistent test directory")
}

fn observation(text: &str) -> ObservationInput {
    ObservationInput {
        subject: "entity:mirror-source".into(),
        predicate: "related".into(),
        object: TypedValue::Resource("entity:mirror-target".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:replication:mirror-process".into(),
            content_hash: "sha256:replication-mirror-process".into(),
            locator: "row:1".into(),
            trust: 0.99,
        },
        text: text.into(),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn export(database: &Database) -> cognivium_replication_api::ReplicationBatch {
    database
        .export_replication_package(
            ReplicationExportRequest {
                target_page_bytes: 16 * 1024,
                maximum_pages: 128,
                maximum_payload_bytes: 4 * 1024 * 1024,
                encoding: ReplicationExportEncoding::adaptive_lz4_fast(),
                ..ReplicationExportRequest::default()
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap()
}

fn run_mirror(source_url: &str, token: &std::path::Path, spool: &std::path::Path) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_cognivium-replication-mirror"))
        .args([
            "sync",
            "--source-url",
            source_url,
            "--token-file",
            token.to_str().unwrap(),
            "--spool",
            spool.to_str().unwrap(),
            "--bootstrap-head",
            "1",
            "--allow-insecure-loopback",
            "--capacity-emergency-reserve-bytes",
            "0",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "mirror failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn production_mirror_process_resumes_and_advances_a_real_http_source() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("mirror-seed");
    let database = Arc::new(Database::open(DatabaseConfig::new(source_root.path())).unwrap());
    database
        .ingest("tenant-a", "seed", observation("seed"))
        .unwrap();
    database.backup(&backup).unwrap();
    let source = database
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("mirror-process-lineage").unwrap(),
            source_id: SourceId::parse("mirror-process-source").unwrap(),
            term: 1,
        })
        .unwrap();
    assert_eq!(source.exported_head, 1);
    database
        .ingest(
            "tenant-a",
            "first",
            observation(&"first-mirror-page-".repeat(2_048)),
        )
        .unwrap();
    let first = export(&database);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = router(
        database.clone(),
        ApiKeys::parse("replica-secret=tenant-a|roles=replica").unwrap(),
        1024 * 1024,
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let spool = persistent_directory();
    let token_root = persistent_directory();
    let token = token_root.path().join("replication.token");
    fs::write(&token, b"replica-secret\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let source_url = format!("http://{address}");
    let initial = run_mirror(&source_url, &token, spool.path());
    assert_eq!(initial["receipt"]["start_head"], 1);
    assert_eq!(initial["receipt"]["mirrored_head"], first.last_commit_seq);
    assert_eq!(initial["receipt"]["packages"], 1);
    assert_eq!(initial["receipt"]["caught_up"], true);

    let repeated = run_mirror(&source_url, &token, spool.path());
    assert_eq!(repeated["receipt"]["packages"], 0);
    assert_eq!(repeated["receipt"]["start_head"], first.last_commit_seq);

    database
        .ingest(
            "tenant-a",
            "second",
            observation(&"second-mirror-page-".repeat(2_048)),
        )
        .unwrap();
    let second = export(&database);
    let advanced = run_mirror(&source_url, &token, spool.path());
    assert_eq!(advanced["receipt"]["start_head"], first.last_commit_seq);
    assert_eq!(advanced["receipt"]["mirrored_head"], second.last_commit_seq);
    assert_eq!(advanced["receipt"]["packages"], 1);

    let store = LocalPackageStore::open(
        spool.path(),
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        LocalReplicationConfig {
            capacity_emergency_reserve_bytes: 0,
            ..LocalReplicationConfig::default()
        },
    )
    .unwrap();
    assert_eq!(store.verify(&first.package_digest).unwrap(), first);
    assert_eq!(store.verify(&second.package_digest).unwrap(), second);
    server.abort();
}
