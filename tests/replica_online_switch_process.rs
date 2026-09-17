use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use cognivium_common::Deadline;
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::LocalPackageStore;
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cogniviumdb::engine::{
    Database, DatabaseAccessMode, DatabaseConfig, ReplicationExportEncoding,
};
use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};
use cogniviumdb::{
    ManagedReplicaInstallRequest, ManagedReplicaSeedRequest, ReplicationExportRequest,
    ReplicationSourceEnableRequest,
};

fn persistent_parent() -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
    fs::create_dir_all(&path).unwrap();
    path
}

fn observation(ordinal: u64) -> ObservationInput {
    let text = format!("online-replica-{ordinal}");
    ObservationInput {
        subject: format!("entity:{ordinal}"),
        predicate: "state".into(),
        object: TypedValue::String(text.clone()),
        valid_from: 0,
        valid_to: None,
        confidence: 1.0,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:online-replica:{ordinal}"),
            content_hash: cognivium_common::Digest::blake3(text.as_bytes()).value,
            locator: format!("record:{ordinal}"),
            trust: 1.0,
        },
        text,
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct LeaseProcess(Child);

impl LeaseProcess {
    fn start(database: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_cognivium-replica-generation-probe"))
            .args([
                "--directory",
                database.to_str().unwrap(),
                "--mode",
                "hold-lease",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        assert_eq!(ready.trim(), "ready");
        Self(child)
    }

    fn release(mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for LeaseProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn request(
    address: &str,
    method: &str,
    path: &str,
    key: &str,
    body: &str,
) -> Option<(u16, serde_json::Value)> {
    let socket = address.parse().ok()?;
    let mut stream = TcpStream::connect_timeout(&socket, Duration::from_millis(500)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .ok()?;
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer online-secret\r\nIdempotency-Key: {key}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut output = String::new();
    stream.read_to_string(&mut output).ok()?;
    let (head, body) = output.split_once("\r\n\r\n")?;
    let status = head.split_whitespace().nth(1)?.parse().ok()?;
    Some((status, serde_json::from_str(body).ok()?))
}

fn wait_for_head(address: &str, expected: u64) {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        if let Some((200, body)) = request(address, "GET", "/health/ready", "", "")
            && body["commit_seq"] == expected
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "server did not expose head {expected}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_for_absent(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while path.exists() {
        assert!(
            Instant::now() < deadline,
            "retired generation was not reclaimed: {}",
            path.display()
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn real_server_switches_online_after_concurrent_generation_install() {
    let temporary = tempfile::Builder::new()
        .prefix("replica-online-")
        .tempdir_in(persistent_parent())
        .unwrap();
    let source_path = temporary.path().join("source");
    let backup_path = temporary.path().join("backup");
    let replica_path = temporary.path().join("replica");
    let source = Database::open(DatabaseConfig::new(&source_path)).unwrap();
    source.ingest("tenant", "seed", observation(1)).unwrap();
    source.backup(&backup_path).unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup_path.clone(),
            lineage_id: LineageId::parse("online-process-lineage").unwrap(),
            source_id: SourceId::parse("online-process-source").unwrap(),
            term: 1,
        })
        .unwrap();
    source.ingest("tenant", "next", observation(2)).unwrap();
    source
        .export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();
    source.ingest("tenant", "third", observation(3)).unwrap();
    source
        .export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();

    let mut replica_config = DatabaseConfig::new(&replica_path);
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let seed = Database::initialize_managed_replica(
        replica_config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup_path,
            lineage_id: LineageId::parse("online-process-lineage").unwrap(),
            source_id: SourceId::parse("online-process-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let first_generation = replica_path.join("generations").join(seed.generation_name);
    let old_generation_pin = LeaseProcess::start(&first_generation.join("database"));

    let reserved = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reserved.local_addr().unwrap().to_string();
    drop(reserved);
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
            .args([
                "serve",
                "--data-dir",
                replica_path.to_str().unwrap(),
                "--listen",
                &address,
                "--api-keys",
                "online-secret=tenant",
                "--access-mode",
                "read-only-replica",
                "--managed-replica",
                "--replica-refresh-interval-ms",
                "2000",
                "--replica-reclaim-interval-ms",
                "1000",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    wait_for_head(&address, 1);

    let packages = LocalPackageStore::open(
        source_path.join("replication"),
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        replica_config.replication,
    )
    .unwrap();
    let installed = Database::install_managed_replica(
        replica_config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 2,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(installed.installed_head, 2);
    let installed = Database::install_managed_replica(
        replica_config,
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 3,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(installed.installed_head, 3);
    wait_for_head(&address, 3);
    assert!(server.0.try_wait().unwrap().is_none());
    assert!(
        first_generation.is_dir(),
        "an external database lease must pin the retired generation"
    );
    old_generation_pin.release();
    wait_for_absent(&first_generation);

    let body = r#"{"subject":"entity:blocked","predicate":"state","object":{"type":"string","value":"blocked"},"confidence":1.0,"evidence":{"artifact_uri":"urn:blocked","content_hash":"sha256:blocked","locator":"line:1","trust":1.0}}"#;
    let (status, error) = request(
        &address,
        "POST",
        "/v1/knowledge/external-observations",
        "blocked-write",
        body,
    )
    .unwrap();
    assert_eq!(status, 409);
    assert_eq!(error["code"], "READ_ONLY_REPLICA");
}
