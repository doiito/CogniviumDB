use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(feature = "fault-injection")]
use std::io::{BufRead, BufReader};

use cognivium_common::Deadline;
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::LocalPackageStore;
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cogniviumdb::engine::{
    Database, DatabaseAccessMode, DatabaseConfig, ReplicationExportEncoding,
};
use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};
use cogniviumdb::{
    GenerationIntegrityPolicy, IntegrityAlgorithmKey, ManagedReplicaInstallRequest,
    ManagedReplicaSeedRequest, ReplicationExportRequest, ReplicationGenerationFormat,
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

fn start_scrub_server(
    replica: &Path,
    address: &str,
    scrub_interval_millis: u64,
    refresh_interval_millis: u64,
) -> Server {
    Server(
        Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
            .args([
                "serve",
                "--data-dir",
                replica.to_str().unwrap(),
                "--listen",
                address,
                "--api-keys",
                "online-secret=tenant",
                "--access-mode",
                "read-only-replica",
                "--managed-replica",
                "--generation-format",
                "merkle-v1",
                "--generation-merkle-leaf-bytes",
                "65536",
                "--generation-merkle-minimum-payload-bytes",
                "1",
                "--replica-scrub",
                "--replica-scrub-payload-bytes",
                "65536",
                "--replica-scrub-leaves",
                "1",
                "--replica-scrub-deadline-ms",
                "5000",
                "--replica-scrub-interval-ms",
                &scrub_interval_millis.to_string(),
                "--replica-scrub-failure-backoff-ms",
                "1000",
                "--replica-refresh-interval-ms",
                &refresh_interval_millis.to_string(),
                "--replica-reclaim-interval-ms",
                "0",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    )
}

#[cfg(feature = "fault-injection")]
struct LeaseProcess(Child);

#[cfg(feature = "fault-injection")]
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

#[cfg(feature = "fault-injection")]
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
    wait_for_head_with_timeout(address, expected, Duration::from_secs(45));
}

fn wait_for_head_with_timeout(address: &str, expected: u64, timeout: Duration) {
    let deadline = Instant::now() + timeout;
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

#[cfg(feature = "fault-injection")]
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

fn cursor_path(replica: &Path) -> PathBuf {
    replica.join("maintenance/scrub/SCRUB-CURSOR.json")
}

fn read_cursor(replica: &Path) -> Option<serde_json::Value> {
    serde_json::from_slice(&fs::read(cursor_path(replica)).ok()?).ok()
}

fn wait_for_cursor<F>(replica: &Path, description: &str, predicate: F) -> serde_json::Value
where
    F: Fn(&serde_json::Value) -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(cursor) = read_cursor(replica)
            && predicate(&cursor)
        {
            return cursor;
        }
        assert!(
            Instant::now() < deadline,
            "scrub cursor did not reach {description}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn cursor_revision(cursor: &serde_json::Value) -> u64 {
    cursor["revision"].as_u64().unwrap()
}

fn wait_for_ready_status(address: &str, expected: u16) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if request(address, "GET", "/health/ready", "", "")
            .is_some_and(|(status, _)| status == expected)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "server did not expose readiness status {expected}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn corrupt_cursor_file(generation: &Path, cursor: &serde_json::Value) {
    let relative = cursor["relative_path"].as_str().unwrap();
    let next_leaf = cursor["next_leaf"].as_u64().unwrap();
    let leaf_bytes = cursor["file_mode"]["leaf_bytes"].as_u64().unwrap();
    let offset = next_leaf.checked_mul(leaf_bytes).unwrap();
    let path = generation.join(relative);
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut byte = [0_u8; 1];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0x5a;
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
}

#[test]
#[cfg(feature = "fault-injection")]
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

#[test]
fn real_server_scrub_resumes_detects_damage_and_recovers_on_verified_refresh() {
    let temporary = tempfile::Builder::new()
        .prefix("replica-scrub-online-")
        .tempdir_in(persistent_parent())
        .unwrap();
    let source_path = temporary.path().join("source");
    let backup_path = temporary.path().join("backup");
    let replica_path = temporary.path().join("replica");

    let source = Database::open(DatabaseConfig::new(&source_path)).unwrap();
    let mut large = observation(10);
    let large_text = "persistent-merkle-payload-".repeat(16 * 1024);
    large.object = TypedValue::String(large_text.clone());
    large.text = large_text.clone();
    large.evidence.content_hash = cognivium_common::Digest::blake3(large_text.as_bytes()).value;
    source.ingest("tenant", "seed-large", large).unwrap();
    source.backup(&backup_path).unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup_path.clone(),
            lineage_id: LineageId::parse("scrub-process-lineage").unwrap(),
            source_id: SourceId::parse("scrub-process-source").unwrap(),
            term: 1,
        })
        .unwrap();
    source.ingest("tenant", "next", observation(11)).unwrap();
    source
        .export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 128,
                maximum_payload_bytes: 4 * 1024 * 1024,
                encoding: ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();

    let mut replica_config = DatabaseConfig::new(&replica_path);
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    replica_config.replication_generation.format = ReplicationGenerationFormat::V2(
        GenerationIntegrityPolicy::merkle_v1(
            IntegrityAlgorithmKey::blake3_binary_v1(),
            64 * 1024,
            Vec::new(),
            1,
            64 * 1024 * 1024,
        )
        .unwrap(),
    );
    let seed = Database::initialize_managed_replica(
        replica_config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup_path,
            lineage_id: LineageId::parse("scrub-process-lineage").unwrap(),
            source_id: SourceId::parse("scrub-process-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let first_generation = replica_path.join("generations").join(seed.generation_name);

    let reserved = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reserved.local_addr().unwrap().to_string();
    drop(reserved);

    let server = start_scrub_server(&replica_path, &address, 1_000, 300_000);
    wait_for_head(&address, 1);
    let before_restart = wait_for_cursor(&replica_path, "revision three", |cursor| {
        cursor_revision(cursor) >= 3
    });
    let before_restart_revision = cursor_revision(&before_restart);
    drop(server);

    let server = start_scrub_server(&replica_path, &address, 1_000, 300_000);
    wait_for_head(&address, 1);
    let resumed = wait_for_cursor(&replica_path, "post-restart progress", |cursor| {
        cursor_revision(cursor) > before_restart_revision
    });
    assert!(cursor_revision(&resumed) > before_restart_revision);
    let _ = wait_for_cursor(&replica_path, "unverified Merkle leaf", |cursor| {
        let mode = &cursor["file_mode"];
        mode["mode"] == "merkle"
            && mode["leaf_count"]
                .as_u64()
                .is_some_and(|count| count > cursor["next_leaf"].as_u64().unwrap_or(count))
    });
    drop(server);

    // Refresh is deliberately later than the bounded startup, installation,
    // scrub interval and scrub batch deadlines. Re-reading the live cursor
    // after installation avoids corrupting a leaf already covered while the
    // successor was built.
    let mut server = start_scrub_server(&replica_path, &address, 10_000, 120_000);
    wait_for_head(&address, 1);
    let packages = LocalPackageStore::open(
        source_path.join("replication"),
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        replica_config.replication,
    )
    .unwrap();
    let installed = Database::install_managed_replica(
        replica_config,
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 2,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(installed.installed_head, 2);

    let vulnerable = wait_for_cursor(&replica_path, "current unverified Merkle leaf", |cursor| {
        let mode = &cursor["file_mode"];
        mode["mode"] == "merkle"
            && mode["leaf_count"]
                .as_u64()
                .is_some_and(|count| count > cursor["next_leaf"].as_u64().unwrap_or(count))
    });
    corrupt_cursor_file(&first_generation, &vulnerable);
    wait_for_ready_status(&address, 503);

    wait_for_head_with_timeout(&address, 2, Duration::from_secs(150));
    let installed_digest = serde_json::to_value(&installed.generation_digest).unwrap();
    wait_for_cursor(&replica_path, "new generation binding", |cursor| {
        cursor["generation_digest"] == installed_digest
    });
    assert!(server.0.try_wait().unwrap().is_none());
}
