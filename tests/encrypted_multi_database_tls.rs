#![cfg(unix)]

#[path = "support/encrypted_kms.rs"]
mod encrypted_kms;
#[allow(dead_code, unused_imports)]
#[path = "inbound_tls_support/mod.rs"]
mod inbound_tls_support;

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::Read as _;
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use encrypted_kms::{FakeKms, KEY_ARN};
use inbound_tls_support::{CertificateFixture, RequestResult, build_client, write_private};
use reqwest::{Client, StatusCode};
use rustix::process::{Pid, Signal, kill_process};
use serde_json::{Value, json};

const ALPHA_TOKEN: &str = "multi-tls-alpha-credential";
const BETA_TOKEN: &str = "multi-tls-beta-credential";
const ALPHA_MARKER: &str = "multi-tls-alpha-private-marker";
const BETA_MARKER: &str = "multi-tls-beta-private-marker";
const SHARED_MEMORY_ID: &str = "shared-memory-transport-isolation";
const AGENT_ID: &str = "multi-tls-agent";
const PROTOCOL_VERSION: &str = "1";
const ALPHA_DATABASE_ID: &str = "81000000-0000-4000-8000-000000000001";
const ALPHA_SECURITY_DOMAIN: &str = "82000000-0000-4000-8000-000000000001";
const BETA_DATABASE_ID: &str = "81000000-0000-4000-8000-000000000002";
const BETA_SECURITY_DOMAIN: &str = "82000000-0000-4000-8000-000000000002";

struct Daemon {
    child: Option<Child>,
    log: PathBuf,
}

impl Daemon {
    fn start(root: &Path, catalog: &Path, kms: &FakeKms, log_name: &str) -> Self {
        assert!(!log_name.is_empty() && !log_name.contains('/'));
        let log = root.join(log_name);
        let output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&log)
            .expect("create private daemon log");
        let mut command = Command::new(daemon_binary());
        command
            .env_clear()
            .env("AWS_ACCESS_KEY_ID", "multi-tls-test-access")
            .env("AWS_SECRET_ACCESS_KEY", "multi-tls-test-secret")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_ENDPOINT_URL", format!("http://{}", kms.address))
            .env("ORT_DISABLE_TELEMETRY", "1")
            .env("RUST_LOG", "info")
            .args(["serve-encrypted-multi", "--catalog-file"])
            .arg(catalog)
            .args([
                "--aggregate-retained-memory-hard-bytes",
                "8589934592",
                "--authorization-reload-interval-ms",
                "250",
                "--tls-reload-interval-ms",
                "250",
                "--encrypted-maintenance-interval-ms",
                "300000",
                "--storage-reencryption-enabled",
                "true",
            ])
            .stdin(Stdio::null())
            .stdout(output.try_clone().expect("clone daemon log"))
            .stderr(output);
        for name in ["LD_LIBRARY_PATH", "PATH"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        let child = command
            .spawn()
            .expect("start encrypted multi-database daemon");
        Self {
            child: Some(child),
            log,
        }
    }

    fn assert_running(&mut self) {
        let child = self.child.as_mut().expect("daemon has not been stopped");
        assert!(
            child.try_wait().expect("inspect daemon").is_none(),
            "daemon exited early: {}",
            self.log_text()
        );
    }

    fn stop(&mut self) {
        let child = self.child.as_mut().expect("daemon has not been stopped");
        kill_process(Pid::from_child(child), Signal::TERM).expect("signal daemon");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = child.try_wait().expect("wait for daemon") {
                assert!(status.success(), "daemon failed: {}", self.log_text());
                self.child.take();
                return;
            }
            assert!(
                Instant::now() < deadline,
                "daemon shutdown timed out: {}",
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn wait_for_failure(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let status = self
                .child
                .as_mut()
                .expect("daemon has not been stopped")
                .try_wait()
                .expect("wait for rejected daemon");
            if let Some(status) = status {
                assert!(
                    !status.success(),
                    "invalid TLS catalog unexpectedly started"
                );
                self.child.take();
                return;
            }
            assert!(
                Instant::now() < deadline,
                "invalid TLS catalog did not fail: {}",
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn log_text(&self) -> String {
        let mut output = Vec::new();
        let _ = File::open(&self.log)
            .and_then(|file| file.take(4 * 1024 * 1024).read_to_end(&mut output));
        String::from_utf8_lossy(&output).into_owned()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_encrypted_multi_database_transport_isolation_rotation_and_restart() {
    let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let parent = repository.join("target/encrypted-multi-database-tls");
    fs::create_dir_all(&parent).expect("create persistent test parent");
    let root = tempfile::tempdir_in(parent).expect("create persistent test root");
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).expect("protect test root");
    let config_root = root.path().join("config");
    let data_root = root.path().join("databases");
    let alpha_tls_root = config_root.join("alpha-tls");
    let beta_tls_root = config_root.join("beta-tls");
    for directory in [&config_root, &data_root, &alpha_tls_root, &beta_tls_root] {
        fs::create_dir(directory).expect("create private test directory");
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
            .expect("protect private test directory");
    }

    let alpha_generation_one = CertificateFixture::new();
    let beta_generation_one = CertificateFixture::new();
    alpha_generation_one.write_to(&alpha_tls_root);
    beta_generation_one.write_to(&beta_tls_root);
    let alpha_tls_configuration = config_root.join("alpha-transport-tls.json");
    let beta_tls_configuration = config_root.join("beta-transport-tls.json");
    let alpha_configuration_one = tls_configuration(&alpha_tls_root, 1);
    let beta_configuration_one = tls_configuration(&beta_tls_root, 1);
    write_private(&alpha_tls_configuration, &alpha_configuration_one);
    write_private(&beta_tls_configuration, &beta_configuration_one);

    let alpha_profile = config_root.join("alpha-encryption.json");
    let beta_profile = config_root.join("beta-encryption.json");
    write_profile(&alpha_profile, ALPHA_DATABASE_ID, ALPHA_SECURITY_DOMAIN);
    write_profile(&beta_profile, BETA_DATABASE_ID, BETA_SECURITY_DOMAIN);
    let alpha_authorization = config_root.join("alpha-authorization.txt");
    let beta_authorization = config_root.join("beta-authorization.txt");
    write_private(
        &alpha_authorization,
        format!(
            "{ALPHA_TOKEN}=tenant-a|subject=agent-a|allow=memory.read+memory.write+metrics.read,{BETA_TOKEN}=tenant-a|subject=agent-b|allow=memory.read+memory.write+metrics.read"
        )
        .as_bytes(),
    );
    write_private(
        &beta_authorization,
        format!(
            "{BETA_TOKEN}=tenant-a|subject=agent-a|allow=memory.read+memory.write+metrics.read,{ALPHA_TOKEN}=tenant-a|subject=agent-b|allow=memory.read+memory.write+metrics.read"
        )
        .as_bytes(),
    );

    let alpha_reservation = TcpListener::bind("127.0.0.1:0").expect("reserve alpha listener");
    let beta_reservation = TcpListener::bind("127.0.0.1:0").expect("reserve beta listener");
    let alpha_address = alpha_reservation.local_addr().expect("alpha address");
    let beta_address = beta_reservation.local_addr().expect("beta address");
    assert_ne!(alpha_address, beta_address);
    let catalog = config_root.join("catalog.json");
    write_private(
        &catalog,
        &serde_json::to_vec_pretty(&json!({
            "format_version": 2,
            "databases": [
                {
                    "name": "alpha",
                    "listen": alpha_address,
                    "data_dir": data_root.join("alpha"),
                    "encryption_profile_file": alpha_profile,
                    "transport_tls_config_file": alpha_tls_configuration,
                    "authorization": {
                        "kind": "api-keys-file",
                        "file": alpha_authorization
                    }
                },
                {
                    "name": "beta",
                    "listen": beta_address,
                    "data_dir": data_root.join("beta"),
                    "encryption_profile_file": beta_profile,
                    "transport_tls_config_file": beta_tls_configuration,
                    "authorization": {
                        "kind": "api-keys-file",
                        "file": beta_authorization
                    }
                }
            ]
        }))
        .expect("serialize catalog"),
    );
    drop((alpha_reservation, beta_reservation));

    let kms = FakeKms::start();
    write_private(&beta_tls_configuration, b"{");
    let mut invalid = Daemon::start(root.path(), &catalog, &kms, "invalid-preflight.log");
    invalid.wait_for_failure();
    assert_eq!(kms.generates.load(Ordering::SeqCst), 0);
    assert_eq!(kms.decrypts.load(Ordering::SeqCst), 0);
    assert!(
        fs::read_dir(&data_root)
            .expect("read untouched database root")
            .next()
            .is_none(),
        "initial TLS failure created a database side effect"
    );
    let alpha_rebound =
        TcpListener::bind(alpha_address).expect("invalid TLS preflight did not bind alpha");
    let beta_rebound =
        TcpListener::bind(beta_address).expect("invalid TLS preflight did not bind beta");
    drop((alpha_rebound, beta_rebound));
    write_private(&beta_tls_configuration, &beta_configuration_one);

    let mut daemon = Daemon::start(root.path(), &catalog, &kms, "fresh.log");
    let alpha_client = build_client(
        alpha_generation_one.root_pem(),
        Some(alpha_generation_one.allowed_identity_pem()),
        None,
    );
    let beta_client = build_client(
        beta_generation_one.root_pem(),
        Some(beta_generation_one.allowed_identity_pem()),
        None,
    );
    let alpha_initial = wait_for_generation(
        &mut daemon,
        &alpha_client,
        alpha_address,
        ALPHA_TOKEN,
        1,
        Duration::from_secs(60),
    )
    .await;
    let beta_initial = wait_for_generation(
        &mut daemon,
        &beta_client,
        beta_address,
        BETA_TOKEN,
        1,
        Duration::from_secs(60),
    )
    .await;
    assert_eq!(
        alpha_initial.body["transport"]["configurationAvailable"],
        true
    );
    assert_eq!(
        beta_initial.body["transport"]["configurationAvailable"],
        true
    );

    let alpha_identity_at_beta = build_client(
        beta_generation_one.root_pem(),
        Some(alpha_generation_one.allowed_identity_pem()),
        None,
    );
    let beta_identity_at_alpha = build_client(
        alpha_generation_one.root_pem(),
        Some(beta_generation_one.allowed_identity_pem()),
        None,
    );
    assert_transport_failure(&alpha_identity_at_beta, beta_address, BETA_TOKEN).await;
    assert_transport_failure(&beta_identity_at_alpha, alpha_address, ALPHA_TOKEN).await;
    assert_eq!(
        metrics(&alpha_client, alpha_address, BETA_TOKEN)
            .await
            .status,
        403
    );
    assert_eq!(
        metrics(&beta_client, beta_address, ALPHA_TOKEN)
            .await
            .status,
        403
    );

    write_marker(
        &alpha_client,
        alpha_address,
        ALPHA_TOKEN,
        SHARED_MEMORY_ID,
        ALPHA_MARKER,
    )
    .await;
    write_marker(
        &beta_client,
        beta_address,
        BETA_TOKEN,
        SHARED_MEMORY_ID,
        BETA_MARKER,
    )
    .await;
    assert_marker(
        &alpha_client,
        alpha_address,
        ALPHA_TOKEN,
        SHARED_MEMORY_ID,
        ALPHA_MARKER,
    )
    .await;
    assert_marker(
        &beta_client,
        beta_address,
        BETA_TOKEN,
        SHARED_MEMORY_ID,
        BETA_MARKER,
    )
    .await;

    write_private(&alpha_tls_configuration, b"{");
    wait_for_unavailable(
        &mut daemon,
        &alpha_client,
        alpha_address,
        ALPHA_TOKEN,
        Duration::from_secs(10),
    )
    .await;
    let beta_during_failure = wait_for_generation(
        &mut daemon,
        &beta_client,
        beta_address,
        BETA_TOKEN,
        1,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(
        beta_during_failure.body["transport"]["configurationReloadFailures"],
        0
    );
    write_marker(
        &beta_client,
        beta_address,
        BETA_TOKEN,
        "beta-live-during-alpha-failure",
        BETA_MARKER,
    )
    .await;

    write_private(&alpha_tls_configuration, &alpha_configuration_one);
    wait_for_generation(
        &mut daemon,
        &alpha_client,
        alpha_address,
        ALPHA_TOKEN,
        1,
        Duration::from_secs(10),
    )
    .await;

    let beta_before_rotation = metrics(&beta_client, beta_address, BETA_TOKEN).await;
    assert_eq!(beta_before_rotation.status, 200);
    let beta_head_before_rotation = beta_before_rotation.body["wal_head"].clone();
    let alpha_generation_two = CertificateFixture::new();
    alpha_generation_two.write_to(&alpha_tls_root);
    write_private(
        &alpha_tls_configuration,
        &tls_configuration(&alpha_tls_root, 2),
    );
    let alpha_client_two = build_client(
        alpha_generation_two.root_pem(),
        Some(alpha_generation_two.allowed_identity_pem()),
        None,
    );
    wait_for_generation(
        &mut daemon,
        &alpha_client_two,
        alpha_address,
        ALPHA_TOKEN,
        2,
        Duration::from_secs(10),
    )
    .await;
    let old_alpha_identity_at_generation_two = build_client(
        alpha_generation_two.root_pem(),
        Some(alpha_generation_one.allowed_identity_pem()),
        None,
    );
    assert_transport_failure(
        &old_alpha_identity_at_generation_two,
        alpha_address,
        ALPHA_TOKEN,
    )
    .await;
    let fresh_beta_client = build_client(
        beta_generation_one.root_pem(),
        Some(beta_generation_one.allowed_identity_pem()),
        None,
    );
    let beta_after_rotation = wait_for_generation(
        &mut daemon,
        &fresh_beta_client,
        beta_address,
        BETA_TOKEN,
        1,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(
        beta_after_rotation.body["wal_head"],
        beta_head_before_rotation
    );
    assert_marker(
        &alpha_client_two,
        alpha_address,
        ALPHA_TOKEN,
        SHARED_MEMORY_ID,
        ALPHA_MARKER,
    )
    .await;
    assert_marker(
        &fresh_beta_client,
        beta_address,
        BETA_TOKEN,
        SHARED_MEMORY_ID,
        BETA_MARKER,
    )
    .await;

    daemon.stop();
    let mut restarted = Daemon::start(root.path(), &catalog, &kms, "restart.log");
    let alpha_after_restart = build_client(
        alpha_generation_two.root_pem(),
        Some(alpha_generation_two.allowed_identity_pem()),
        None,
    );
    let beta_after_restart = build_client(
        beta_generation_one.root_pem(),
        Some(beta_generation_one.allowed_identity_pem()),
        None,
    );
    wait_for_generation(
        &mut restarted,
        &alpha_after_restart,
        alpha_address,
        ALPHA_TOKEN,
        2,
        Duration::from_secs(60),
    )
    .await;
    wait_for_generation(
        &mut restarted,
        &beta_after_restart,
        beta_address,
        BETA_TOKEN,
        1,
        Duration::from_secs(60),
    )
    .await;
    assert_marker(
        &alpha_after_restart,
        alpha_address,
        ALPHA_TOKEN,
        SHARED_MEMORY_ID,
        ALPHA_MARKER,
    )
    .await;
    assert_marker(
        &beta_after_restart,
        beta_address,
        BETA_TOKEN,
        SHARED_MEMORY_ID,
        BETA_MARKER,
    )
    .await;
    restarted.stop();

    for log in [invalid.log_text(), daemon.log_text(), restarted.log_text()] {
        for private in [
            ALPHA_TOKEN,
            BETA_TOKEN,
            ALPHA_MARKER,
            BETA_MARKER,
            ALPHA_DATABASE_ID,
            ALPHA_SECURITY_DOMAIN,
            BETA_DATABASE_ID,
            BETA_SECURITY_DOMAIN,
            KEY_ARN,
            "spiffe://example.org/agents/reader",
            alpha_tls_configuration.to_str().expect("UTF-8 alpha path"),
            beta_tls_configuration.to_str().expect("UTF-8 beta path"),
            root.path().to_str().expect("UTF-8 test root"),
        ] {
            assert!(!log.contains(private), "daemon log leaked private input");
        }
    }
    for log in [daemon.log_text(), restarted.log_text()] {
        assert!(log.contains(r#""maintenance_enabled":true"#));
        assert!(log.contains(r#""storage_reencryption_enabled":true"#));
    }
    assert_tree_omits(&data_root, ALPHA_MARKER.as_bytes());
    assert_tree_omits(&data_root, BETA_MARKER.as_bytes());
    assert!(kms.generates.load(Ordering::SeqCst) >= 2);
    assert!(kms.decrypts.load(Ordering::SeqCst) >= 2);
}

fn tls_configuration(root: &Path, generation: u64) -> Vec<u8> {
    serde_json::to_vec_pretty(&json!({
        "format": "cognivium.transport-tls.v1",
        "generation": generation,
        "mode": "mutual-spiffe",
        "certificateChainFile": root.join("server.pem"),
        "privateKeyFile": root.join("server.key"),
        "clientCaFile": root.join("client-ca.pem"),
        "trustDomains": ["example.org"],
        "bindings": [{
            "identity": "spiffe://example.org/agents/reader",
            "tenants": ["tenant-a"],
            "subjects": ["agent-a"],
            "actions": ["memory.read", "memory.write", "metrics.read"]
        }],
        "connections": {
            "maximumConcurrent": 32,
            "maximumPerIp": 16
        },
        "handshake": {
            "timeoutMillis": 1000,
            "maximumConcurrent": 8,
            "acceptedQueue": 8
        }
    }))
    .expect("serialize transport TLS configuration")
}

fn write_profile(path: &Path, database_id: &str, security_domain: &str) {
    write_private(
        path,
        &serde_json::to_vec_pretty(&json!({
            "format_version": 1,
            "database_id": database_id,
            "security_domain": security_domain,
            "aws_region": "us-east-1",
            "active_key_arn": KEY_ARN,
            "historical_key_arns": [],
            "kms_timeout_millis": 5000
        }))
        .expect("serialize encryption profile"),
    );
}

async fn metrics(client: &Client, address: SocketAddr, token: &str) -> RequestResult {
    match client
        .get(format!("https://localhost:{}/metrics", address.port()))
        .bearer_auth(token)
        .header("x-cognivium-protocol-version", PROTOCOL_VERSION)
        .send()
        .await
    {
        Ok(response) => {
            let status = response.status().as_u16();
            let body = response.json().await.unwrap_or(Value::Null);
            RequestResult { status, body }
        }
        Err(_) => RequestResult::transport_failure(),
    }
}

async fn wait_for_generation(
    daemon: &mut Daemon,
    client: &Client,
    address: SocketAddr,
    token: &str,
    generation: u64,
    timeout: Duration,
) -> RequestResult {
    let deadline = Instant::now() + timeout;
    loop {
        daemon.assert_running();
        let result = metrics(client, address, token).await;
        if result.status == 200
            && result.body["transport"]["configurationGeneration"] == generation
            && result.body["transport"]["configurationAvailable"] == true
        {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "TLS generation {generation} did not become ready; status={}; log={}",
            result.status,
            daemon.log_text()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_unavailable(
    daemon: &mut Daemon,
    client: &Client,
    address: SocketAddr,
    token: &str,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    loop {
        daemon.assert_running();
        let result = metrics(client, address, token).await;
        if matches!(result.status, 0 | 503) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "TLS entry did not fail closed; status={}; log={}",
            result.status,
            daemon.log_text()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_transport_failure(client: &Client, address: SocketAddr, token: &str) {
    assert_eq!(
        metrics(client, address, token).await.status,
        0,
        "foreign mTLS identity unexpectedly reached HTTP"
    );
}

async fn write_marker(
    client: &Client,
    address: SocketAddr,
    token: &str,
    memory_id: &str,
    marker: &str,
) {
    let response = client
        .post(format!("https://localhost:{}/v1/memories", address.port()))
        .bearer_auth(token)
        .header("x-cognivium-protocol-version", PROTOCOL_VERSION)
        .header("idempotency-key", format!("write-{memory_id}"))
        .json(&json!({
            "id": memory_id,
            "kind": "episodic",
            "agent_id": AGENT_ID,
            "content": {"marker": marker},
            "text": marker,
            "source_digest": format!("sha256:{memory_id}")
        }))
        .send()
        .await
        .expect("send encrypted memory write");
    assert_eq!(response.status(), StatusCode::CREATED);
}

async fn assert_marker(
    client: &Client,
    address: SocketAddr,
    token: &str,
    memory_id: &str,
    marker: &str,
) {
    let response = client
        .get(format!(
            "https://localhost:{}/v1/memories?agent_id={AGENT_ID}",
            address.port()
        ))
        .bearer_auth(token)
        .header("x-cognivium-protocol-version", PROTOCOL_VERSION)
        .send()
        .await
        .expect("send encrypted memory read");
    assert_eq!(response.status(), StatusCode::OK);
    let records: Value = response.json().await.expect("decode memory records");
    let record = records
        .as_array()
        .expect("memory list array")
        .iter()
        .find(|record| record["id"] == memory_id)
        .expect("database-specific memory record");
    assert_eq!(record["content"]["marker"], marker);
}

fn assert_tree_omits(root: &Path, needle: &[u8]) {
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).expect("read encrypted database tree") {
            let path = entry.expect("read database entry").path();
            let metadata = fs::symlink_metadata(&path).expect("inspect database entry");
            if metadata.file_type().is_dir() {
                pending.push(path);
            } else if metadata.file_type().is_file() {
                let bytes = fs::read(&path).expect("read encrypted database file");
                assert!(
                    !bytes.windows(needle.len()).any(|window| window == needle),
                    "database tree contained a plaintext marker"
                );
            }
        }
    }
}

fn daemon_binary() -> OsString {
    match std::env::var_os("COGNIVIUMD_BIN") {
        Some(path) => {
            let path = PathBuf::from(path);
            assert!(
                path.is_absolute() && path.is_file(),
                "invalid COGNIVIUMD_BIN"
            );
            path.into_os_string()
        }
        None => OsString::from(env!("CARGO_BIN_EXE_cogniviumd")),
    }
}
