use std::ffi::OsString;
use std::fs::{self, File};
use std::io::Read as _;
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cognivium_auth_token::SignatureAlgorithmRegistry;
use cognivium_credentials::BearerCredential;
use cognivium_oidc_jwks::{
    FetchKind, FetchRequest, OidcConfig, OidcFetch, ProductionOidcFetch, RefreshCoordinator,
};
use cognivium_testkit::signed_token::{TestIssuer, unix_seconds};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustix::process::{Pid, Signal, kill_process};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener as TokioTcpListener;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;

const AUDIENCE: &str = "cogniviumdb-oidc-e2e";

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum ResponseMode {
    #[default]
    Normal,
    Redirect,
    WrongIssuer,
    WrongJwksUri,
    OversizedBody,
    OversizedHeader,
    Encoded,
    NoStore,
}

#[derive(Debug, Default)]
struct IdpState {
    issuer: String,
    jwks: Vec<u8>,
    jwks_version: u64,
    discovery_requests: u64,
    jwks_requests: u64,
    unavailable: bool,
    mode: ResponseMode,
}

struct TlsIdp {
    address: SocketAddr,
    ca_pem: String,
    state: Arc<Mutex<IdpState>>,
    task: JoinHandle<()>,
}

impl TlsIdp {
    async fn start() -> Self {
        Self::start_with(&tokio_rustls::rustls::version::TLS13, "localhost").await
    }

    async fn start_with(
        protocol: &'static tokio_rustls::rustls::SupportedProtocolVersion,
        certificate_name: &str,
    ) -> Self {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec![certificate_name.to_owned()]).unwrap();
        let ca_pem = cert.pem();
        let private_key = PrivatePkcs8KeyDer::from(key_pair.serialize_der());
        let mut tls = ServerConfig::builder_with_protocol_versions(&[protocol])
            .with_no_client_auth()
            .with_single_cert(vec![cert.der().clone()], private_key.into())
            .unwrap();
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = TlsAcceptor::from(Arc::new(tls));
        let listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let issuer = format!("https://localhost:{}/tenant", address.port());
        let state = Arc::new(Mutex::new(IdpState {
            issuer,
            ..IdpState::default()
        }));
        let server_state = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let acceptor = acceptor.clone();
                let state = server_state.clone();
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    let mut request = Vec::with_capacity(2_048);
                    let mut chunk = [0_u8; 1_024];
                    while request.len() <= 16 * 1_024 {
                        let Ok(read) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&chunk[..read]);
                        if request.windows(4).any(|window| window == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let response = response(&request, &state);
                    let _ = stream.write_all(&response).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self {
            address,
            ca_pem,
            state,
            task,
        }
    }

    fn issuer(&self) -> String {
        self.state.lock().unwrap().issuer.clone()
    }

    fn jwks_uri(&self) -> String {
        format!("https://localhost:{}/keys", self.address.port())
    }

    fn set_jwks(&self, keys: Vec<Value>) {
        let mut state = self.state.lock().unwrap();
        state.jwks = serde_json::to_vec(&json!({"keys": keys})).unwrap();
        state.jwks_version = state.jwks_version.saturating_add(1);
    }

    fn set_unavailable(&self, unavailable: bool) {
        self.state.lock().unwrap().unavailable = unavailable;
    }

    fn set_mode(&self, mode: ResponseMode) {
        self.state.lock().unwrap().mode = mode;
    }

    fn request_count(&self) -> u64 {
        let state = self.state.lock().unwrap();
        state.discovery_requests.saturating_add(state.jwks_requests)
    }
}

impl Drop for TlsIdp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn response(request: &[u8], state: &Arc<Mutex<IdpState>>) -> Vec<u8> {
    let request = String::from_utf8_lossy(request);
    let first = request.lines().next().unwrap_or("");
    let path = first.split_whitespace().nth(1).unwrap_or("");
    let if_none_match = request.lines().find_map(|line| {
        line.split_once(':')
            .filter(|(name, _)| name.eq_ignore_ascii_case("if-none-match"))
            .map(|(_, value)| value.trim().to_owned())
    });
    let mut state = state.lock().unwrap();
    if state.unavailable {
        return http_response("503 Service Unavailable", "application/json", None, "", b"");
    }
    if state.mode == ResponseMode::Redirect {
        return http_response(
            "302 Found",
            "application/json",
            None,
            "Location: https://redirect.invalid/\r\n",
            b"",
        );
    }
    let (mut body, content_type, etag) = if path == "/tenant/.well-known/openid-configuration" {
        state.discovery_requests = state.discovery_requests.saturating_add(1);
        let body = serde_json::to_vec(&json!({
            "issuer": if state.mode == ResponseMode::WrongIssuer {
                "https://wrong-issuer.invalid/tenant".to_owned()
            } else {
                state.issuer.clone()
            },
            "jwks_uri": if state.mode == ResponseMode::WrongJwksUri {
                format!("https://localhost:{}/other-keys", issuer_port(&state.issuer))
            } else {
                format!("https://localhost:{}/keys", issuer_port(&state.issuer))
            }
        }))
        .unwrap();
        (body, "application/json", "\"discovery-v1\"".to_owned())
    } else if path == "/keys" {
        state.jwks_requests = state.jwks_requests.saturating_add(1);
        (
            state.jwks.clone(),
            "application/jwk-set+json",
            format!("\"jwks-v{}\"", state.jwks_version),
        )
    } else {
        return http_response("404 Not Found", "application/json", None, "", b"");
    };
    if state.mode == ResponseMode::OversizedBody {
        body = vec![b' '; 65_537];
    }
    let extra_headers = match state.mode {
        ResponseMode::OversizedHeader => format!("X-Oversized: {}\r\n", "a".repeat(8_193)),
        ResponseMode::Encoded => "Content-Encoding: gzip\r\n".to_owned(),
        ResponseMode::NoStore => "Cache-Control: no-store\r\n".to_owned(),
        _ => String::new(),
    };
    if if_none_match.as_deref() == Some(etag.as_str()) {
        http_response(
            "304 Not Modified",
            content_type,
            Some(&etag),
            &extra_headers,
            b"",
        )
    } else {
        http_response("200 OK", content_type, Some(&etag), &extra_headers, &body)
    }
}

fn issuer_port(issuer: &str) -> u16 {
    issuer
        .strip_prefix("https://localhost:")
        .and_then(|tail| tail.split('/').next())
        .and_then(|port| port.parse().ok())
        .unwrap()
}

fn http_response(
    status: &str,
    content_type: &str,
    etag: Option<&str>,
    extra_headers: &str,
    body: &[u8],
) -> Vec<u8> {
    let etag = etag.map_or_else(String::new, |value| format!("ETag: {value}\r\n"));
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: max-age=30\r\n{etag}{extra_headers}Connection: close\r\n\r\n",
        body.len()
    )
    .bytes()
    .chain(body.iter().copied())
    .collect()
}

struct Daemon {
    child: Child,
    address: SocketAddr,
    log: PathBuf,
}

impl Daemon {
    fn start(root: &Path, address: SocketAddr, configuration: &Path, label: &str) -> Self {
        let log = root.join(format!("{label}.log"));
        let output = File::create_new(&log).unwrap();
        let mut command = Command::new(daemon_binary());
        command
            .env_clear()
            .env("ORT_DISABLE_TELEMETRY", "1")
            .args(["serve", "--data-dir"])
            .arg(root.join("data"))
            .args(["--listen", &address.to_string()])
            .args(["--oidc-authorization-file"])
            .arg(configuration)
            .args(["--authorization-reload-interval-ms", "250"])
            .args(["--index-maintenance-interval-ms", "0"])
            .stdin(Stdio::null())
            .stdout(output.try_clone().unwrap())
            .stderr(output);
        for name in ["LD_LIBRARY_PATH", "PATH"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        let child = command.spawn().unwrap();
        Self {
            child,
            address,
            log,
        }
    }

    async fn wait_for_exit_check(&mut self) {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "daemon exited early: {}",
            bounded_file(&self.log)
        );
    }

    fn stop(mut self) {
        kill_process(Pid::from_child(&self.child), Signal::TERM).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "daemon shutdown failed: {status}; {}",
                    bounded_file(&self.log)
                );
                return;
            }
            assert!(Instant::now() < deadline, "daemon shutdown timed out");
            std::thread::sleep(Duration::from_millis(20));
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

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn persistent_temp() -> tempfile::TempDir {
    let parent = std::env::current_dir()
        .unwrap()
        .join("target/oidc-production-e2e");
    fs::create_dir_all(&parent).unwrap();
    tempfile::tempdir_in(parent).unwrap()
}

fn available_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    address
}

fn write_private(path: &Path, bytes: &[u8]) {
    let staging = path.with_extension("next");
    fs::write(&staging, bytes).unwrap();
    fs::set_permissions(&staging, fs::Permissions::from_mode(0o600)).unwrap();
    File::open(&staging).unwrap().sync_all().unwrap();
    fs::rename(&staging, path).unwrap();
    File::open(path.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
}

fn configuration(idp: &TlsIdp, root: &Path, epoch: u64) -> Vec<u8> {
    serde_json::to_vec_pretty(&json!({
        "format":"cognivium.authorization-oidc.v1",
        "policy_epoch":epoch,
        "refresh": {
            "minimum_seconds":30,
            "maximum_seconds":30,
            "stale_if_error_seconds":32,
            "connect_timeout_millis":1000,
            "request_timeout_millis":3000,
            "failure_backoff_initial_millis":100,
            "failure_backoff_maximum_seconds":1,
            "failure_jitter_percent":0,
            "maximum_parallel_fetches":1
        },
        "network": {
            "address_scope":"private",
            "cache_directory":root.join("oidc-cache").to_str().unwrap(),
            "additional_root_ca_file":root.join("ca.pem").to_str().unwrap()
        },
        "issuers":[{
            "issuer":idp.issuer(),
            "jwks_uri":idp.jwks_uri(),
            "audiences":[AUDIENCE],
            "algorithms":["EdDSA"],
            "maximum_lifetime_seconds":300,
            "clock_skew_seconds":5,
            "capability_ceiling":["metrics.read"],
            "workspace_required":false,
            "purpose_required":false
        }]
    }))
    .unwrap()
}

async fn request(client: &reqwest::Client, address: SocketAddr, token: &str) -> (u16, Value) {
    match client
        .get(format!("http://{address}/metrics"))
        .bearer_auth(token)
        .send()
        .await
    {
        Ok(response) => {
            let status = response.status().as_u16();
            let body = response.json().await.unwrap_or(Value::Null);
            (status, body)
        }
        Err(_) => (0, Value::Null),
    }
}

async fn readiness(client: &reqwest::Client, address: SocketAddr) -> u16 {
    client
        .get(format!("http://{address}/health/ready"))
        .send()
        .await
        .map_or(0, |response| response.status().as_u16())
}

async fn wait_status(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    token: &str,
    expected: u16,
    timeout: Duration,
) -> Value {
    let deadline = Instant::now() + timeout;
    loop {
        daemon.wait_for_exit_check().await;
        let (status, body) = request(client, daemon.address, token).await;
        if status == expected {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "expected {expected}, got {status}; log: {}",
            bounded_file(&daemon.log)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_generation(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    token: &str,
    generation: u64,
    timeout: Duration,
) -> Value {
    let deadline = Instant::now() + timeout;
    loop {
        let body = wait_status(
            daemon,
            client,
            token,
            200,
            deadline.saturating_duration_since(Instant::now()),
        )
        .await;
        if body["authorization"]["configurationGeneration"] == generation {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "authorization generation timeout"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn bounded_file(path: &Path) -> String {
    let mut output = Vec::new();
    let _ = File::open(path).and_then(|file| file.take(2 * 1024 * 1024).read_to_end(&mut output));
    String::from_utf8_lossy(&output).into_owned()
}

fn key_values(issuers: &[&TestIssuer]) -> Vec<Value> {
    issuers
        .iter()
        .map(|issuer| issuer.jwks()["keys"][0].clone())
        .collect()
}

fn token(issuer: &TestIssuer, subject: &str) -> BearerCredential {
    issuer.token(subject, "tenant-oidc", &["metrics.read"], &["metrics"])
}

async fn production_refresh(idp: &TlsIdp, root: &Path) -> Result<(), String> {
    let algorithms = Arc::new(SignatureAlgorithmRegistry::production().unwrap());
    let config = OidcConfig::from_json(&configuration(idp, root, 1), &algorithms).unwrap();
    let fetcher: Arc<dyn OidcFetch> = Arc::new(
        ProductionOidcFetch::new(
            config.refresh(),
            config.network().address_scope(),
            Some(idp.ca_pem.as_bytes()),
        )
        .unwrap(),
    );
    RefreshCoordinator::new(fetcher, algorithms)
        .refresh(&config, None, unix_seconds())
        .await
        .map(|_| ())
        .map_err(|error| format!("{error:?} {error}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_tls_rejects_transport_binding_and_key_adversaries() {
    let root = persistent_temp();
    let idp = TlsIdp::start().await;
    let issuer = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "matrix-key");
    idp.set_jwks(key_values(&[&issuer]));
    assert!(production_refresh(&idp, root.path()).await.is_ok());

    for mode in [
        ResponseMode::Redirect,
        ResponseMode::WrongIssuer,
        ResponseMode::WrongJwksUri,
        ResponseMode::OversizedBody,
        ResponseMode::OversizedHeader,
        ResponseMode::Encoded,
        ResponseMode::NoStore,
    ] {
        idp.set_mode(mode);
        let error = production_refresh(&idp, root.path()).await.unwrap_err();
        assert!(!error.contains("localhost"));
        assert!(!error.contains("wrong-issuer.invalid"));
        assert!(!error.contains("redirect.invalid"));
    }

    idp.set_mode(ResponseMode::Normal);
    let mut private_key = issuer.jwks()["keys"][0].clone();
    private_key["d"] = json!("private-key-marker");
    idp.set_jwks(vec![private_key]);
    let error = production_refresh(&idp, root.path()).await.unwrap_err();
    assert!(!error.contains("private-key-marker"));

    let wrong_name =
        TlsIdp::start_with(&tokio_rustls::rustls::version::TLS13, "wrong-name.invalid").await;
    let issuer = TestIssuer::random_for(1, wrong_name.issuer(), AUDIENCE, "wrong-name-key");
    wrong_name.set_jwks(key_values(&[&issuer]));
    assert!(production_refresh(&wrong_name, root.path()).await.is_err());

    let tls12 = TlsIdp::start_with(&tokio_rustls::rustls::version::TLS12, "localhost").await;
    let issuer = TestIssuer::random_for(1, tls12.issuer(), AUDIENCE, "tls12-key");
    tls12.set_jwks(key_values(&[&issuer]));
    assert!(production_refresh(&tls12, root.path()).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_tls_oidc_rotation_staleness_recovery_and_restart() {
    let root = persistent_temp();
    let idp = TlsIdp::start().await;
    let first = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "oidc-key-1");
    let second = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "oidc-key-2");
    let unknown = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "oidc-key-unknown");
    idp.set_jwks(key_values(&[&first]));
    write_private(&root.path().join("ca.pem"), idp.ca_pem.as_bytes());
    let configuration_path = root.path().join("oidc.json");
    let initial_configuration = configuration(&idp, root.path(), 101);
    write_private(&configuration_path, &initial_configuration);
    let algorithms = SignatureAlgorithmRegistry::production().unwrap();
    let parsed = OidcConfig::from_json(&initial_configuration, &algorithms).unwrap();
    let fetcher = ProductionOidcFetch::new(
        parsed.refresh(),
        parsed.network().address_scope(),
        Some(idp.ca_pem.as_bytes()),
    )
    .unwrap();
    let probe = fetcher
        .fetch(
            FetchRequest::new(
                FetchKind::Discovery,
                parsed.issuers().next().unwrap().discovery_url().clone(),
                None,
            )
            .unwrap(),
        )
        .await;
    assert!(
        probe.is_ok(),
        "production fetch probe failed: {:?}; idp state: {:?}",
        probe.err(),
        idp.state.lock().unwrap()
    );

    let mut address = available_address();
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(1))
        .timeout(Duration::from_secs(3))
        .no_proxy()
        .build()
        .unwrap();
    let first_token = token(&first, "first-agent");
    let second_token = token(&second, "second-agent");
    let unknown_token = token(&unknown, "unknown-agent");
    let mut daemon = Daemon::start(root.path(), address, &configuration_path, "first");
    let initial = wait_status(
        &mut daemon,
        &client,
        first_token.expose(),
        200,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(initial["authorization"]["configurationGeneration"], 101);

    daemon.stop();
    address = available_address();
    let mut daemon = Daemon::start(
        root.path(),
        address,
        &configuration_path,
        "cached-revalidation",
    );
    wait_status(
        &mut daemon,
        &client,
        first_token.expose(),
        200,
        Duration::from_secs(30),
    )
    .await;

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let body = wait_status(
            &mut daemon,
            &client,
            first_token.expose(),
            200,
            Duration::from_secs(3),
        )
        .await;
        if body["authorization"]["oidcDiscoveryNotModified"]
            .as_u64()
            .unwrap_or(0)
            >= 1
            && body["authorization"]["oidcJwksNotModified"]
                .as_u64()
                .unwrap_or(0)
                >= 1
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "conditional revalidation timeout"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let requests_before_unknown = idp.request_count();
    assert_eq!(
        request(&client, address, unknown_token.expose()).await.0,
        401
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(idp.request_count(), requests_before_unknown);

    idp.set_jwks(key_values(&[&first, &second]));
    write_private(&configuration_path, &configuration(&idp, root.path(), 102));
    let overlap = wait_status(
        &mut daemon,
        &client,
        second_token.expose(),
        200,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(overlap["authorization"]["configurationGeneration"], 102);
    assert_eq!(request(&client, address, first_token.expose()).await.0, 200);

    idp.set_jwks(key_values(&[&second]));
    let current_configuration = configuration(&idp, root.path(), 103);
    write_private(&configuration_path, &current_configuration);
    let rotated = wait_generation(
        &mut daemon,
        &client,
        second_token.expose(),
        103,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(rotated["authorization"]["configurationGeneration"], 103);
    assert_eq!(request(&client, address, first_token.expose()).await.0, 401);

    write_private(&configuration_path, b"{invalid-local-configuration}");
    let deadline = Instant::now() + Duration::from_secs(10);
    while readiness(&client, address).await != 503 {
        daemon.wait_for_exit_check().await;
        assert!(
            Instant::now() < deadline,
            "invalid local source did not fail closed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    write_private(&configuration_path, &current_configuration);
    wait_status(
        &mut daemon,
        &client,
        second_token.expose(),
        200,
        Duration::from_secs(10),
    )
    .await;

    idp.set_unavailable(true);
    assert_eq!(
        request(&client, address, second_token.expose()).await.0,
        200
    );
    wait_status(
        &mut daemon,
        &client,
        second_token.expose(),
        503,
        Duration::from_secs(40),
    )
    .await;
    assert_eq!(readiness(&client, address).await, 503);
    idp.set_unavailable(false);
    wait_status(
        &mut daemon,
        &client,
        second_token.expose(),
        200,
        Duration::from_secs(10),
    )
    .await;

    daemon.stop();
    idp.set_unavailable(true);
    let second_address = available_address();
    let mut restarted = Daemon::start(
        root.path(),
        second_address,
        &configuration_path,
        "restarted",
    );
    let restarted_metrics = wait_status(
        &mut restarted,
        &client,
        second_token.expose(),
        200,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(
        restarted_metrics["authorization"]["configurationGeneration"],
        103
    );
    assert_eq!(readiness(&client, second_address).await, 200);
    restarted.stop();

    let issuer_marker = idp.issuer();
    for marker in [
        first_token.expose(),
        second_token.expose(),
        unknown_token.expose(),
        configuration_path.to_str().unwrap(),
        issuer_marker.as_str(),
    ] {
        for log in [
            root.path().join("first.log"),
            root.path().join("cached-revalidation.log"),
            root.path().join("restarted.log"),
        ] {
            assert!(
                !bounded_file(&log).contains(marker),
                "secret or endpoint marker leaked into daemon log"
            );
        }
    }
}
