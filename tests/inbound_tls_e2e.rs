#[path = "inbound_tls_support/mod.rs"]
mod inbound_tls_support;

use std::time::{Duration, Instant};

use inbound_tls_support::{
    CertificateFixture, Daemon, RequestResult, available_address, build_client, persistent_temp,
    server_tls_configuration, tls_configuration, write_private,
};

const GOOD_TOKEN: &str = "mtls-good";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_mtls_identity_policy_protocol_and_rotation() {
    let root = persistent_temp();
    let certificates = CertificateFixture::new();
    certificates.write_to(root.path());
    let configuration_path = root.path().join("transport-tls.json");
    let api_keys_path = root.path().join("api-keys.txt");
    let generation_one = tls_configuration(root.path(), 1);
    write_private(&configuration_path, &generation_one);
    write_private(
        &api_keys_path,
        b"mtls-good=tenant-a|subject=agent-a|allow=metrics.read,mtls-wrong-subject=tenant-a|subject=agent-b|allow=metrics.read,mtls-wrong-tenant=tenant-b|subject=agent-a|allow=metrics.read",
    );

    let address = available_address();
    let mut daemon = Daemon::start(root.path(), address, &configuration_path, &api_keys_path);
    let good = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    let wrong_spiffe = build_client(
        certificates.root_pem(),
        Some(certificates.wrong_identity_pem()),
        None,
    );
    let untrusted = build_client(
        certificates.root_pem(),
        Some(certificates.untrusted_identity_pem()),
        None,
    );
    let wrong_eku = build_client(
        certificates.root_pem(),
        Some(certificates.wrong_eku_identity_pem()),
        None,
    );
    let no_spiffe = build_client(
        certificates.root_pem(),
        Some(certificates.no_spiffe_identity_pem()),
        None,
    );
    let multiple_spiffe = build_client(
        certificates.root_pem(),
        Some(certificates.multiple_spiffe_identity_pem()),
        None,
    );
    let anonymous = build_client(certificates.root_pem(), None, None);
    let tls12_only = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        Some(reqwest::tls::Version::TLS_1_2),
    );

    let initial = wait_for_status(
        &mut daemon,
        &good,
        address,
        GOOD_TOKEN,
        200,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(initial.body["transport"]["configurationGeneration"], 1);
    assert_eq!(initial.body["transport"]["configurationAvailable"], true);

    tokio::join!(
        assert_transport_failure(&anonymous, address, GOOD_TOKEN),
        assert_transport_failure(&wrong_spiffe, address, GOOD_TOKEN),
        assert_transport_failure(&untrusted, address, GOOD_TOKEN),
        assert_transport_failure(&wrong_eku, address, GOOD_TOKEN),
        assert_transport_failure(&no_spiffe, address, GOOD_TOKEN),
        assert_transport_failure(&multiple_spiffe, address, GOOD_TOKEN),
        assert_transport_failure(&tls12_only, address, GOOD_TOKEN),
        assert_wrong_server_name_failure(&good, address, GOOD_TOKEN),
        assert_plaintext_failure(address),
    );

    assert_eq!(
        request(&good, address, "mtls-wrong-subject").await.status,
        403
    );
    assert_eq!(
        request(&good, address, "mtls-wrong-tenant").await.status,
        403
    );
    let forged = good
        .get(format!("https://localhost:{}/metrics", address.port()))
        .bearer_auth(GOOD_TOKEN)
        .header("x-cognivium-spiffe-id", "spiffe://attacker.invalid/admin")
        .send()
        .await
        .expect("trusted client request with an untrusted identity header");
    assert_eq!(forged.status().as_u16(), 200);

    let generation_two = tls_configuration(root.path(), 2);
    write_private(&configuration_path, &generation_two);
    let stale = wait_for_status(
        &mut daemon,
        &good,
        address,
        GOOD_TOKEN,
        503,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(stale.status, 503);

    let generation_two_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    let activated = wait_for_generation(
        &mut daemon,
        &generation_two_client,
        address,
        2,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(activated.body["transport"]["configurationAvailable"], true);

    write_private(&configuration_path, b"{invalid-transport-configuration}");
    wait_for_status(
        &mut daemon,
        &generation_two_client,
        address,
        GOOD_TOKEN,
        503,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(
        request_path(&generation_two_client, address, "/health/ready", None)
            .await
            .status,
        503
    );
    assert_eq!(
        request_path(&generation_two_client, address, "/health/live", None)
            .await
            .status,
        200
    );
    let new_connection_during_failure = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    assert_transport_failure(&new_connection_during_failure, address, GOOD_TOKEN).await;

    write_private(&configuration_path, &generation_two);
    let recovered = wait_for_generation(
        &mut daemon,
        &generation_two_client,
        address,
        2,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(recovered.body["transport"]["configurationAvailable"], true);
    assert!(
        recovered.body["transport"]["configurationReloadFailures"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );

    daemon.stop();
    let restart_address = available_address();
    let mut restarted = Daemon::start_named(
        root.path(),
        restart_address,
        &configuration_path,
        &api_keys_path,
        "cogniviumd-restarted.log",
    );
    let restart_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    let after_restart = wait_for_generation(
        &mut restarted,
        &restart_client,
        restart_address,
        2,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(after_restart.status, 200);
    restarted.stop();

    let log = daemon.log_text();
    for secret in [
        GOOD_TOKEN,
        "mtls-wrong-subject",
        "spiffe://example.org/agents/reader",
        "PRIVATE KEY",
    ] {
        assert!(
            !log.contains(secret),
            "daemon log leaked protected material"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn production_server_tls_mode_requires_tls_but_not_a_client_certificate() {
    let root = persistent_temp();
    let certificates = CertificateFixture::new();
    certificates.write_to(root.path());
    let configuration_path = root.path().join("transport-tls.json");
    let api_keys_path = root.path().join("api-keys.txt");
    write_private(
        &configuration_path,
        &server_tls_configuration(root.path(), 19),
    );
    write_private(
        &api_keys_path,
        b"mtls-good=tenant-a|subject=agent-a|allow=metrics.read",
    );
    let address = available_address();
    let mut daemon = Daemon::start(root.path(), address, &configuration_path, &api_keys_path);
    let anonymous = build_client(certificates.root_pem(), None, None);
    let response = wait_for_status(
        &mut daemon,
        &anonymous,
        address,
        GOOD_TOKEN,
        200,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(response.body["transport"]["configurationGeneration"], 19);
    assert_plaintext_failure(address).await;
    daemon.stop();
}

async fn request(
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    token: &str,
) -> RequestResult {
    request_path(client, address, "/metrics", Some(token)).await
}

async fn request_path(
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    path: &str,
    token: Option<&str>,
) -> RequestResult {
    let mut request = client.get(format!("https://localhost:{}{path}", address.port()));
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    match request.send().await {
        Ok(response) => {
            let status = response.status().as_u16();
            let body = response.json().await.unwrap_or(serde_json::Value::Null);
            RequestResult { status, body }
        }
        Err(_) => RequestResult::transport_failure(),
    }
}

async fn assert_wrong_server_name_failure(
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    token: &str,
) {
    assert!(
        client
            .get(format!("https://{address}/metrics"))
            .bearer_auth(token)
            .send()
            .await
            .is_err(),
        "certificate was accepted for a server name not present in its SAN"
    );
}

async fn wait_for_status(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    token: &str,
    expected: u16,
    timeout: Duration,
) -> RequestResult {
    let deadline = Instant::now() + timeout;
    loop {
        daemon.assert_running();
        let result = request(client, address, token).await;
        if result.status == expected {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "expected HTTP {expected}, got {}; daemon log: {}",
            result.status,
            daemon.log_text()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_generation(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    expected_generation: u64,
    timeout: Duration,
) -> RequestResult {
    let deadline = Instant::now() + timeout;
    loop {
        let result = wait_for_status(
            daemon,
            client,
            address,
            GOOD_TOKEN,
            200,
            deadline.saturating_duration_since(Instant::now()),
        )
        .await;
        if result.body["transport"]["configurationGeneration"] == expected_generation {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "TLS configuration generation did not activate"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_transport_failure(
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    token: &str,
) {
    let result = request(client, address, token).await;
    assert_eq!(result.status, 0, "request unexpectedly reached HTTP");
}

async fn assert_plaintext_failure(address: std::net::SocketAddr) {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(1))
        .timeout(Duration::from_secs(3))
        .no_proxy()
        .build()
        .expect("build plaintext client");
    assert!(
        client
            .get(format!("http://{address}/health/live"))
            .send()
            .await
            .is_err(),
        "TLS listener accepted plaintext HTTP"
    );
}
