use std::{fs, net::SocketAddr, time::Duration};

use http::StatusCode;

use crate::{
    certificates::{ClientIdentity, RotationCertificates, configuration},
    daemon::{Daemon, available_address},
    evidence::{self, ConnectionFence, Evidence, FinalMetrics},
    h2_client::{H2Client, Response},
    private_file::write_private,
};

const TOKEN: &str = "rotation-test-token";
const STAGE_TIMEOUT: Duration = Duration::from_secs(20);

pub async fn run() {
    let started = std::time::Instant::now();
    let mut fences = Vec::with_capacity(4);
    let root = persistent_root();
    let certificates = RotationCertificates::new();
    certificates.write_base_materials(root.path());
    let configuration_path = root.path().join("transport-tls.json");
    let api_keys_path = root.path().join("api-keys.txt");
    write_private(
        &api_keys_path,
        format!("{TOKEN}=tenant-a|subject=agent-a|allow=metrics.read").as_bytes(),
    );
    write_private(
        &configuration_path,
        &configuration(root.path(), 1, "a", None),
    );

    let address = available_address();
    let mut daemon = Daemon::start(root.path(), address, &configuration_path, &api_keys_path);
    let (mut a_one, generation_one) = wait_for_client(
        &mut daemon,
        address,
        certificates.authority_a.root_der(),
        &certificates.authority_a.first_client,
        1,
    )
    .await;
    assert_eq!(generation_one.status, StatusCode::OK);
    let a_one_port = a_one.local_port();

    certificates.publish_rotation_materials(root.path());
    let unchanged = a_one.get("/metrics", Some(TOKEN)).await.unwrap();
    assert_generation(&unchanged, 1);
    assert_eq!(a_one.local_port(), a_one_port);

    write_private(
        &configuration_path,
        &configuration(root.path(), 2, "a", Some("crl-a-2.pem")),
    );
    wait_for_status(&mut daemon, &mut a_one, "/metrics", Some(TOKEN), 503).await;
    assert_eq!(a_one.local_port(), a_one_port);
    fences.push(ConnectionFence {
        stage: "revoked-identity-generation-fence",
        local_port: a_one_port,
        before_status: 200,
        after_status: 503,
    });
    assert_no_http(
        address,
        certificates.authority_a.root_der(),
        &certificates.authority_a.first_client,
    )
    .await;
    let (mut a_two_generation_two, generation_two) = wait_for_client(
        &mut daemon,
        address,
        certificates.authority_a.root_der(),
        &certificates.authority_a.second_client,
        2,
    )
    .await;
    let a_two_generation_two_port = a_two_generation_two.local_port();
    assert_generation(&generation_two, 2);

    write_private(
        &configuration_path,
        &configuration(root.path(), 3, "a", Some("crl-a-3-expired.pem")),
    );
    wait_for_log(&mut daemon, "client CRL is outside its activation window").await;
    wait_for_status(
        &mut daemon,
        &mut a_two_generation_two,
        "/health/ready",
        None,
        503,
    )
    .await;
    assert_eq!(
        a_two_generation_two
            .get("/health/live", None)
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(a_two_generation_two.local_port(), a_two_generation_two_port);
    fences.push(ConnectionFence {
        stage: "rejected-candidate-fail-closed",
        local_port: a_two_generation_two_port,
        before_status: 200,
        after_status: 503,
    });
    assert_no_http(
        address,
        certificates.authority_a.root_der(),
        &certificates.authority_a.second_client,
    )
    .await;

    let short_deadline_unix = certificates.publish_short_crl(root.path());
    write_private(
        &configuration_path,
        &configuration(root.path(), 3, "a", Some("crl-a-3-short.pem")),
    );
    let (mut a_two_generation_three, generation_three) = wait_for_client(
        &mut daemon,
        address,
        certificates.authority_a.root_der(),
        &certificates.authority_a.second_client,
        3,
    )
    .await;
    assert_generation(&generation_three, 3);
    assert!(
        unix_time_now() < short_deadline_unix,
        "short-lived CRL expired before generation 3 was observed"
    );
    let a_two_generation_three_port = a_two_generation_three.local_port();

    wait_for_status(
        &mut daemon,
        &mut a_two_generation_three,
        "/health/ready",
        None,
        503,
    )
    .await;
    assert!(unix_time_now() >= short_deadline_unix);
    assert_eq!(
        a_two_generation_three
            .get("/health/live", None)
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    assert_eq!(
        a_two_generation_three.local_port(),
        a_two_generation_three_port
    );
    fences.push(ConnectionFence {
        stage: "active-crl-deadline",
        local_port: a_two_generation_three_port,
        before_status: 200,
        after_status: 503,
    });
    assert_no_http(
        address,
        certificates.authority_a.root_der(),
        &certificates.authority_a.second_client,
    )
    .await;

    write_private(
        &configuration_path,
        &configuration(root.path(), 4, "a", Some("crl-a-4-fresh.pem")),
    );
    let (mut a_two_generation_four, generation_four) = wait_for_client(
        &mut daemon,
        address,
        certificates.authority_a.root_der(),
        &certificates.authority_a.second_client,
        4,
    )
    .await;
    assert_generation(&generation_four, 4);
    let reload_failures = generation_four.json["transport"]["configurationReloadFailures"]
        .as_u64()
        .unwrap_or(0);
    assert!(
        reload_failures >= 2,
        "expired candidate and active CRL deadline were not counted"
    );

    write_private(
        &configuration_path,
        &configuration(root.path(), 5, "b", None),
    );
    let (mut b_one, generation_five) = wait_for_client(
        &mut daemon,
        address,
        certificates.authority_b.root_der(),
        &certificates.authority_b.first_client,
        5,
    )
    .await;
    assert_generation(&generation_five, 5);
    wait_for_status(
        &mut daemon,
        &mut a_two_generation_four,
        "/metrics",
        Some(TOKEN),
        503,
    )
    .await;
    fences.push(ConnectionFence {
        stage: "joint-authority-generation-fence",
        local_port: a_two_generation_four.local_port(),
        before_status: 200,
        after_status: 503,
    });
    assert_no_http(
        address,
        certificates.authority_a.root_der(),
        &certificates.authority_a.second_client,
    )
    .await;

    drop(a_one);
    drop(a_two_generation_two);
    drop(a_two_generation_three);
    drop(a_two_generation_four);
    let final_response = wait_for_conservation(&mut daemon, &mut b_one).await;
    assert_eq!(
        final_response.json["transport"]["metricContractFailures"],
        0
    );
    let final_transport = &final_response.json["transport"];
    let final_metrics = FinalMetrics {
        connections_admitted: metric(final_transport, "connectionsAdmitted"),
        connections_closed: metric(final_transport, "connectionsClosed"),
        active_connections: metric(final_transport, "activeConnections"),
        metric_contract_failures: metric(final_transport, "metricContractFailures"),
    };
    let active_local_port = b_one.local_port();
    daemon.stop();

    let restart_address = available_address();
    let mut restarted = Daemon::start_named(
        root.path(),
        restart_address,
        &configuration_path,
        &api_keys_path,
        "cogniviumd-restarted.log",
    );
    let (mut restarted_b, restarted_metrics) = wait_for_client(
        &mut restarted,
        restart_address,
        certificates.authority_b.root_der(),
        &certificates.authority_b.first_client,
        5,
    )
    .await;
    assert_generation(&restarted_metrics, 5);
    assert_no_http(
        restart_address,
        certificates.authority_a.root_der(),
        &certificates.authority_a.second_client,
    )
    .await;
    assert_eq!(
        restarted_b
            .get("/metrics", Some(TOKEN))
            .await
            .unwrap()
            .status,
        StatusCode::OK
    );
    let restarted_local_port = restarted_b.local_port();
    restarted.stop();

    let logs = format!("{}\n{}", daemon.log_text(), restarted.log_text());
    let rejected_candidate_log_count = logs
        .matches("client CRL is outside its activation window")
        .count();
    assert_eq!(
        rejected_candidate_log_count, 1,
        "one rejected candidate must not create a reload log storm"
    );
    for secret in [TOKEN, SPIFFE_VALUE, "PRIVATE KEY", "BEGIN CERTIFICATE"] {
        assert!(
            !logs.contains(secret),
            "daemon log leaked protected material"
        );
    }
    assert!(
        !logs.contains(root.path().to_string_lossy().as_ref()),
        "daemon log leaked a private material path"
    );
    evidence::write(Evidence {
        elapsed: started.elapsed(),
        fences: &fences,
        reload_failures,
        rejected_candidate_log_count,
        active_local_port,
        restarted_local_port,
        final_metrics,
    });
}

const SPIFFE_VALUE: &str = "spiffe://example.org/agents/reader";

fn persistent_root() -> tempfile::TempDir {
    let parent = std::env::current_dir()
        .unwrap()
        .join("target/inbound-tls-rotation");
    fs::create_dir_all(&parent).unwrap();
    tempfile::tempdir_in(parent).unwrap()
}

async fn wait_for_client(
    daemon: &mut Daemon,
    address: SocketAddr,
    root_der: &[u8],
    identity: &ClientIdentity,
    generation: u64,
) -> (H2Client, Response) {
    let deadline = tokio::time::Instant::now() + STAGE_TIMEOUT;
    loop {
        daemon.assert_running();
        if let Ok(mut client) = H2Client::connect(address, root_der, identity).await
            && let Ok(response) = client.get("/metrics", Some(TOKEN)).await
            && response.status == StatusCode::OK
            && response.json["transport"]["configurationGeneration"] == generation
        {
            return (client, response);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "generation {generation} was not reachable; daemon log: {}",
            daemon.log_text()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_status(
    daemon: &mut Daemon,
    client: &mut H2Client,
    path: &str,
    token: Option<&str>,
    expected: u16,
) -> Response {
    let deadline = tokio::time::Instant::now() + STAGE_TIMEOUT;
    loop {
        daemon.assert_running();
        let response = client
            .get(path, token)
            .await
            .unwrap_or_else(|error| panic!("same HTTP/2 connection failed: {error}"));
        if response.status.as_u16() == expected {
            return response;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected HTTP {expected}, got {}; daemon log: {}",
            response.status,
            daemon.log_text()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_log(daemon: &mut Daemon, marker: &str) {
    let deadline = tokio::time::Instant::now() + STAGE_TIMEOUT;
    loop {
        daemon.assert_running();
        if daemon.log_text().contains(marker) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "reload rejection was not logged; daemon log: {}",
            daemon.log_text()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_no_http(address: SocketAddr, root_der: &[u8], identity: &ClientIdentity) {
    if let Ok(mut client) = H2Client::connect(address, root_der, identity).await {
        assert!(
            client.get("/metrics", Some(TOKEN)).await.is_err(),
            "rejected identity unexpectedly reached HTTP"
        );
    }
}

fn assert_generation(response: &Response, generation: u64) {
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        response.json["transport"]["configurationGeneration"],
        generation
    );
    assert_eq!(response.json["transport"]["configurationAvailable"], true);
}

async fn wait_for_conservation(daemon: &mut Daemon, client: &mut H2Client) -> Response {
    let deadline = tokio::time::Instant::now() + STAGE_TIMEOUT;
    loop {
        daemon.assert_running();
        let response = client.get("/metrics", Some(TOKEN)).await.unwrap();
        let transport = &response.json["transport"];
        let admitted = metric(transport, "connectionsAdmitted");
        let closed = metric(transport, "connectionsClosed");
        let active = metric(transport, "activeConnections");
        if admitted == closed.saturating_add(active) {
            return response;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "connection metrics did not converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn metric(value: &serde_json::Value, name: &str) -> u64 {
    value[name]
        .as_u64()
        .unwrap_or_else(|| panic!("missing metric {name}"))
}

fn unix_time_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
