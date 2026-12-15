use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpStream,
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName},
    },
};

use super::{
    inbound_tls_support::{
        CertificateFixture, Daemon, available_address, build_client, write_private,
    },
    plan::{LoadPlan, RuntimePlan, stage_deadline},
    resources::{ResourceMonitor, ResourceSummary},
};

const TOKEN: &str = "tls-load-gate-token";

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TransportMetrics {
    pub tcp_accepted: u64,
    pub connections_admitted: u64,
    pub connections_closed: u64,
    pub connections_overloaded: u64,
    pub connections_per_peer_rejected: u64,
    pub connections_unavailable: u64,
    pub active_connections: usize,
    pub peak_active_connections: usize,
    pub active_peers: usize,
    pub peak_active_peers: usize,
    pub handshake_started: u64,
    pub handshake_succeeded: u64,
    pub handshake_failed: u64,
    pub handshake_timed_out: u64,
    pub handshake_overloaded: u64,
    pub accepted_queue_rejected: u64,
    pub identity_rejected: u64,
    pub handshake_cancelled: u64,
    pub active_handshakes: usize,
    pub peak_active_handshakes: usize,
    pub queued_connections: usize,
    pub peak_queued_connections: usize,
    pub metric_contract_failures: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StageReport {
    pub name: &'static str,
    pub attempts: u64,
    pub daemon_accepted: u64,
    pub elapsed_millis: u64,
    pub before: TransportMetrics,
    pub after: TransportMetrics,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunOutcome {
    pub elapsed_millis: u64,
    pub stages: Vec<StageReport>,
    pub resources: ResourceSummary,
    pub final_metrics: TransportMetrics,
}

pub async fn run(runtime: &RuntimePlan) -> Result<RunOutcome, String> {
    let started = Instant::now();
    let runtime_root = runtime.root.join("runtime");
    let certificates = CertificateFixture::new();
    certificates.write_to(&runtime_root);
    let configuration_path = runtime_root.join("transport-tls.json");
    let api_keys_path = runtime_root.join("api-keys.txt");
    write_private(
        &configuration_path,
        &tls_configuration(&runtime_root, &runtime.plan)?,
    );
    write_private(
        &api_keys_path,
        format!("{TOKEN}=tenant-a|subject=agent-a|allow=metrics.read").as_bytes(),
    );

    let address = available_address();
    let mut daemon = Daemon::start(&runtime_root, address, &configuration_path, &api_keys_path);
    let metrics_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    wait_ready(&mut daemon, &metrics_client, address).await?;
    let baseline = wait_rest(&mut daemon, &metrics_client, address, None).await?;
    let baseline_active = baseline.active_connections;
    if baseline_active == 0 || baseline_active >= runtime.plan.maximum_connections_per_ip {
        return Err("metrics keep-alive did not establish a usable per-IP baseline".into());
    }
    let monitor = ResourceMonitor::start(
        daemon.pid(),
        Duration::from_millis(runtime.plan.sample_interval_millis),
    )?;

    let mut stages = Vec::with_capacity(4);
    stages.push(
        run_silent_stage(
            &runtime.plan,
            &mut daemon,
            &metrics_client,
            address,
            baseline_active,
        )
        .await?,
    );
    stages.push(
        run_malformed_stage(
            &runtime.plan,
            &mut daemon,
            &metrics_client,
            address,
            baseline_active,
        )
        .await?,
    );
    let untrusted = connector(&certificates, false)?;
    stages.push(
        run_untrusted_stage(
            &runtime.plan,
            &mut daemon,
            &metrics_client,
            address,
            baseline_active,
            untrusted,
        )
        .await?,
    );
    let trusted = connector(&certificates, true)?;
    stages.push(
        run_idle_stage(
            &runtime.plan,
            &mut daemon,
            &metrics_client,
            address,
            baseline_active,
            trusted,
        )
        .await?,
    );

    sleep(Duration::from_millis(250)).await;
    let final_metrics =
        wait_rest(&mut daemon, &metrics_client, address, Some(baseline_active)).await?;
    validate_caps(&final_metrics, &runtime.plan)?;
    let resources = monitor.finish()?;
    daemon.stop();
    let log = daemon.log_text();
    if log.contains(TOKEN) || log.contains("PRIVATE KEY") {
        return Err("daemon log exposed protected TLS load material".into());
    }
    Ok(RunOutcome {
        elapsed_millis: millis(started.elapsed()),
        stages,
        resources,
        final_metrics,
    })
}

async fn run_silent_stage(
    plan: &LoadPlan,
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: SocketAddr,
    baseline_active: usize,
) -> Result<StageReport, String> {
    let before = wait_rest(daemon, client, address, Some(baseline_active)).await?;
    let started = Instant::now();
    let deadline = started + stage_deadline(plan);
    let mut attempts = 0_u64;
    let after = loop {
        ensure_budget(plan, attempts, deadline)?;
        let batch = next_batch(plan, attempts);
        let mut connections = connect_batch(address, batch).await;
        attempts = attempts.saturating_add(batch as u64);
        sleep(Duration::from_millis(
            plan.handshake_timeout_millis.saturating_add(30),
        ))
        .await;
        connections.clear();
        let observed = metrics(client, address).await?;
        if delta(observed.tcp_accepted, before.tcp_accepted)? >= plan.accepted_per_stage {
            break wait_rest(daemon, client, address, Some(baseline_active)).await?;
        }
    };
    if delta(after.handshake_timed_out, before.handshake_timed_out)? == 0 {
        return Err("silent ClientHello stage recorded no handshake timeout".into());
    }
    stage_report(
        "silent_client_hello",
        attempts,
        started,
        before,
        after,
        plan,
    )
}

async fn run_malformed_stage(
    plan: &LoadPlan,
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: SocketAddr,
    baseline_active: usize,
) -> Result<StageReport, String> {
    let before = wait_rest(daemon, client, address, Some(baseline_active)).await?;
    let started = Instant::now();
    let deadline = started + stage_deadline(plan);
    let mut attempts = 0_u64;
    let after = loop {
        ensure_budget(plan, attempts, deadline)?;
        let batch = next_batch(plan, attempts);
        malformed_batch(address, batch).await;
        attempts = attempts.saturating_add(batch as u64);
        let observed = metrics(client, address).await?;
        if delta(observed.tcp_accepted, before.tcp_accepted)? >= plan.accepted_per_stage {
            break wait_rest(daemon, client, address, Some(baseline_active)).await?;
        }
    };
    if delta(after.handshake_failed, before.handshake_failed)? == 0 {
        return Err("malformed TLS stage recorded no handshake failure".into());
    }
    stage_report("malformed_tls", attempts, started, before, after, plan)
}

async fn run_untrusted_stage(
    plan: &LoadPlan,
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: SocketAddr,
    baseline_active: usize,
    connector: TlsConnector,
) -> Result<StageReport, String> {
    let before = wait_rest(daemon, client, address, Some(baseline_active)).await?;
    let started = Instant::now();
    let deadline = started + stage_deadline(plan);
    let mut attempts = 0_u64;
    let mut unexpected_successes = 0_u64;
    let after = loop {
        ensure_budget(plan, attempts, deadline)?;
        let batch = next_batch(plan, attempts);
        unexpected_successes = unexpected_successes
            .saturating_add(untrusted_batch(address, batch, connector.clone()).await);
        attempts = attempts.saturating_add(batch as u64);
        let observed = metrics(client, address).await?;
        if delta(observed.tcp_accepted, before.tcp_accepted)? >= plan.accepted_per_stage {
            break wait_rest(daemon, client, address, Some(baseline_active)).await?;
        }
    };
    if unexpected_successes != 0 {
        return Err("untrusted client certificate completed a TLS handshake".into());
    }
    if delta(after.handshake_failed, before.handshake_failed)? == 0 {
        return Err("untrusted certificate stage recorded no handshake failure".into());
    }
    stage_report(
        "untrusted_client_certificate",
        attempts,
        started,
        before,
        after,
        plan,
    )
}

async fn run_idle_stage(
    plan: &LoadPlan,
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: SocketAddr,
    baseline_active: usize,
    connector: TlsConnector,
) -> Result<StageReport, String> {
    let idle_count = plan
        .maximum_connections_per_ip
        .checked_sub(baseline_active)
        .ok_or_else(|| "per-IP idle connection target underflows".to_owned())?;
    let mut idle = Vec::with_capacity(idle_count);
    for _ in 0..idle_count {
        idle.push(open_tls(address, connector.clone()).await?);
    }
    wait_active(daemon, client, address, plan.maximum_connections_per_ip).await?;
    let before = metrics(client, address).await?;
    let started = Instant::now();
    let deadline = started + stage_deadline(plan);
    let mut attempts = 0_u64;
    let after_attack = loop {
        ensure_budget(plan, attempts, deadline)?;
        let batch = next_batch(plan, attempts);
        drop(connect_batch(address, batch).await);
        attempts = attempts.saturating_add(batch as u64);
        let observed = metrics(client, address).await?;
        if delta(observed.tcp_accepted, before.tcp_accepted)? >= plan.accepted_per_stage {
            break observed;
        }
    };
    if delta(
        after_attack.connections_per_peer_rejected,
        before.connections_per_peer_rejected,
    )? < plan.accepted_per_stage
    {
        return Err("idle connection pressure did not reach the per-IP admission path".into());
    }
    if after_attack.active_connections != plan.maximum_connections_per_ip {
        return Err("idle connection pressure exceeded or lost the per-IP cap".into());
    }
    drop(idle);
    let _released = wait_rest(daemon, client, address, Some(baseline_active)).await?;
    let recovery = open_tls(address, connector).await?;
    drop(recovery);
    let after = wait_rest(daemon, client, address, Some(baseline_active)).await?;
    stage_report("authenticated_idle", attempts, started, before, after, plan)
}

async fn connect_batch(address: SocketAddr, count: usize) -> Vec<TcpStream> {
    let mut tasks = JoinSet::new();
    for _ in 0..count {
        tasks.spawn(async move {
            timeout(Duration::from_secs(2), TcpStream::connect(address))
                .await
                .ok()
                .and_then(Result::ok)
        });
    }
    let mut streams = Vec::with_capacity(count);
    while let Some(result) = tasks.join_next().await {
        if let Ok(Some(stream)) = result {
            streams.push(stream);
        }
    }
    streams
}

async fn malformed_batch(address: SocketAddr, count: usize) {
    let mut tasks = JoinSet::new();
    for _ in 0..count {
        tasks.spawn(async move {
            if let Ok(Ok(mut stream)) =
                timeout(Duration::from_secs(2), TcpStream::connect(address)).await
            {
                let _ = stream
                    .write_all(&[0x16, 0x03, 0x03, 0x00, 0x02, 0xff, 0xff])
                    .await;
                let _ = stream.shutdown().await;
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}

async fn untrusted_batch(address: SocketAddr, count: usize, connector: TlsConnector) -> u64 {
    let mut tasks = JoinSet::new();
    for _ in 0..count {
        let connector = connector.clone();
        tasks.spawn(async move {
            let Ok(Ok(stream)) = timeout(Duration::from_secs(2), TcpStream::connect(address)).await
            else {
                return false;
            };
            let name = ServerName::try_from("localhost")
                .expect("static server name")
                .to_owned();
            let Ok(Ok(mut stream)) =
                timeout(Duration::from_secs(3), connector.connect(name, stream)).await
            else {
                return false;
            };
            if stream
                .write_all(
                    b"GET /health/live HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )
                .await
                .is_err()
            {
                return false;
            }
            let mut prefix = [0_u8; 5];
            matches!(
                timeout(Duration::from_secs(2), stream.read_exact(&mut prefix)).await,
                Ok(Ok(_)) if &prefix == b"HTTP/"
            )
        });
    }
    let mut successes = 0_u64;
    while let Some(result) = tasks.join_next().await {
        if matches!(result, Ok(true)) {
            successes = successes.saturating_add(1);
        }
    }
    successes
}

async fn open_tls(
    address: SocketAddr,
    connector: TlsConnector,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, String> {
    let stream = timeout(Duration::from_secs(2), TcpStream::connect(address))
        .await
        .map_err(|_| "TCP connection timed out".to_owned())?
        .map_err(|error| format!("connect TLS client: {error}"))?;
    let name = ServerName::try_from("localhost")
        .expect("static server name")
        .to_owned();
    timeout(Duration::from_secs(3), connector.connect(name, stream))
        .await
        .map_err(|_| "TLS handshake timed out".to_owned())?
        .map_err(|error| format!("complete trusted TLS handshake: {error}"))
}

fn connector(fixture: &CertificateFixture, trusted_identity: bool) -> Result<TlsConnector, String> {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(fixture.root_der().to_vec()))
        .map_err(|error| format!("add server root: {error}"))?;
    let (certificate, key) = if trusted_identity {
        (
            fixture.allowed_identity_der(),
            fixture.allowed_identity_key_der(),
        )
    } else {
        (
            fixture.untrusted_identity_der(),
            fixture.untrusted_identity_key_der(),
        )
    };
    let mut config =
        ClientConfig::builder_with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13])
            .with_root_certificates(roots)
            .with_client_auth_cert(
                vec![CertificateDer::from(certificate.to_vec())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.to_vec())),
            )
            .map_err(|error| format!("build TLS load client: {error}"))?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsConnector::from(Arc::new(config)))
}

async fn wait_ready(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: SocketAddr,
) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        daemon.check_running()?;
        if metrics(client, address).await.is_ok() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "daemon readiness deadline exceeded: {}",
                daemon.log_text()
            ));
        }
        sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_active(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: SocketAddr,
    expected: usize,
) -> Result<TransportMetrics, String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        daemon.check_running()?;
        let observed = metrics(client, address).await?;
        if observed.active_connections == expected && observed.active_handshakes == 0 {
            return Ok(observed);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "active connection target {expected} was not reached; observed {}",
                observed.active_connections
            ));
        }
        sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_rest(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: SocketAddr,
    expected_active: Option<usize>,
) -> Result<TransportMetrics, String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        daemon.check_running()?;
        let observed = metrics(client, address).await?;
        let active_matches = expected_active
            .map(|expected| observed.active_connections == expected)
            .unwrap_or(true);
        if active_matches && observed.active_handshakes == 0 && observed.queued_connections == 0 {
            validate_conservation(&observed)?;
            return Ok(observed);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "TLS transport did not reach rest: activeConnections={}, activeHandshakes={}, queuedConnections={}",
                observed.active_connections,
                observed.active_handshakes,
                observed.queued_connections
            ));
        }
        sleep(Duration::from_millis(10)).await;
    }
}

async fn metrics(
    client: &reqwest::Client,
    address: SocketAddr,
) -> Result<TransportMetrics, String> {
    let response = client
        .get(format!("https://localhost:{}/metrics", address.port()))
        .bearer_auth(TOKEN)
        .send()
        .await
        .map_err(|error| format!("request transport metrics: {error}"))?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(format!(
            "transport metrics returned HTTP {}",
            response.status()
        ));
    }
    let body: serde_json::Value = response
        .json()
        .await
        .map_err(|error| format!("decode transport metrics: {error}"))?;
    serde_json::from_value(body.get("transport").cloned().unwrap_or_default())
        .map_err(|error| format!("decode transport metric fields: {error}"))
}

fn tls_configuration(root: &std::path::Path, plan: &LoadPlan) -> Result<Vec<u8>, String> {
    serde_json::to_vec_pretty(&serde_json::json!({
        "format":"cognivium.transport-tls.v1",
        "generation":1,
        "mode":"mutual-spiffe",
        "certificateChainFile":path_text(&root.join("server.pem"))?,
        "privateKeyFile":path_text(&root.join("server.key"))?,
        "clientCaFile":path_text(&root.join("client-ca.pem"))?,
        "trustDomains":["example.org"],
        "bindings":[{
            "identity":"spiffe://example.org/agents/reader",
            "tenants":["tenant-a"],
            "subjects":["agent-a"],
            "actions":["metrics.read"]
        }],
        "connections":{
            "maximumConcurrent":plan.maximum_connections,
            "maximumPerIp":plan.maximum_connections_per_ip
        },
        "handshake":{
            "timeoutMillis":plan.handshake_timeout_millis,
            "maximumConcurrent":plan.maximum_handshakes,
            "acceptedQueue":plan.accepted_queue
        }
    }))
    .map_err(|error| format!("serialize TLS load configuration: {error}"))
}

fn validate_conservation(metrics: &TransportMetrics) -> Result<(), String> {
    let classified = metrics
        .connections_admitted
        .checked_add(metrics.connections_overloaded)
        .and_then(|value| value.checked_add(metrics.connections_per_peer_rejected))
        .and_then(|value| value.checked_add(metrics.connections_unavailable))
        .ok_or_else(|| "connection metric conservation overflows".to_owned())?;
    if metrics.tcp_accepted != classified {
        return Err("accepted TCP connection metrics do not conserve".into());
    }
    if metrics.connections_admitted
        != metrics
            .connections_closed
            .checked_add(metrics.active_connections as u64)
            .ok_or_else(|| "active connection conservation overflows".to_owned())?
    {
        return Err("admitted connection metrics do not conserve".into());
    }
    let handshake_terminal = metrics
        .handshake_succeeded
        .checked_add(metrics.handshake_failed)
        .and_then(|value| value.checked_add(metrics.handshake_timed_out))
        .and_then(|value| value.checked_add(metrics.identity_rejected))
        .and_then(|value| value.checked_add(metrics.accepted_queue_rejected))
        .and_then(|value| value.checked_add(metrics.handshake_cancelled))
        .and_then(|value| value.checked_add(metrics.active_handshakes as u64))
        .ok_or_else(|| "handshake metric conservation overflows".to_owned())?;
    if metrics.handshake_started != handshake_terminal {
        return Err("TLS handshake metrics do not conserve".into());
    }
    if metrics.metric_contract_failures != 0 {
        return Err("TLS metric owner contract failed".into());
    }
    Ok(())
}

fn validate_caps(metrics: &TransportMetrics, plan: &LoadPlan) -> Result<(), String> {
    if metrics.peak_active_connections > plan.maximum_connections
        || metrics.peak_active_handshakes > plan.maximum_handshakes
        || metrics.peak_queued_connections > plan.accepted_queue
        || metrics.peak_active_peers > 1
    {
        return Err("TLS transport peak exceeded a configured hard cap".into());
    }
    validate_conservation(metrics)
}

fn stage_report(
    name: &'static str,
    attempts: u64,
    started: Instant,
    before: TransportMetrics,
    after: TransportMetrics,
    plan: &LoadPlan,
) -> Result<StageReport, String> {
    let daemon_accepted = delta(after.tcp_accepted, before.tcp_accepted)?;
    if daemon_accepted < plan.accepted_per_stage {
        return Err(format!(
            "stage {name} reached only {daemon_accepted} daemon accepts"
        ));
    }
    if attempts > plan.maximum_attempts_per_stage {
        return Err(format!("stage {name} exceeded its attempt boundary"));
    }
    validate_caps(&after, plan)?;
    Ok(StageReport {
        name,
        attempts,
        daemon_accepted,
        elapsed_millis: millis(started.elapsed()),
        before,
        after,
    })
}

fn next_batch(plan: &LoadPlan, attempts: u64) -> usize {
    let remaining = plan.maximum_attempts_per_stage.saturating_sub(attempts);
    usize::try_from(remaining.min(plan.actor_concurrency as u64)).unwrap_or(plan.actor_concurrency)
}

fn ensure_budget(plan: &LoadPlan, attempts: u64, deadline: Instant) -> Result<(), String> {
    if attempts >= plan.maximum_attempts_per_stage {
        return Err("TLS load actor exhausted its attempt boundary".into());
    }
    if Instant::now() >= deadline {
        return Err("TLS load stage exceeded its monotonic deadline".into());
    }
    Ok(())
}

fn delta(after: u64, before: u64) -> Result<u64, String> {
    after
        .checked_sub(before)
        .ok_or_else(|| "TLS transport counter regressed".into())
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn path_text(path: &std::path::Path) -> Result<&str, String> {
    path.to_str().ok_or_else(|| "TLS path is not UTF-8".into())
}
