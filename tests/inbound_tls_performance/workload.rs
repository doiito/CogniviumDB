use std::{
    fs,
    net::SocketAddr,
    path::Path,
    time::{Duration, Instant},
};

use cognivium_testkit::benchmark::{
    ThreadSchedstat, current_thread_schedstat, thread_schedstat_delta,
};
use http::StatusCode;
use serde::Serialize;

use super::{
    certificates::{AuthorityFixture, configuration},
    daemon::{Daemon, available_address},
    decision::{self, SeriesSummary},
    h2_client::{H2Client, H2Connector},
    plan::{PerformancePlan, RuntimePlan, Scenario},
    private_file::write_private,
    resource_monitor::{ResourceMonitor, ResourceSummary},
    resources::{PressureSnapshot, TransportMetrics, validate_resources},
};

pub const TOKEN: &str = "tls-performance-test-token";

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArmSample {
    pub scenario: Scenario,
    pub pair: usize,
    pub candidate: bool,
    pub fresh_crl: bool,
    pub reuse: bool,
    pub operations: usize,
    pub wall_ns: u64,
    pub request_latencies_ns: Vec<u64>,
    pub cpu: ThreadSchedstat,
    pub socket_count: usize,
    pub socket_port_digest: String,
    pub cpu_affinity: String,
    pub pressure_before: PressureSnapshot,
    pub pressure_after: PressureSnapshot,
    pub resources: ResourceSummary,
    pub transport_before: TransportMetrics,
    pub transport_after: TransportMetrics,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PressureObservation {
    pub scenario: Scenario,
    pub pair: usize,
    pub candidate: bool,
    pub phase: &'static str,
    pub observed: PressureSnapshot,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunOutcome {
    pub pressure_before: Option<PressureSnapshot>,
    pub pressure_after: Option<PressureSnapshot>,
    pub current_arm: Option<(Scenario, usize, bool)>,
    pub pressure_observations: Vec<PressureObservation>,
    pub arms: Vec<ArmSample>,
    pub summaries: Vec<SeriesSummary>,
}

pub async fn run(runtime: &RuntimePlan, outcome: &mut RunOutcome) -> Result<(), String> {
    let before = PressureSnapshot::capture()?;
    outcome.pressure_before = Some(before);
    if runtime.plan.certify && !before.admissible(runtime.plan.maximum_pressure_percent) {
        return Err("PRESSURE_INADMISSIBLE: preflight exceeded frozen 5% limits".into());
    }
    let authority = AuthorityFixture::new("performance", 101, 102);
    let crl = authority.fresh_non_revoking_crl();
    for scenario in Scenario::ALL {
        for pair in 0..runtime.plan.pairs {
            for candidate in PerformancePlan::order(pair) {
                outcome.current_arm = Some((scenario, pair, candidate));
                let sample = tokio::time::timeout(
                    Duration::from_secs(runtime.plan.arm_deadline_seconds),
                    run_arm(
                        runtime,
                        &authority,
                        &crl,
                        scenario,
                        pair,
                        candidate,
                        &mut outcome.pressure_observations,
                    ),
                )
                .await
                .map_err(|_| "performance arm exceeded its monotonic deadline")??;
                outcome.arms.push(sample);
                outcome.current_arm = None;
            }
        }
    }
    let after = PressureSnapshot::capture()?;
    outcome.pressure_after = Some(after);
    runtime.verify_frozen_source()?;
    if runtime.plan.certify && !after.admissible(runtime.plan.maximum_pressure_percent) {
        return Err("PRESSURE_INADMISSIBLE: final sample exceeded frozen 5% limits".into());
    }
    outcome.summaries = decision::summarize(&runtime.plan, &outcome.arms)?;
    if runtime.plan.certify
        && outcome
            .summaries
            .iter()
            .any(|summary| !summary.numeric_passed)
    {
        return Err("paired performance thresholds failed; preserve the complete report".into());
    }
    Ok(())
}

async fn run_arm(
    runtime: &RuntimePlan,
    authority: &AuthorityFixture,
    crl: &[u8],
    scenario: Scenario,
    pair: usize,
    candidate: bool,
    pressure_observations: &mut Vec<PressureObservation>,
) -> Result<ArmSample, String> {
    let root = runtime.root.join("runtime").join(format!(
        "{}-{pair}-{}",
        scenario.label(),
        u8::from(candidate)
    ));
    fs::create_dir(&root).map_err(|_| "create isolated arm root")?;
    authority.write_to(&root);
    let fresh_crl = scenario.fresh_crl(candidate);
    let reuse = scenario.reuse(candidate);
    let operations = runtime.plan.operations(scenario);
    if fresh_crl {
        write_private(&root.join("fresh-crl.pem"), crl);
    }
    let configuration_path = root.join("transport-tls.json");
    write_private(
        &configuration_path,
        &configuration(
            &root,
            1,
            "performance",
            fresh_crl.then_some("fresh-crl.pem"),
        ),
    );
    let keys = root.join("api-keys.txt");
    write_private(
        &keys,
        format!("{TOKEN}=tenant-a|subject=agent-a|allow=metrics.read").as_bytes(),
    );
    let address = available_address();
    let mut daemon = Daemon::start(&root, address, &configuration_path, &keys);
    let connector = H2Connector::new(authority.root_der(), &authority.first_client)?;
    let mut metrics = wait_ready(&mut daemon, address, &connector).await?;
    super::evidence::verify_process_program(daemon.pid(), &runtime.daemon_binary)?;

    // Warm identical fresh handshakes and application paths outside the timer.
    for _ in 0..runtime.plan.warmup_requests {
        let mut client = connector.connect(address).await?;
        checked_get(&mut client).await?;
    }
    let transport_before = wait_idle(&mut daemon, &mut metrics).await?;
    let cpu_affinity = super::evidence::cpu_affinity(daemon.pid())?;
    if cpu_affinity != super::evidence::cpu_affinity(std::process::id())? {
        return Err("daemon and measurement thread have different CPU affinity".into());
    }
    let monitor = ResourceMonitor::start(
        daemon.pid(),
        Duration::from_millis(runtime.plan.sample_interval_millis),
    )?;
    let mut retained = if reuse {
        Some(connector.connect(address).await?)
    } else {
        None
    };
    if let Some(client) = retained.as_mut() {
        for _ in 0..runtime.plan.warmup_requests {
            checked_get(client).await?;
        }
    }
    let pressure_before = PressureSnapshot::capture()?;
    pressure_observations.push(PressureObservation {
        scenario,
        pair,
        candidate,
        phase: "before",
        observed: pressure_before,
    });
    if runtime.plan.certify && !pressure_before.admissible(runtime.plan.maximum_pressure_percent) {
        return Err("PRESSURE_INADMISSIBLE: arm preflight exceeded frozen 5% limits".into());
    }
    let mut port_hasher = blake3::Hasher::new();
    let mut socket_count = 0_usize;
    let mut request_latencies_ns = Vec::with_capacity(operations);
    let cpu_before = current_thread_schedstat().map_err(|_| "read current-thread CPU baseline")?;
    let started = Instant::now();
    if let Some(client) = retained.as_mut() {
        let port = client.local_port();
        socket_count = 1;
        port_hasher.update(&port.to_le_bytes());
        for _ in 0..operations {
            let request_started = Instant::now();
            checked_get(client).await?;
            request_latencies_ns.push(nanos(request_started.elapsed())?);
            if client.local_port() != port {
                return Err("reused HTTP/2 connection changed socket identity".into());
            }
        }
    } else {
        for _ in 0..operations {
            let request_started = Instant::now();
            let port = tokio::time::timeout(Duration::from_secs(3), async {
                let mut client = connector.connect(address).await?;
                checked_get(&mut client).await?;
                Ok::<u16, String>(client.local_port())
            })
            .await
            .map_err(|_| "complete fresh connection/request deadline exceeded")??;
            port_hasher.update(&port.to_le_bytes());
            socket_count += 1;
            request_latencies_ns.push(nanos(request_started.elapsed())?);
        }
    }
    let wall_ns =
        u64::try_from(started.elapsed().as_nanos()).map_err(|_| "wall timer overflowed")?;
    let cpu = thread_schedstat_delta(
        cpu_before,
        current_thread_schedstat().map_err(|_| "read current-thread CPU outcome")?,
    )
    .map_err(|_| "current-thread CPU counters regressed")?;
    drop(retained);
    let pressure_after = PressureSnapshot::capture()?;
    pressure_observations.push(PressureObservation {
        scenario,
        pair,
        candidate,
        phase: "after",
        observed: pressure_after,
    });
    let transport_after = wait_idle(&mut daemon, &mut metrics).await?;
    transport_before.verify_connections(transport_after, socket_count as u64)?;
    let resources = monitor.finish_unchecked()?;
    super::evidence::verify_process_program(daemon.pid(), &runtime.daemon_binary)?;
    if super::evidence::cpu_affinity(daemon.pid())? != cpu_affinity {
        return Err("daemon CPU affinity changed during a measured arm".into());
    }
    validate_resources(&resources)?;
    metrics.close().await?;
    daemon.try_stop()?;
    verify_log(&daemon, &root)?;
    if runtime.plan.certify && !pressure_after.admissible(runtime.plan.maximum_pressure_percent) {
        return Err("PRESSURE_INADMISSIBLE: arm final sample exceeded frozen 5% limits".into());
    }
    Ok(ArmSample {
        scenario,
        pair,
        candidate,
        fresh_crl,
        reuse,
        operations,
        wall_ns,
        request_latencies_ns,
        cpu,
        socket_count,
        socket_port_digest: port_hasher.finalize().to_hex().to_string(),
        cpu_affinity,
        pressure_before,
        pressure_after,
        resources,
        transport_before,
        transport_after,
    })
}

fn nanos(value: Duration) -> Result<u64, String> {
    u64::try_from(value.as_nanos()).map_err(|_| "request latency overflowed".into())
}

async fn checked_get(client: &mut H2Client) -> Result<(), String> {
    let response = client.get("/metrics", Some(TOKEN)).await?;
    if response.status != StatusCode::OK {
        return Err("measured metrics request was not HTTP 200".into());
    }
    let transport = TransportMetrics::from_body(&response.json)?;
    if transport.configuration_generation != 1 || !transport.configuration_available {
        return Err("measured request observed an unavailable or different TLS generation".into());
    }
    Ok(())
}

async fn wait_ready(
    daemon: &mut Daemon,
    address: SocketAddr,
    connector: &H2Connector,
) -> Result<H2Client, String> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        daemon
            .check_running()
            .map_err(|_| "daemon exited before readiness")?;
        if let Ok(mut client) = connector.connect(address).await
            && checked_get(&mut client).await.is_ok()
        {
            return Ok(client);
        }
        if Instant::now() >= deadline {
            return Err("daemon readiness deadline exceeded".into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_idle(
    daemon: &mut Daemon,
    metrics: &mut H2Client,
) -> Result<TransportMetrics, String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        daemon
            .check_running()
            .map_err(|_| "daemon exited before resource drain")?;
        let response = metrics.get("/metrics", Some(TOKEN)).await?;
        if response.status != StatusCode::OK {
            return Err("resource drain metrics request failed".into());
        }
        let observed = TransportMetrics::from_body(&response.json)?;
        if observed.active_connections == 1
            && observed.active_handshakes == 0
            && observed.queued_connections == 0
        {
            observed.validate_idle(1)?;
            return Ok(observed);
        }
        if Instant::now() >= deadline {
            return Err("TLS connections did not drain to one metrics connection".into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn verify_log(daemon: &Daemon, root: &Path) -> Result<(), String> {
    let log = daemon.log_text();
    if [
        TOKEN,
        "spiffe://",
        "-----BEGIN",
        root.to_str().ok_or("arm root is not UTF-8")?,
    ]
    .into_iter()
    .any(|needle| log.contains(needle))
    {
        return Err("daemon log violated the performance evidence redaction contract".into());
    }
    Ok(())
}
