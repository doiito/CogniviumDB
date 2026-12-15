use std::path::Path;
use std::time::{Duration, Instant};

use cognivium_testkit::signed_token::TestIssuer;
use serde_json::Value;

use super::evidence::{Evidence, FinalContext, Phase, Sample};
use super::oidc_test_support::{
    AUDIENCE, Daemon, TlsIdp, available_address, client, configuration_with_stale, health,
    key_values, request, token, try_wait_generation, try_wait_status, write_private,
};
use super::plan::RuntimePlan;
use super::resources::{ProcessSnapshot, ProcessSummary, ProcessTracker, ticks_per_second};
use super::support::{cache_digest, unix_millis, uptime_millis};

const FIRST_CYCLE_BUDGET: Duration = Duration::from_secs(100);
const TRANSITION_TIMEOUT: Duration = Duration::from_secs(45);
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(15);
const STALE_RESTART_INTERVAL: Duration = Duration::from_secs(60 * 60);
const KEY_ROTATION_CYCLE_INTERVAL: u64 = 4;

pub async fn run(runtime: RuntimePlan) -> Result<(), String> {
    let mut evidence = Evidence::create(&runtime)?;
    let started = Instant::now();
    let outcome = match execute(&mut evidence, started).await {
        Ok(outcome) => outcome,
        Err(error) => {
            evidence.checkpoint().map_err(|sync_error| {
                format!("{error}; additionally failed to sync diagnostic evidence: {sync_error}")
            })?;
            return Err(error);
        }
    };
    scan_logs(evidence.root(), &outcome.markers)?;
    evidence.finalize(
        FinalContext {
            passed: true,
            failure: None,
            elapsed_millis: millis(started.elapsed()),
            completed_cycles: outcome.completed_cycles,
            process_summaries: outcome.process_summaries,
        },
        &outcome.markers,
    )
}

struct ExecutionOutcome {
    completed_cycles: u64,
    process_summaries: Vec<ProcessSummary>,
    markers: Vec<String>,
}

#[derive(Clone, Copy)]
struct ExpectedProbe {
    phase: Phase,
    authorization: u16,
    readiness: u16,
    include_cache: bool,
}

impl ExpectedProbe {
    const fn new(phase: Phase, authorization: u16, readiness: u16) -> Self {
        Self {
            phase,
            authorization,
            readiness,
            include_cache: false,
        }
    }

    const fn with_cache(mut self) -> Self {
        self.include_cache = true;
        self
    }
}

struct Observer<'a> {
    evidence: &'a mut Evidence,
    client: reqwest::Client,
    started: Instant,
    last_monotonic_millis: Option<u64>,
    last_wall_millis: Option<u64>,
    last_uptime_millis: Option<u64>,
    process_segment: u64,
    process: ProcessTracker,
    process_summaries: Vec<ProcessSummary>,
    clock_ticks: u64,
}

impl<'a> Observer<'a> {
    fn new(evidence: &'a mut Evidence, daemon: &Daemon, started: Instant) -> Result<Self, String> {
        let clock_ticks = ticks_per_second()?;
        let snapshot = ProcessSnapshot::capture(daemon.pid()).map_err(|error| error.to_string())?;
        Ok(Self {
            evidence,
            client: client(),
            started,
            last_monotonic_millis: None,
            last_wall_millis: None,
            last_uptime_millis: None,
            process_segment: 0,
            process: ProcessTracker::new(snapshot, clock_ticks)?,
            process_summaries: Vec::new(),
            clock_ticks,
        })
    }

    async fn observe(
        &mut self,
        daemon: &mut Daemon,
        idp: &TlsIdp,
        issuer: &TestIssuer,
        expected: ExpectedProbe,
    ) -> Result<Value, String> {
        let expectations = [(expected.authorization, expected.phase)];
        self.observe_allowed(
            daemon,
            idp,
            issuer,
            &expectations,
            Some(expected.readiness),
            expected.include_cache,
        )
        .await
        .map(|(body, _)| body)
    }

    async fn observe_allowed(
        &mut self,
        daemon: &mut Daemon,
        idp: &TlsIdp,
        issuer: &TestIssuer,
        expectations: &[(u16, Phase)],
        expected_readiness: Option<u16>,
        include_cache: bool,
    ) -> Result<(Value, u16), String> {
        daemon.wait_for_exit_check().await;
        let credential = token(issuer, "wall-clock-soak-agent");
        let authorization = request(&self.client, daemon.address(), credential.expose()).await;
        let readiness = health(&self.client, daemon.address(), "ready").await;
        let liveness = health(&self.client, daemon.address(), "live").await;
        let phase = expectations
            .iter()
            .find_map(|(status, phase)| (*status == authorization.status).then_some(*phase))
            .ok_or_else(|| format!("unexpected authorization status {}", authorization.status))?;
        let expected_readiness = expected_readiness.unwrap_or(authorization.status);
        if readiness.status != expected_readiness || liveness.status != 200 {
            return Err(format!(
                "phase {} expected authorization/readiness/liveness {}/{}/200, got {}/{}/{}",
                phase.name(),
                authorization.status,
                expected_readiness,
                authorization.status,
                readiness.status,
                liveness.status
            ));
        }
        let maximum_latency_ns = self
            .evidence
            .plan()
            .maximum_response_latency_millis
            .saturating_mul(1_000_000);
        if [
            authorization.latency_ns,
            readiness.latency_ns,
            liveness.latency_ns,
        ]
        .into_iter()
        .any(|latency| latency > maximum_latency_ns)
        {
            return Err(format!(
                "phase {} probe exceeded hard timeout",
                phase.name()
            ));
        }
        let monotonic_millis = millis(self.started.elapsed());
        let wall_unix_millis = unix_millis()?;
        let uptime = uptime_millis()?;
        self.check_clocks(monotonic_millis, wall_unix_millis, uptime)?;
        let process = ProcessSnapshot::capture(daemon.pid()).map_err(|error| error.to_string())?;
        self.process.observe(process, self.evidence.plan())?;
        let cache = include_cache
            .then(|| cache_digest(&self.evidence.root().join("oidc-cache")))
            .transpose()?;
        self.evidence.append(Sample {
            sequence: 0,
            process_segment: self.process_segment,
            phase,
            monotonic_millis,
            wall_unix_millis,
            uptime_millis: uptime,
            authorization_status: authorization.status,
            readiness_status: readiness.status,
            liveness_status: liveness.status,
            authorization_latency_ns: authorization.latency_ns,
            readiness_latency_ns: readiness.latency_ns,
            liveness_latency_ns: liveness.latency_ns,
            idp_requests: idp.request_counts(),
            process,
            cache,
        })?;
        Ok((authorization.body, authorization.status))
    }

    async fn observe_for(
        &mut self,
        daemon: &mut Daemon,
        idp: &TlsIdp,
        issuer: &TestIssuer,
        expected: ExpectedProbe,
        duration: Duration,
    ) -> Result<(), String> {
        let deadline = Instant::now() + duration;
        loop {
            self.observe(daemon, idp, issuer, expected).await?;
            let now = Instant::now();
            if now >= deadline {
                return Ok(());
            }
            tokio::time::sleep(
                Duration::from_millis(self.evidence.plan().sample_interval_millis)
                    .min(deadline.saturating_duration_since(now)),
            )
            .await;
        }
    }

    async fn wait_for_conditional(
        &mut self,
        daemon: &mut Daemon,
        idp: &TlsIdp,
        issuer: &TestIssuer,
    ) -> Result<(), String> {
        let deadline = Instant::now() + TRANSITION_TIMEOUT;
        let baseline = self
            .observe(
                daemon,
                idp,
                issuer,
                ExpectedProbe::new(Phase::Conditional, 200, 200),
            )
            .await?;
        let baseline_discovery = metric(&baseline, "oidcDiscoveryNotModified")?;
        let baseline_jwks = metric(&baseline, "oidcJwksNotModified")?;
        let baseline_refresh = metric(&baseline, "oidcRefreshSuccesses")?;
        let baseline_publication = metric(&baseline, "oidcCachePublications")?;
        loop {
            tokio::time::sleep(Duration::from_millis(
                self.evidence.plan().sample_interval_millis,
            ))
            .await;
            let body = self
                .observe(
                    daemon,
                    idp,
                    issuer,
                    ExpectedProbe::new(Phase::Conditional, 200, 200),
                )
                .await?;
            if metric(&body, "oidcDiscoveryNotModified")? > baseline_discovery
                && metric(&body, "oidcJwksNotModified")? > baseline_jwks
                && metric(&body, "oidcRefreshSuccesses")? > baseline_refresh
                && metric(&body, "oidcCachePublications")? > baseline_publication
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err("conditional OIDC revalidation timed out".to_owned());
            }
        }
    }

    async fn wait_for_stale(
        &mut self,
        daemon: &mut Daemon,
        idp: &TlsIdp,
        issuer: &TestIssuer,
    ) -> Result<(), String> {
        let deadline = Instant::now() + TRANSITION_TIMEOUT;
        loop {
            let expectations = [(200, Phase::OutageFresh), (503, Phase::OutageStale)];
            let (_, status) = self
                .observe_allowed(daemon, idp, issuer, &expectations, None, false)
                .await?;
            match status {
                200 => {}
                503 => {
                    self.observe(
                        daemon,
                        idp,
                        issuer,
                        ExpectedProbe::new(Phase::OutageStale, 503, 503).with_cache(),
                    )
                    .await?;
                    return Ok(());
                }
                _ => unreachable!("observe_allowed rejects statuses outside expectations"),
            }
            if Instant::now() >= deadline {
                return Err("OIDC stale failure-close transition timed out".to_owned());
            }
            tokio::time::sleep(Duration::from_millis(
                self.evidence.plan().sample_interval_millis,
            ))
            .await;
        }
    }

    fn finish_process(&mut self) -> Result<(), String> {
        let replacement = ProcessTracker::new(self.process.latest(), self.clock_ticks)?;
        let previous = std::mem::replace(&mut self.process, replacement);
        self.process_summaries
            .push(previous.finish(self.evidence.plan())?);
        Ok(())
    }

    fn restart_process(&mut self, daemon: &Daemon) -> Result<(), String> {
        let snapshot = ProcessSnapshot::capture(daemon.pid()).map_err(|error| error.to_string())?;
        self.process = ProcessTracker::new(snapshot, self.clock_ticks)?;
        self.process_segment = self
            .process_segment
            .checked_add(1)
            .ok_or_else(|| "process segment overflow".to_owned())?;
        Ok(())
    }

    fn complete(mut self) -> Result<Vec<ProcessSummary>, String> {
        self.process_summaries
            .push(self.process.finish(self.evidence.plan())?);
        Ok(self.process_summaries)
    }

    fn check_clocks(&mut self, monotonic: u64, wall: u64, uptime: u64) -> Result<(), String> {
        if let (Some(previous_monotonic), Some(previous_wall), Some(previous_uptime)) = (
            self.last_monotonic_millis,
            self.last_wall_millis,
            self.last_uptime_millis,
        ) {
            let monotonic_delta = monotonic
                .checked_sub(previous_monotonic)
                .ok_or_else(|| "monotonic clock regressed".to_owned())?;
            let wall_delta = wall
                .checked_sub(previous_wall)
                .ok_or_else(|| "wall clock regressed".to_owned())?;
            let uptime_delta = uptime
                .checked_sub(previous_uptime)
                .ok_or_else(|| "kernel uptime regressed".to_owned())?;
            if monotonic_delta > self.evidence.plan().maximum_sample_gap_millis {
                return Err("sample gap exceeded the plan".to_owned());
            }
            if monotonic_delta.abs_diff(wall_delta) > 5_000
                || monotonic_delta.abs_diff(uptime_delta) > 5_000
            {
                return Err("wall, monotonic and uptime clocks diverged".to_owned());
            }
        }
        self.last_monotonic_millis = Some(monotonic);
        self.last_wall_millis = Some(wall);
        self.last_uptime_millis = Some(uptime);
        Ok(())
    }
}

async fn execute(evidence: &mut Evidence, started: Instant) -> Result<ExecutionOutcome, String> {
    let root = evidence.root().to_owned();
    let idp = TlsIdp::start().await;
    let mut current = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "oidc-soak-key-1");
    let unknown = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "oidc-soak-unknown");
    idp.set_jwks(key_values(&[&current]));
    write_private(&root.join("ca.pem"), idp.ca_pem().as_bytes());
    let configuration_path = root.join("oidc.json");
    let mut epoch = 1_u64;
    write_private(
        &configuration_path,
        &configuration_with_stale(&idp, &root, epoch, 45),
    );
    let mut daemon = Daemon::start_with_paths(
        &root.join("data"),
        &root.join("logs"),
        available_address(),
        &configuration_path,
        "daemon-000000",
    );
    let bootstrap_token = token(&current, "wall-clock-soak-agent");
    try_wait_status(
        &mut daemon,
        &client(),
        bootstrap_token.expose(),
        200,
        Duration::from_secs(30),
    )
    .await?;
    let mut observer = Observer::new(evidence, &daemon, started)?;
    observer
        .observe(
            &mut daemon,
            &idp,
            &current,
            ExpectedProbe::new(Phase::Bootstrap, 200, 200).with_cache(),
        )
        .await?;
    let deadline = started + Duration::from_secs(observer.evidence.plan().duration_seconds);
    let mut completed_cycles = 0_u64;
    let mut daemon_ordinal = 1_u64;
    let mut last_stale_restart = started;

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if completed_cycles > 0 && remaining < FIRST_CYCLE_BUDGET {
            observer
                .observe_for(
                    &mut daemon,
                    &idp,
                    &current,
                    ExpectedProbe::new(Phase::Stable, 200, 200),
                    remaining,
                )
                .await?;
            break;
        }

        observer
            .wait_for_conditional(&mut daemon, &idp, &current)
            .await?;
        let cache_before_outage = cache_digest(&root.join("oidc-cache"))?;
        let unknown_before = idp.request_count();
        let unknown_token = token(&unknown, "wall-clock-soak-unknown");
        let unknown_result =
            request(&observer.client, daemon.address(), unknown_token.expose()).await;
        if unknown_result.status != 401 {
            return Err(format!(
                "unknown key expected 401, got {}",
                unknown_result.status
            ));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        if idp.request_count() != unknown_before {
            return Err("unknown key triggered an OIDC fetch".to_owned());
        }

        let outage_started = Instant::now();
        let outage_requests = idp.request_count();
        idp.set_unavailable(true);
        observer
            .observe(
                &mut daemon,
                &idp,
                &current,
                ExpectedProbe::new(Phase::OutageFresh, 200, 200).with_cache(),
            )
            .await?;
        observer.wait_for_stale(&mut daemon, &idp, &current).await?;
        if cache_digest(&root.join("oidc-cache"))? != cache_before_outage {
            return Err("OIDC cache changed while the IdP was unavailable".to_owned());
        }
        observer
            .observe_for(
                &mut daemon,
                &idp,
                &current,
                ExpectedProbe::new(Phase::FailedClosedHold, 503, 503),
                Duration::from_secs(3),
            )
            .await?;
        if should_restart_stale(completed_cycles, last_stale_restart.elapsed()) {
            observer.finish_process()?;
            daemon.stop();
            daemon = Daemon::start_with_paths(
                &root.join("data"),
                &root.join("logs"),
                available_address(),
                &configuration_path,
                &format!("daemon-{daemon_ordinal:06}"),
            );
            daemon_ordinal = daemon_ordinal
                .checked_add(1)
                .ok_or_else(|| "daemon ordinal overflow".to_owned())?;
            let stale_token = token(&current, "wall-clock-soak-agent");
            try_wait_status(
                &mut daemon,
                &observer.client,
                stale_token.expose(),
                503,
                Duration::from_secs(30),
            )
            .await?;
            observer.restart_process(&daemon)?;
            observer
                .observe(
                    &mut daemon,
                    &idp,
                    &current,
                    ExpectedProbe::new(Phase::RestartStale, 503, 503).with_cache(),
                )
                .await?;
            if cache_digest(&root.join("oidc-cache"))? != cache_before_outage {
                return Err("OIDC cache changed across stale daemon restart".to_owned());
            }
            last_stale_restart = Instant::now();
        }
        let outage_elapsed = outage_started.elapsed().as_secs().saturating_add(1);
        let outage_fetches = idp.request_count().saturating_sub(outage_requests);
        if outage_fetches > outage_elapsed.saturating_mul(2).saturating_add(20) {
            return Err("OIDC outage request amplification exceeded the bound".to_owned());
        }

        idp.set_unavailable(false);
        let recovery_token = token(&current, "wall-clock-soak-agent");
        try_wait_status(
            &mut daemon,
            &observer.client,
            recovery_token.expose(),
            200,
            RECOVERY_TIMEOUT,
        )
        .await?;
        observer
            .observe(
                &mut daemon,
                &idp,
                &current,
                ExpectedProbe::new(Phase::Recovery, 200, 200).with_cache(),
            )
            .await?;

        if should_rotate_keys(completed_cycles) {
            let next_generation = completed_cycles.saturating_add(2);
            let next = TestIssuer::random_for(
                next_generation,
                idp.issuer(),
                AUDIENCE,
                format!("oidc-soak-key-{next_generation}"),
            );
            idp.set_jwks(key_values(&[&current, &next]));
            epoch = epoch
                .checked_add(1)
                .ok_or_else(|| "policy epoch overflow".to_owned())?;
            write_private(
                &configuration_path,
                &configuration_with_stale(&idp, &root, epoch, 45),
            );
            let next_token = token(&next, "wall-clock-soak-next-agent");
            try_wait_generation(
                &mut daemon,
                &observer.client,
                next_token.expose(),
                epoch,
                RECOVERY_TIMEOUT,
            )
            .await?;
            observer
                .observe(
                    &mut daemon,
                    &idp,
                    &next,
                    ExpectedProbe::new(Phase::KeyOverlap, 200, 200).with_cache(),
                )
                .await?;
            let current_token = token(&current, "wall-clock-soak-current-agent");
            if request(&observer.client, daemon.address(), current_token.expose())
                .await
                .status
                != 200
            {
                return Err("overlap did not preserve the current key".to_owned());
            }

            idp.set_jwks(key_values(&[&next]));
            epoch = epoch
                .checked_add(1)
                .ok_or_else(|| "policy epoch overflow".to_owned())?;
            write_private(
                &configuration_path,
                &configuration_with_stale(&idp, &root, epoch, 45),
            );
            let next_token = token(&next, "wall-clock-soak-next-agent");
            try_wait_generation(
                &mut daemon,
                &observer.client,
                next_token.expose(),
                epoch,
                RECOVERY_TIMEOUT,
            )
            .await?;
            if request(&observer.client, daemon.address(), current_token.expose())
                .await
                .status
                != 401
            {
                return Err("retired OIDC key remained authorized".to_owned());
            }
            observer
                .observe(
                    &mut daemon,
                    &idp,
                    &next,
                    ExpectedProbe::new(Phase::KeyRetired, 200, 200).with_cache(),
                )
                .await?;
            current = next;
        }
        completed_cycles = completed_cycles
            .checked_add(1)
            .ok_or_else(|| "completed cycle count overflow".to_owned())?;

        if Instant::now() >= deadline {
            break;
        }
    }

    observer
        .observe(
            &mut daemon,
            &idp,
            &current,
            ExpectedProbe::new(Phase::Stable, 200, 200).with_cache(),
        )
        .await?;
    let process_summaries = observer.complete()?;
    daemon.stop();
    let markers = vec![
        root.to_string_lossy().into_owned(),
        idp.issuer(),
        "private-key-marker".to_owned(),
    ];
    Ok(ExecutionOutcome {
        completed_cycles,
        process_summaries,
        markers,
    })
}

fn scan_logs(root: &Path, markers: &[String]) -> Result<(), String> {
    let directory = root.join("logs");
    let mut entries = std::fs::read_dir(&directory)
        .map_err(|error| format!("read daemon logs: {error}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    entries.sort_by_key(std::fs::DirEntry::file_name);
    for entry in entries {
        let metadata = entry.metadata().map_err(|error| error.to_string())?;
        if !metadata.is_file() || metadata.len() > 2 * 1024 * 1024 {
            return Err("daemon log type or size exceeded the bound".to_owned());
        }
        let bytes = std::fs::read(entry.path()).map_err(|error| error.to_string())?;
        let text = std::str::from_utf8(&bytes).map_err(|_| "daemon log is not UTF-8".to_owned())?;
        if text.contains("eyJhbGci")
            || text.contains("Authorization:")
            || text.contains("Bearer ")
            || markers
                .iter()
                .filter(|marker| !marker.is_empty())
                .any(|marker| text.contains(marker))
        {
            return Err("daemon log contains a secret or private marker".to_owned());
        }
    }
    Ok(())
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn metric(body: &Value, name: &str) -> Result<u64, String> {
    body["authorization"][name]
        .as_u64()
        .ok_or_else(|| format!("authorization metric {name} is missing or invalid"))
}

fn should_restart_stale(completed_cycles: u64, elapsed: Duration) -> bool {
    completed_cycles == 0 || elapsed >= STALE_RESTART_INTERVAL
}

fn should_rotate_keys(completed_cycles: u64) -> bool {
    completed_cycles == 0
        || completed_cycles
            .saturating_add(1)
            .is_multiple_of(KEY_ROTATION_CYCLE_INTERVAL)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_run_cadence_preserves_long_lived_processes_and_periodic_rotation() {
        assert!(should_restart_stale(0, Duration::ZERO));
        assert!(!should_restart_stale(1, Duration::from_secs(3_599)));
        assert!(should_restart_stale(1, STALE_RESTART_INTERVAL));

        assert!(should_rotate_keys(0));
        assert!(!should_rotate_keys(1));
        assert!(!should_rotate_keys(2));
        assert!(should_rotate_keys(3));
        assert!(!should_rotate_keys(4));
    }
}
