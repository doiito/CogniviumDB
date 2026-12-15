use std::error::Error;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cognivium_auth_token::{SignatureAlgorithmRegistry, TrustSnapshot};
use cognivium_oidc_jwks::{
    CacheRecord, CacheStore, CacheTrustState, FreshnessWindow, InstrumentedOidcFetch,
    MAXIMUM_CA_BYTES, MAXIMUM_CONFIG_BYTES, OidcConfig, OidcErrorKind, OidcFetch, OidcMetricSink,
    ProductionOidcFetch, RefreshBackoff, RefreshCoordinator,
};
use cogniviumdb::api::{
    AuthorizationDenial, AuthorizationMetrics, AuthorizationObservation, AuthorizationProvider,
    AuthorizedPrincipal, ReloadableAuthorizer, RequestSecurityContext, SharedAuthorizer,
    SignedTokenMetricSink, SignedTokenOptions, SignedTokenProvider,
};
use tracing::{info, warn};

use crate::secret_file::{
    PrivateFileIdentity, inspect_private_configuration, read_private_bytes,
    read_private_json_configuration,
};

const CONFIGURATION_LABEL: &str = "OIDC authorization configuration file";
const CA_LABEL: &str = "OIDC additional root CA file";
const MINIMUM_POLL_INTERVAL: Duration = Duration::from_millis(250);
const MAXIMUM_POLL_INTERVAL: Duration = Duration::from_secs(300);

pub(super) struct PreparedOidcAuthorization {
    authorizer: SharedAuthorizer,
    policy_generation: u64,
    issuer_count: usize,
    startup_from_cache: bool,
    metrics: Arc<OidcMetricSink>,
    reload: Option<ReloadPlan>,
}

impl PreparedOidcAuthorization {
    pub(super) async fn prepare(
        path: PathBuf,
        configuration_poll_interval: Duration,
    ) -> Result<Self, Box<dyn Error>> {
        if !(MINIMUM_POLL_INTERVAL..=MAXIMUM_POLL_INTERVAL).contains(&configuration_poll_interval) {
            return Err(boxed("OIDC configuration poll interval is out of bounds"));
        }
        let algorithms = Arc::new(SignatureAlgorithmRegistry::production()?);
        let metrics = Arc::new(OidcMetricSink::default());
        let source = load_source(path, &algorithms, &metrics)?;
        let issuer_count = source.config.issuers().len();
        let mut store = CacheStore::open_or_create(source.config.network().cache_directory())?;
        let now = unix_seconds()?;
        let current = store.current().cloned();
        let cached = restore_cache(current.as_ref(), &source.config, now, &algorithms)?;
        let signed_metrics = Arc::new(SignedTokenMetricSink::default());
        let (trust, initial_delay, startup_from_cache, startup_available) = match cached {
            Some(RestoredCache::Fresh(trust)) => (trust, Duration::ZERO, true, true),
            Some(RestoredCache::Stale(trust)) => (trust, Duration::ZERO, true, false),
            None => {
                validate_transition(current.as_ref(), &source.config, store.root())?;
                metrics.refresh_started();
                let round = source
                    .coordinator
                    .refresh(&source.config, current.as_ref(), now)
                    .await
                    .inspect_err(|_| {
                        metrics.refresh_failed(1);
                    })?;
                let initial_delay = round.revalidate_after();
                let (record, trust) = round.into_prepared().into_parts();
                let changed = current
                    .as_ref()
                    .is_none_or(|prior| prior.semantic_digest() != record.semantic_digest());
                if let Err(error) = store.publish(&record) {
                    metrics.cache_failed();
                    return Err(Box::new(error));
                }
                metrics.cache_published();
                metrics.refresh_succeeded(
                    record.policy_generation(),
                    record.validated_at_unix_seconds(),
                    changed,
                );
                (trust.into_snapshot(), initial_delay, false, true)
            }
        };
        let initial_validated_at = store
            .current()
            .ok_or_else(|| boxed("OIDC cache is empty after startup preparation"))?
            .validated_at_unix_seconds();
        if startup_from_cache {
            metrics.initialize(policy_generation_of(&trust), initial_validated_at);
        }
        let freshness = startup_available
            .then(|| {
                FreshnessWindow::open(
                    initial_validated_at,
                    now,
                    source.config.refresh().stale_if_error(),
                )
            })
            .transpose()?;
        let provider = signed_authorizer(trust, signed_metrics.clone())?;
        let policy_generation = provider.policy_generation();
        let controller = Arc::new(ReloadableAuthorizer::new(provider)?);
        if !startup_available && !controller.mark_unavailable() {
            return Err(boxed("OIDC stale cache could not be marked unavailable"));
        }
        let authorizer: SharedAuthorizer = Arc::new(OidcMetricsAuthorizer {
            controller: controller.clone(),
            metrics: metrics.clone(),
        });
        metrics.set_available(startup_available);
        Ok(Self {
            authorizer,
            policy_generation,
            issuer_count,
            startup_from_cache,
            metrics: metrics.clone(),
            reload: Some(ReloadPlan {
                controller,
                algorithms,
                signed_metrics,
                metrics,
                source,
                store: Arc::new(Mutex::new(store)),
                freshness,
                freshness_started: Instant::now(),
                configuration_poll_interval,
                initial_delay,
            }),
        })
    }

    pub(super) fn authorizer(&self) -> SharedAuthorizer {
        self.authorizer.clone()
    }

    pub(super) const fn policy_generation(&self) -> u64 {
        self.policy_generation
    }

    pub(super) const fn issuer_count(&self) -> usize {
        self.issuer_count
    }

    pub(super) const fn startup_from_cache(&self) -> bool {
        self.startup_from_cache
    }

    pub(super) fn metrics(&self) -> Arc<OidcMetricSink> {
        self.metrics.clone()
    }

    pub(super) fn spawn_reload(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        self.reload.take().map(ReloadPlan::spawn)
    }
}

struct OidcMetricsAuthorizer {
    controller: Arc<ReloadableAuthorizer>,
    metrics: Arc<OidcMetricSink>,
}

impl fmt::Debug for OidcMetricsAuthorizer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OidcMetricsAuthorizer")
            .field("policy_generation", &self.controller.policy_generation())
            .field("available", &self.controller.is_available())
            .finish_non_exhaustive()
    }
}

impl AuthorizationProvider for OidcMetricsAuthorizer {
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        self.controller.query_identity_epoch()
    }
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
        self.controller.authorize(credential, context, now_ms)
    }

    fn authorize_pair(
        &self,
        initiator: &[u8],
        approver: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<(AuthorizedPrincipal, AuthorizedPrincipal), AuthorizationDenial> {
        self.controller
            .authorize_pair(initiator, approver, context, now_ms)
    }

    fn policy_generation(&self) -> u64 {
        self.controller.policy_generation()
    }

    fn is_available(&self) -> bool {
        self.controller.is_available()
    }

    fn metrics(&self) -> AuthorizationMetrics {
        let mut output = self.controller.metrics();
        let remote = self.metrics.snapshot();
        output.oidc_discovery_attempts = remote.discovery_attempts;
        output.oidc_discovery_successes = remote.discovery_successes;
        output.oidc_discovery_not_modified = remote.discovery_not_modified;
        output.oidc_discovery_failures = remote.discovery_failures;
        output.oidc_jwks_attempts = remote.jwks_attempts;
        output.oidc_jwks_successes = remote.jwks_successes;
        output.oidc_jwks_not_modified = remote.jwks_not_modified;
        output.oidc_jwks_failures = remote.jwks_failures;
        output.oidc_fetch_latency_micros = remote.fetch_latency_micros;
        output.oidc_fetch_latency_buckets = remote.fetch_latency_buckets;
        output.oidc_refresh_attempts = remote.refresh_attempts;
        output.oidc_refresh_successes = remote.refresh_successes;
        output.oidc_refresh_failures = remote.refresh_failures;
        output.oidc_cache_publications = remote.cache_publications;
        output.oidc_cache_failures = remote.cache_failures;
        output.oidc_semantic_changes = remote.semantic_changes;
        output.oidc_validated_at_unix_seconds = remote.validated_at_unix_seconds;
        output.oidc_consecutive_failures = remote.consecutive_failures;
        output
    }

    fn observe(&self, observation: AuthorizationObservation) {
        self.controller.observe(observation);
    }
}

struct ReloadPlan {
    controller: Arc<ReloadableAuthorizer>,
    algorithms: Arc<SignatureAlgorithmRegistry>,
    signed_metrics: Arc<SignedTokenMetricSink>,
    metrics: Arc<OidcMetricSink>,
    source: SourceState,
    store: Arc<Mutex<CacheStore>>,
    freshness: Option<FreshnessWindow>,
    freshness_started: Instant,
    configuration_poll_interval: Duration,
    initial_delay: Duration,
}

impl ReloadPlan {
    fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(self.run())
    }

    async fn run(mut self) {
        let mut next_refresh = Instant::now() + self.initial_delay;
        let mut next_source_poll = Instant::now() + self.configuration_poll_interval;
        let mut backoff = RefreshBackoff::new();
        let mut source_invalid = false;
        loop {
            let now = Instant::now();
            let stale_delay = self.remaining_freshness();
            if stale_delay.is_none() {
                self.fail_closed("stale_deadline");
            }
            let wake = if source_invalid {
                next_source_poll
            } else {
                stale_delay.map(|delay| now + delay).map_or_else(
                    || next_refresh.min(next_source_poll),
                    |stale_wake| next_refresh.min(next_source_poll).min(stale_wake),
                )
            };
            tokio::time::sleep_until(tokio::time::Instant::from_std(wake)).await;

            if Instant::now() >= next_source_poll {
                match self.poll_source(source_invalid).await {
                    Ok(SourcePoll::Unchanged) => {}
                    Ok(SourcePoll::Equivalent(candidate)) => {
                        self.source = candidate;
                        if source_invalid {
                            next_refresh = Instant::now();
                        }
                        source_invalid = false;
                    }
                    Ok(SourcePoll::Changed(candidate)) => {
                        if self.accept_source(candidate).is_ok() {
                            self.fail_closed("local_source_changed");
                            source_invalid = false;
                            backoff.reset();
                            next_refresh = Instant::now();
                        } else {
                            source_invalid = true;
                            self.fail_closed("local_source_invalid");
                        }
                    }
                    Err(()) => {
                        source_invalid = true;
                        self.fail_closed("local_source_invalid");
                    }
                }
                next_source_poll = Instant::now() + self.configuration_poll_interval;
            }

            if source_invalid {
                continue;
            }
            if self.remaining_freshness().is_none() {
                self.fail_closed("stale_deadline");
            }
            if Instant::now() < next_refresh {
                continue;
            }

            self.metrics.refresh_started();
            match self.refresh_once().await {
                Ok(delay) => {
                    backoff.reset();
                    next_refresh = Instant::now() + delay;
                }
                Err(RuntimeFailure::Remote(kind)) => {
                    let remaining = self.remaining_freshness().unwrap_or_else(|| {
                        self.fail_closed("stale_deadline");
                        self.source.config.refresh().failure_backoff_maximum()
                    });
                    let delay = backoff
                        .fail(
                            self.source.config.refresh(),
                            self.source.config.semantic_digest(),
                            remaining,
                        )
                        .unwrap_or_else(|| {
                            self.fail_closed("stale_deadline");
                            self.source.config.refresh().failure_backoff_maximum()
                        });
                    self.metrics.refresh_failed(backoff.consecutive_failures());
                    warn!(
                        ?kind,
                        retry_millis = delay.as_millis(),
                        "OIDC refresh failed"
                    );
                    next_refresh = Instant::now() + delay;
                }
                Err(RuntimeFailure::Fatal(reason)) => {
                    self.metrics.cache_failed();
                    self.fail_closed(reason);
                    warn!(
                        reason,
                        "OIDC refresh stopped after a local integrity failure"
                    );
                    return;
                }
            }
        }
    }

    async fn poll_source(&self, force: bool) -> Result<SourcePoll, ()> {
        let prior = self.source.identity_view();
        let algorithms = self.algorithms.clone();
        let metrics = self.metrics.clone();
        tokio::task::spawn_blocking(move || poll_source(&prior, force, &algorithms, &metrics))
            .await
            .map_err(|_| ())?
    }

    fn accept_source(&mut self, candidate: SourceState) -> Result<(), ()> {
        let store = self.store.lock().map_err(|_| ())?;
        validate_transition(store.current(), &candidate.config, store.root()).map_err(|_| ())?;
        drop(store);
        self.source = candidate;
        Ok(())
    }

    async fn refresh_once(&mut self) -> Result<Duration, RuntimeFailure> {
        let previous = self
            .store
            .lock()
            .map_err(|_| RuntimeFailure::Fatal("cache_lock"))?
            .current()
            .cloned();
        let validated_at = unix_seconds().map_err(|_| RuntimeFailure::Fatal("system_clock"))?;
        let config = self.source.config.clone();
        let coordinator = self.source.coordinator.clone();
        let refresh = coordinator.refresh(&config, previous.as_ref(), validated_at);
        tokio::pin!(refresh);
        let result = match self.remaining_freshness() {
            Some(remaining) => tokio::select! {
                result = &mut refresh => result,
                () = tokio::time::sleep(remaining) => {
                    self.fail_closed("stale_deadline");
                    refresh.await
                }
            },
            None => {
                self.fail_closed("stale_deadline");
                refresh.await
            }
        };
        let round = result.map_err(|error| classify(error.kind()))?;
        let revalidate_after = round.revalidate_after();
        let (record, trust) = round.into_prepared().into_parts();
        let changed = previous
            .as_ref()
            .is_none_or(|prior| prior.semantic_digest() != record.semantic_digest());
        self.publish(record.clone()).await?;
        let candidate = signed_authorizer(trust.into_snapshot(), self.signed_metrics.clone())
            .map_err(|_| RuntimeFailure::Fatal("provider_construction"))?;
        if changed {
            self.controller
                .activate(candidate)
                .map_err(|_| RuntimeFailure::Fatal("provider_generation"))?;
        } else if self.controller.recover_same_snapshot() {
            info!(
                policy_generation = record.policy_generation(),
                "OIDC authorization availability recovered"
            );
        }
        self.freshness = Some(
            FreshnessWindow::open(
                record.validated_at_unix_seconds(),
                validated_at,
                self.source.config.refresh().stale_if_error(),
            )
            .map_err(|_| RuntimeFailure::Fatal("freshness_window"))?,
        );
        self.freshness_started = Instant::now();
        self.metrics.cache_published();
        self.metrics.refresh_succeeded(
            record.policy_generation(),
            record.validated_at_unix_seconds(),
            changed,
        );
        info!(
            policy_generation = record.policy_generation(),
            semantic_changed = changed,
            "OIDC authorization trust revalidated"
        );
        Ok(revalidate_after)
    }

    async fn publish(&self, record: CacheRecord) -> Result<(), RuntimeFailure> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            store
                .lock()
                .map_err(|_| RuntimeFailure::Fatal("cache_lock"))?
                .publish(&record)
                .map_err(|_| RuntimeFailure::Fatal("cache_publication"))
        })
        .await
        .map_err(|_| RuntimeFailure::Fatal("cache_task"))?
    }

    fn remaining_freshness(&self) -> Option<Duration> {
        let now = unix_seconds().ok()?;
        self.freshness
            .as_ref()?
            .remaining(now, self.freshness_started.elapsed())
    }

    fn fail_closed(&self, reason: &'static str) {
        self.metrics.set_available(false);
        if self.controller.mark_unavailable() {
            warn!(
                reason,
                policy_generation = self.controller.policy_generation(),
                "OIDC authorization failed closed"
            );
        }
    }
}

struct SourceState {
    path: PathBuf,
    identity: PrivateFileIdentity,
    content_digest: [u8; 32],
    ca: Option<CaState>,
    config: OidcConfig,
    coordinator: Arc<RefreshCoordinator>,
}

impl SourceState {
    fn identity_view(&self) -> SourceIdentity {
        SourceIdentity {
            path: self.path.clone(),
            identity: self.identity.clone(),
            content_digest: self.content_digest,
            ca_path: self.ca.as_ref().map(|ca| ca.path.clone()),
            ca_identity: self.ca.as_ref().map(|ca| ca.identity.clone()),
            ca_digest: self.ca.as_ref().map(|ca| ca.content_digest),
        }
    }
}

struct CaState {
    path: PathBuf,
    identity: PrivateFileIdentity,
    content_digest: [u8; 32],
}

#[derive(Clone)]
struct SourceIdentity {
    path: PathBuf,
    identity: PrivateFileIdentity,
    content_digest: [u8; 32],
    ca_path: Option<PathBuf>,
    ca_identity: Option<PrivateFileIdentity>,
    ca_digest: Option<[u8; 32]>,
}

enum SourcePoll {
    Unchanged,
    Equivalent(SourceState),
    Changed(SourceState),
}

fn poll_source(
    prior: &SourceIdentity,
    force: bool,
    algorithms: &Arc<SignatureAlgorithmRegistry>,
    metrics: &Arc<OidcMetricSink>,
) -> Result<SourcePoll, ()> {
    let identity = inspect_private_configuration(
        &prior.path,
        CONFIGURATION_LABEL,
        MAXIMUM_CONFIG_BYTES as u64,
    )
    .map_err(|_| ())?;
    if force || identity != prior.identity {
        let candidate = load_source(prior.path.clone(), algorithms, metrics).map_err(|_| ())?;
        return if candidate.content_digest == prior.content_digest
            && candidate.ca.as_ref().map(|ca| ca.content_digest) == prior.ca_digest
        {
            Ok(SourcePoll::Equivalent(candidate))
        } else {
            Ok(SourcePoll::Changed(candidate))
        };
    }
    let ca_identity = prior
        .ca_path
        .as_deref()
        .map(|path| inspect_private_configuration(path, CA_LABEL, MAXIMUM_CA_BYTES as u64))
        .transpose()
        .map_err(|_| ())?;
    if ca_identity == prior.ca_identity {
        return Ok(SourcePoll::Unchanged);
    }
    let candidate = load_source(prior.path.clone(), algorithms, metrics).map_err(|_| ())?;
    if candidate.content_digest == prior.content_digest
        && candidate.ca.as_ref().map(|ca| ca.content_digest) == prior.ca_digest
    {
        Ok(SourcePoll::Equivalent(candidate))
    } else {
        Ok(SourcePoll::Changed(candidate))
    }
}

fn load_source(
    path: PathBuf,
    algorithms: &Arc<SignatureAlgorithmRegistry>,
    metrics: &Arc<OidcMetricSink>,
) -> Result<SourceState, Box<dyn Error>> {
    let snapshot =
        read_private_json_configuration(&path, CONFIGURATION_LABEL, MAXIMUM_CONFIG_BYTES as u64)?;
    let content_digest = *blake3::hash(snapshot.text.as_bytes()).as_bytes();
    let config = OidcConfig::from_json(snapshot.text.as_bytes(), algorithms)?;
    let (ca, ca_bytes) = match config.network().additional_root_ca_file() {
        None => (None, None),
        Some(ca_path) => {
            let snapshot = read_private_bytes(ca_path, CA_LABEL, MAXIMUM_CA_BYTES as u64)?;
            let digest = *blake3::hash(&snapshot.bytes).as_bytes();
            (
                Some(CaState {
                    path: ca_path.to_owned(),
                    identity: snapshot.identity,
                    content_digest: digest,
                }),
                Some(snapshot.bytes),
            )
        }
    };
    let production = ProductionOidcFetch::new(
        config.refresh(),
        config.network().address_scope(),
        ca_bytes.as_deref(),
    )?;
    let fetcher: Arc<dyn OidcFetch> = Arc::new(InstrumentedOidcFetch::new(
        Arc::new(production),
        metrics.clone(),
    ));
    let coordinator = Arc::new(RefreshCoordinator::new(fetcher, algorithms.clone()));
    Ok(SourceState {
        path,
        identity: snapshot.identity,
        content_digest,
        ca,
        config,
        coordinator,
    })
}

enum RestoredCache {
    Fresh(TrustSnapshot),
    Stale(TrustSnapshot),
}

fn restore_cache(
    current: Option<&CacheRecord>,
    config: &OidcConfig,
    now: u64,
    algorithms: &SignatureAlgorithmRegistry,
) -> Result<Option<RestoredCache>, Box<dyn Error>> {
    let Some(record) = current else {
        return Ok(None);
    };
    if now < record.validated_at_unix_seconds() {
        return Err(boxed("OIDC cache clock moved backwards"));
    }
    let policy_matches = record.policy_epoch() == config.policy_epoch()
        && record.policy_digest() == config.semantic_digest();
    if !policy_matches {
        validate_policy_epoch(record, config)?;
        return Ok(None);
    }
    match record.restore_classified(config, now, algorithms)? {
        CacheTrustState::Fresh(trust) => Ok(Some(RestoredCache::Fresh(trust.into_snapshot()))),
        CacheTrustState::Stale(trust) => Ok(Some(RestoredCache::Stale(
            trust.into_snapshot_for_unavailable_authorizer(),
        ))),
    }
}

fn validate_transition(
    current: Option<&CacheRecord>,
    config: &OidcConfig,
    cache_root: &Path,
) -> Result<(), Box<dyn Error>> {
    if config.network().cache_directory() != cache_root {
        return Err(boxed(
            "OIDC cache directory cannot change during live reload",
        ));
    }
    if let Some(current) = current {
        validate_policy_epoch(current, config)?;
    }
    Ok(())
}

fn validate_policy_epoch(current: &CacheRecord, config: &OidcConfig) -> Result<(), Box<dyn Error>> {
    if config.policy_epoch() < current.policy_epoch()
        || (config.semantic_digest() != current.policy_digest()
            && config.policy_epoch() == current.policy_epoch())
    {
        return Err(boxed("OIDC policy transition is not monotonic"));
    }
    Ok(())
}

fn signed_authorizer(
    trust: TrustSnapshot,
    metrics: Arc<SignedTokenMetricSink>,
) -> Result<SharedAuthorizer, Box<dyn Error>> {
    Ok(
        SignedTokenProvider::with_metric_sink(trust, SignedTokenOptions::default(), metrics)?
            .authorizer(),
    )
}

fn policy_generation_of(trust: &TrustSnapshot) -> u64 {
    trust.policy_generation()
}

fn unix_seconds() -> Result<u64, Box<dyn Error>> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| boxed("system clock is before the Unix epoch"))?
        .as_secs())
}

fn boxed(message: &'static str) -> Box<dyn Error> {
    Box::new(std::io::Error::other(message))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimeFailure {
    Remote(OidcErrorKind),
    Fatal(&'static str),
}

fn classify(kind: OidcErrorKind) -> RuntimeFailure {
    match kind {
        OidcErrorKind::Cache | OidcErrorKind::Configuration => {
            RuntimeFailure::Fatal("candidate_integrity")
        }
        _ => RuntimeFailure::Remote(kind),
    }
}

impl fmt::Debug for PreparedOidcAuthorization {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedOidcAuthorization")
            .field("policy_generation", &self.policy_generation)
            .field("issuer_count", &self.issuer_count)
            .field("startup_from_cache", &self.startup_from_cache)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[path = "oidc_authorization/tests.rs"]
mod tests;
