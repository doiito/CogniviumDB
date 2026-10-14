use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use crate::fetch::{FetchFuture, FetchKind, FetchPayload, FetchRequest, OidcFetch};

const FETCH_LATENCY_UPPER_MICROS: [u64; 7] =
    [1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OidcMetricSnapshot {
    pub discovery_attempts: u64,
    pub discovery_successes: u64,
    pub discovery_not_modified: u64,
    pub discovery_failures: u64,
    pub jwks_attempts: u64,
    pub jwks_successes: u64,
    pub jwks_not_modified: u64,
    pub jwks_failures: u64,
    pub fetch_latency_micros: u64,
    /// Cumulative buckets with bounds 1/5/10/50/100/500/1000 ms and +Inf.
    pub fetch_latency_buckets: [u64; 8],
    pub refresh_attempts: u64,
    pub refresh_successes: u64,
    pub refresh_failures: u64,
    pub cache_publications: u64,
    pub cache_failures: u64,
    pub semantic_changes: u64,
    pub policy_generation: u64,
    pub validated_at_unix_seconds: u64,
    pub consecutive_failures: u64,
    pub available: bool,
}

#[derive(Debug, Default)]
pub struct OidcMetricSink {
    discovery_attempts: AtomicU64,
    discovery_successes: AtomicU64,
    discovery_not_modified: AtomicU64,
    discovery_failures: AtomicU64,
    jwks_attempts: AtomicU64,
    jwks_successes: AtomicU64,
    jwks_not_modified: AtomicU64,
    jwks_failures: AtomicU64,
    fetch_latency_micros: AtomicU64,
    fetch_latency_buckets: [AtomicU64; 8],
    refresh_attempts: AtomicU64,
    refresh_successes: AtomicU64,
    refresh_failures: AtomicU64,
    cache_publications: AtomicU64,
    cache_failures: AtomicU64,
    semantic_changes: AtomicU64,
    policy_generation: AtomicU64,
    validated_at_unix_seconds: AtomicU64,
    consecutive_failures: AtomicU64,
    available: AtomicBool,
}

impl OidcMetricSink {
    #[must_use]
    pub fn snapshot(&self) -> OidcMetricSnapshot {
        OidcMetricSnapshot {
            discovery_attempts: load(&self.discovery_attempts),
            discovery_successes: load(&self.discovery_successes),
            discovery_not_modified: load(&self.discovery_not_modified),
            discovery_failures: load(&self.discovery_failures),
            jwks_attempts: load(&self.jwks_attempts),
            jwks_successes: load(&self.jwks_successes),
            jwks_not_modified: load(&self.jwks_not_modified),
            jwks_failures: load(&self.jwks_failures),
            fetch_latency_micros: load(&self.fetch_latency_micros),
            fetch_latency_buckets: self.fetch_latency_buckets.each_ref().map(load),
            refresh_attempts: load(&self.refresh_attempts),
            refresh_successes: load(&self.refresh_successes),
            refresh_failures: load(&self.refresh_failures),
            cache_publications: load(&self.cache_publications),
            cache_failures: load(&self.cache_failures),
            semantic_changes: load(&self.semantic_changes),
            policy_generation: load(&self.policy_generation),
            validated_at_unix_seconds: load(&self.validated_at_unix_seconds),
            consecutive_failures: load(&self.consecutive_failures),
            available: self.available.load(Ordering::Relaxed),
        }
    }

    pub fn refresh_started(&self) {
        increment(&self.refresh_attempts);
    }
    pub fn initialize(&self, generation: u64, validated_at: u64) {
        self.policy_generation.store(generation, Ordering::Relaxed);
        self.validated_at_unix_seconds
            .store(validated_at, Ordering::Relaxed);
        self.available.store(true, Ordering::Relaxed);
    }
    pub fn refresh_succeeded(&self, generation: u64, validated_at: u64, changed: bool) {
        increment(&self.refresh_successes);
        if changed {
            increment(&self.semantic_changes);
        }
        self.policy_generation.store(generation, Ordering::Relaxed);
        self.validated_at_unix_seconds
            .store(validated_at, Ordering::Relaxed);
        self.consecutive_failures.store(0, Ordering::Relaxed);
        self.available.store(true, Ordering::Relaxed);
    }
    pub fn refresh_failed(&self, failures: u32) {
        increment(&self.refresh_failures);
        self.consecutive_failures
            .store(u64::from(failures), Ordering::Relaxed);
    }
    pub fn cache_published(&self) {
        increment(&self.cache_publications);
    }
    pub fn cache_failed(&self) {
        increment(&self.cache_failures);
    }
    pub fn set_available(&self, available: bool) {
        self.available.store(available, Ordering::Relaxed);
    }
}

#[derive(Clone)]
pub struct InstrumentedOidcFetch {
    inner: Arc<dyn OidcFetch>,
    metrics: Arc<OidcMetricSink>,
}

impl InstrumentedOidcFetch {
    #[must_use]
    pub fn new(inner: Arc<dyn OidcFetch>, metrics: Arc<OidcMetricSink>) -> Self {
        Self { inner, metrics }
    }
}

impl fmt::Debug for InstrumentedOidcFetch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InstrumentedOidcFetch")
            .finish_non_exhaustive()
    }
}

impl OidcFetch for InstrumentedOidcFetch {
    fn fetch(&self, request: FetchRequest) -> FetchFuture<'_> {
        let kind = request.kind();
        increment(self.metrics.attempts(kind));
        Box::pin(async move {
            let started = Instant::now();
            let result = self.inner.fetch(request).await;
            self.metrics
                .observe_fetch_latency(started.elapsed().as_micros());
            match &result {
                Ok(response) => {
                    increment(self.metrics.successes(kind));
                    if matches!(response.payload(), FetchPayload::NotModified) {
                        increment(self.metrics.not_modified(kind));
                    }
                }
                Err(_) => increment(self.metrics.failures(kind)),
            }
            result
        })
    }
}

impl OidcMetricSink {
    fn observe_fetch_latency(&self, micros: u128) {
        let micros = u64::try_from(micros).unwrap_or(u64::MAX);
        add_saturating(&self.fetch_latency_micros, micros);
        let bucket = FETCH_LATENCY_UPPER_MICROS
            .iter()
            .position(|upper| micros <= *upper)
            .unwrap_or(FETCH_LATENCY_UPPER_MICROS.len());
        for value in &self.fetch_latency_buckets[bucket..] {
            increment(value);
        }
    }

    fn attempts(&self, kind: FetchKind) -> &AtomicU64 {
        match kind {
            FetchKind::Discovery => &self.discovery_attempts,
            FetchKind::Jwks => &self.jwks_attempts,
        }
    }
    fn successes(&self, kind: FetchKind) -> &AtomicU64 {
        match kind {
            FetchKind::Discovery => &self.discovery_successes,
            FetchKind::Jwks => &self.jwks_successes,
        }
    }
    fn not_modified(&self, kind: FetchKind) -> &AtomicU64 {
        match kind {
            FetchKind::Discovery => &self.discovery_not_modified,
            FetchKind::Jwks => &self.jwks_not_modified,
        }
    }
    fn failures(&self, kind: FetchKind) -> &AtomicU64 {
        match kind {
            FetchKind::Discovery => &self.discovery_failures,
            FetchKind::Jwks => &self.jwks_failures,
        }
    }
}

fn increment(value: &AtomicU64) {
    add_saturating(value, 1);
}

fn add_saturating(value: &AtomicU64, amount: u64) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

fn load(value: &AtomicU64) -> u64 {
    value.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use reqwest::Url;

    use super::*;
    use crate::{FetchResponse, OidcError};

    #[derive(Debug)]
    struct MockFetch(bool);

    impl OidcFetch for MockFetch {
        fn fetch(&self, _request: FetchRequest) -> FetchFuture<'_> {
            Box::pin(async move {
                if self.0 {
                    FetchResponse::not_modified(Some("\"v1\"".into()), Duration::from_secs(30))
                } else {
                    Err(OidcError::new(
                        crate::OidcErrorKind::Network,
                        "injected metric failure",
                    ))
                }
            })
        }
    }

    #[tokio::test]
    async fn fetch_and_runtime_metrics_are_low_cardinality_and_monotonic() {
        let metrics = Arc::new(OidcMetricSink::default());
        let success = InstrumentedOidcFetch::new(Arc::new(MockFetch(true)), metrics.clone());
        success
            .fetch(
                FetchRequest::new(
                    FetchKind::Discovery,
                    Url::parse("https://identity.example/discovery").unwrap(),
                    Some("\"v0\"".into()),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let failure = InstrumentedOidcFetch::new(Arc::new(MockFetch(false)), metrics.clone());
        assert!(
            failure
                .fetch(
                    FetchRequest::new(
                        FetchKind::Jwks,
                        Url::parse("https://identity.example/jwks").unwrap(),
                        None,
                    )
                    .unwrap(),
                )
                .await
                .is_err()
        );
        metrics.refresh_started();
        metrics.refresh_failed(1);
        metrics.cache_published();
        metrics.refresh_succeeded(7, 1_000, true);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.discovery_attempts, 1);
        assert_eq!(snapshot.discovery_successes, 1);
        assert_eq!(snapshot.discovery_not_modified, 1);
        assert_eq!(snapshot.jwks_attempts, 1);
        assert_eq!(snapshot.jwks_failures, 1);
        assert_eq!(snapshot.fetch_latency_buckets[7], 2);
        assert_eq!(snapshot.refresh_attempts, 1);
        assert_eq!(snapshot.refresh_failures, 1);
        assert_eq!(snapshot.refresh_successes, 1);
        assert_eq!(snapshot.cache_publications, 1);
        assert_eq!(snapshot.semantic_changes, 1);
        assert_eq!(snapshot.policy_generation, 7);
        assert_eq!(snapshot.consecutive_failures, 0);
        assert!(snapshot.available);
    }
}
