use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use cognivium_auth_token::SignatureAlgorithmRegistry;
use cognivium_oidc_jwks::{
    CacheStore, FetchFuture, FetchRequest, FetchResponse, FreshnessWindow, OidcError,
    OidcErrorKind, OidcFetch, RefreshBackoff, RefreshCoordinator,
};
use cognivium_testkit::benchmark::{current_thread_schedstat, thread_schedstat_delta};
use serde_json::json;

mod support;

use support::{
    ISSUER_COUNT, PARALLELISM, configuration, file_descriptors, percentile, persistent_temp,
    resident_bytes, response_body,
};

const FAILURE_ROUNDS: usize = 10_000;

#[derive(Debug)]
struct InitialFetch;

impl OidcFetch for InitialFetch {
    fn fetch(&self, request: FetchRequest) -> FetchFuture<'_> {
        Box::pin(async move {
            FetchResponse::modified(
                request.kind(),
                response_body(&request),
                None,
                Duration::from_secs(30),
            )
        })
    }
}

#[derive(Default)]
struct FailureMetrics {
    active: AtomicUsize,
    peak: AtomicUsize,
    calls: AtomicU64,
}

impl fmt::Debug for FailureMetrics {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FailureMetrics")
            .field("peak", &self.peak.load(Ordering::Relaxed))
            .field("calls", &self.calls.load(Ordering::Relaxed))
            .finish()
    }
}

#[derive(Debug)]
struct FailingFetch {
    metrics: Arc<FailureMetrics>,
}

impl OidcFetch for FailingFetch {
    fn fetch(&self, _request: FetchRequest) -> FetchFuture<'_> {
        Box::pin(async move {
            let active = self.metrics.active.fetch_add(1, Ordering::AcqRel) + 1;
            self.metrics.peak.fetch_max(active, Ordering::Relaxed);
            let _guard = ActiveGuard(&self.metrics.active);
            self.metrics.calls.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
            Err(OidcError::transport_unavailable())
        })
    }
}

struct ActiveGuard<'a>(&'a AtomicUsize);

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn directory_digest(root: &Path) -> [u8; 32] {
    let mut entries = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap())
        .collect::<Vec<_>>();
    entries.sort_by_key(|entry| entry.file_name());
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-oidc-failure-cache-tree-v1\0");
    for entry in entries {
        let name: OsString = entry.file_name();
        let name = name.to_str().unwrap().as_bytes();
        let bytes = fs::read(entry.path()).unwrap();
        hasher.update(&(name.len() as u64).to_le_bytes());
        hasher.update(name);
        hasher.update(&(bytes.len() as u64).to_le_bytes());
        hasher.update(&bytes);
    }
    *hasher.finalize().as_bytes()
}

fn virtual_backoff_attempts(config: &cognivium_oidc_jwks::OidcConfig) -> (u32, Duration) {
    let mut backoff = RefreshBackoff::new();
    let freshness = FreshnessWindow::open(1_000, 1_000, config.refresh().stale_if_error()).unwrap();
    let mut elapsed = Duration::ZERO;
    while let Some(remaining) = freshness.remaining(1_000, elapsed) {
        let delay = backoff
            .fail(config.refresh(), config.semantic_digest(), remaining)
            .unwrap();
        assert!(!delay.is_zero());
        assert!(delay <= remaining);
        elapsed = elapsed.checked_add(delay).unwrap();
    }
    (backoff.consecutive_failures(), elapsed)
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "run through scripts/test-oidc-nonfunctional.sh in production profile"]
async fn sustained_failure_is_resource_bounded_and_preserves_durable_authority() {
    let root = persistent_temp(
        "COGNIVIUM_OIDC_FAILURE_NFR_ROOT",
        "oidc-failure-nonfunctional",
    );
    let cache_path = root.path().join("cache");
    let config = configuration(&cache_path);
    let algorithms = Arc::new(SignatureAlgorithmRegistry::production().unwrap());
    let mut store = CacheStore::open_or_create(&cache_path).unwrap();
    let initial = RefreshCoordinator::new(Arc::new(InitialFetch), algorithms.clone())
        .refresh(&config, None, 1_000)
        .await
        .unwrap()
        .into_prepared()
        .into_parts()
        .0;
    store.publish(&initial).unwrap();

    let original_sequence = store.current().unwrap().sequence();
    let original_generation = store.current().unwrap().policy_generation();
    let original_semantics = *store.current().unwrap().semantic_digest();
    let original_tree = directory_digest(&cache_path);
    let fd_before = file_descriptors();
    let rss_before = resident_bytes();
    let mut rss_peak = rss_before;
    let cpu_before = current_thread_schedstat().unwrap();
    let metrics = Arc::new(FailureMetrics::default());
    let coordinator = RefreshCoordinator::new(
        Arc::new(FailingFetch {
            metrics: metrics.clone(),
        }),
        algorithms,
    );
    let mut latencies = Vec::with_capacity(FAILURE_ROUNDS);
    for round_index in 0..FAILURE_ROUNDS {
        let started = Instant::now();
        let error = coordinator
            .refresh(
                &config,
                store.current(),
                1_001 + u64::try_from(round_index).unwrap(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), OidcErrorKind::Network);
        assert_eq!(error.to_string(), "OIDC fetch transport is unavailable");
        latencies.push(u64::try_from(started.elapsed().as_micros()).unwrap());
        if round_index % 100 == 0 {
            rss_peak = rss_peak.max(resident_bytes());
        }
    }
    let cpu = thread_schedstat_delta(cpu_before, current_thread_schedstat().unwrap()).unwrap();
    rss_peak = rss_peak.max(resident_bytes());
    latencies.sort_unstable();
    let p50 = percentile(&latencies, 50, 100);
    let p95 = percentile(&latencies, 95, 100);
    let p99 = percentile(&latencies, 99, 100);
    let calls = metrics.calls.load(Ordering::Relaxed);
    let minimum_calls = u64::try_from(FAILURE_ROUNDS).unwrap();
    let maximum_calls = u64::try_from(FAILURE_ROUNDS * ISSUER_COUNT).unwrap();
    assert!((minimum_calls..=maximum_calls).contains(&calls));
    assert_eq!(metrics.peak.load(Ordering::Relaxed), PARALLELISM);
    assert_eq!(metrics.active.load(Ordering::Relaxed), 0);
    assert!(p99 < 2_000_000, "failure refresh P99 exceeded two seconds");
    assert!(cpu.execution_ns < 60_000_000_000);
    assert!(rss_peak.saturating_sub(rss_before) <= 96 * 1024 * 1024);
    assert_eq!(store.current().unwrap().sequence(), original_sequence);
    assert_eq!(
        store.current().unwrap().policy_generation(),
        original_generation
    );
    assert_eq!(
        *store.current().unwrap().semantic_digest(),
        original_semantics
    );
    assert_eq!(directory_digest(&cache_path), original_tree);
    let (backoff_attempts, virtual_elapsed) = virtual_backoff_attempts(&config);
    assert!((1..=128).contains(&backoff_attempts));
    assert_eq!(virtual_elapsed, config.refresh().stale_if_error());
    drop(store);
    let fd_after = file_descriptors();
    assert!(fd_after <= fd_before.saturating_add(2));

    println!(
        "{}",
        serde_json::to_string(&json!({
            "format":"cognivium.oidc-failure-nonfunctional.v1",
            "issuers":ISSUER_COUNT,
            "parallelism":PARALLELISM,
            "failure_rounds":FAILURE_ROUNDS,
            "fetch_calls":calls,
            "peak_fetches":metrics.peak.load(Ordering::Relaxed),
            "refresh_micros":{"p50":p50,"p95":p95,"p99":p99},
            "thread_cpu_ns":cpu.execution_ns,
            "thread_run_delay_ns":cpu.run_delay_ns,
            "rss_delta_bytes":rss_peak.saturating_sub(rss_before),
            "fd_before":fd_before,
            "fd_after":fd_after,
            "cache_sequence":original_sequence,
            "cache_generation":original_generation,
            "cache_tree_unchanged":true,
            "virtual_backoff_attempts":backoff_attempts,
            "virtual_elapsed_seconds":virtual_elapsed.as_secs()
        }))
        .unwrap()
    );
}
