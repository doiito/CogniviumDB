use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use cognivium_auth_token::{SignatureAlgorithmRegistry, TokenErrorKind, TrustSnapshot};
use cognivium_oidc_jwks::{
    CacheStore, FetchFuture, FetchKind, FetchRequest, FetchResponse, OidcFetch, RefreshCoordinator,
};
use serde_json::json;

mod support;

use support::{
    ISSUER_COUNT, PARALLELISM, configuration, file_descriptors, percentile, persistent_temp,
    resident_bytes, response_body,
};

const ROUNDS: usize = 20;
const UNKNOWN_KID_ATTEMPTS: usize = 10_000;

#[derive(Default)]
struct Metrics {
    active: AtomicUsize,
    peak: AtomicUsize,
    calls: AtomicU64,
    modified: AtomicU64,
    not_modified: AtomicU64,
}

impl fmt::Debug for Metrics {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Metrics")
            .field("peak", &self.peak.load(Ordering::Relaxed))
            .field("calls", &self.calls.load(Ordering::Relaxed))
            .finish()
    }
}

#[derive(Debug)]
struct ScaleFetch {
    metrics: Arc<Metrics>,
}

impl OidcFetch for ScaleFetch {
    fn fetch(&self, request: FetchRequest) -> FetchFuture<'_> {
        Box::pin(async move {
            let active = self.metrics.active.fetch_add(1, Ordering::AcqRel) + 1;
            self.metrics.peak.fetch_max(active, Ordering::Relaxed);
            let _guard = ActiveGuard(&self.metrics.active);
            self.metrics.calls.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(1)).await;
            let etag = match request.kind() {
                FetchKind::Discovery => "\"discovery-v1\"",
                FetchKind::Jwks => "\"jwks-v1\"",
            };
            if request.etag() == Some(etag) {
                self.metrics.not_modified.fetch_add(1, Ordering::Relaxed);
                return FetchResponse::not_modified(Some(etag.to_owned()), Duration::from_secs(30));
            }
            self.metrics.modified.fetch_add(1, Ordering::Relaxed);
            let body = response_body(&request);
            FetchResponse::modified(
                request.kind(),
                body,
                Some(etag.to_owned()),
                Duration::from_secs(30),
            )
        })
    }
}

struct ActiveGuard<'a>(&'a AtomicUsize);

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn unknown_tokens() -> Vec<String> {
    let now = 1_000_u64;
    let payload = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&json!({
            "iss":"https://identity-00.example/tenant", "aud":"cogniviumdb",
            "sub":"unknown-agent", "jti":"unknown-kid-load", "iat":now,
            "nbf":now, "exp":now+200,
            "cognivium":{"tenant":"tenant","capabilities":["metrics.read"],"resources":["metrics"]}
        }))
        .unwrap(),
    );
    let signature = URL_SAFE_NO_PAD.encode([0_u8; 64]);
    (0..UNKNOWN_KID_ATTEMPTS)
        .map(|index| {
            let header = URL_SAFE_NO_PAD.encode(
                serde_json::to_vec(
                    &json!({"alg":"EdDSA","kid":format!("unknown-{index}"),"typ":"at+jwt"}),
                )
                .unwrap(),
            );
            format!("{header}.{payload}.{signature}")
        })
        .collect()
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "run through scripts/test-oidc-nonfunctional.sh in production profile"]
async fn maximum_issuer_refresh_and_unknown_kid_work_are_bounded() {
    let root = persistent_temp("COGNIVIUM_OIDC_NFR_ROOT", "oidc-nonfunctional");
    let cache_path = root.path().join("cache");
    let config = configuration(&cache_path);
    let algorithms = Arc::new(SignatureAlgorithmRegistry::production().unwrap());
    let metrics = Arc::new(Metrics::default());
    let fetcher: Arc<dyn OidcFetch> = Arc::new(ScaleFetch {
        metrics: metrics.clone(),
    });
    let coordinator = RefreshCoordinator::new(fetcher, algorithms);
    let fd_before = file_descriptors();
    let rss_before = resident_bytes();
    let mut rss_peak = rss_before;
    let mut store = CacheStore::open_or_create(&cache_path).unwrap();
    let mut latencies = Vec::with_capacity(ROUNDS);
    let mut trust: Option<TrustSnapshot> = None;
    for round_index in 0..ROUNDS {
        let started = Instant::now();
        let round = coordinator
            .refresh(
                &config,
                store.current(),
                1_000 + u64::try_from(round_index).unwrap(),
            )
            .await
            .unwrap();
        let (record, candidate) = round.into_prepared().into_parts();
        assert_eq!(record.policy_generation(), 1);
        store.publish(&record).unwrap();
        if trust.is_none() {
            trust = Some(candidate.into_snapshot());
        }
        latencies.push(u64::try_from(started.elapsed().as_micros()).unwrap());
        rss_peak = rss_peak.max(resident_bytes());
    }
    assert_eq!(store.current().unwrap().sequence(), ROUNDS as u64);
    assert_eq!(metrics.peak.load(Ordering::Relaxed), PARALLELISM);
    assert_eq!(
        metrics.calls.load(Ordering::Relaxed),
        u64::try_from(ISSUER_COUNT * 2 * ROUNDS).unwrap()
    );
    assert_eq!(
        metrics.modified.load(Ordering::Relaxed),
        u64::try_from(ISSUER_COUNT * 2).unwrap()
    );
    assert_eq!(
        metrics.not_modified.load(Ordering::Relaxed),
        u64::try_from(ISSUER_COUNT * 2 * (ROUNDS - 1)).unwrap()
    );
    latencies.sort_unstable();
    let p50 = percentile(&latencies, 50, 100);
    let p95 = percentile(&latencies, 95, 100);
    let p99 = percentile(&latencies, 99, 100);
    assert!(p99 < 2_000_000, "refresh P99 exceeded two seconds");
    assert!(rss_peak.saturating_sub(rss_before) <= 96 * 1024 * 1024);

    let calls_before_unknown = metrics.calls.load(Ordering::Relaxed);
    let tokens = unknown_tokens();
    let trust = trust.unwrap();
    let started = Instant::now();
    for token in &tokens {
        assert_eq!(
            trust.verify_at(token, 1_000).unwrap_err().kind,
            TokenErrorKind::InvalidSignature
        );
    }
    let unknown_kid_micros = u64::try_from(started.elapsed().as_micros()).unwrap();
    assert_eq!(metrics.calls.load(Ordering::Relaxed), calls_before_unknown);
    assert!(unknown_kid_micros < 5_000_000);
    drop(store);
    assert!(file_descriptors() <= fd_before.saturating_add(2));

    println!(
        "{}",
        serde_json::to_string(&json!({
            "format":"cognivium.oidc-nonfunctional.v1",
            "issuers":ISSUER_COUNT,
            "parallelism":PARALLELISM,
            "rounds":ROUNDS,
            "fetch_calls":metrics.calls.load(Ordering::Relaxed),
            "peak_fetches":metrics.peak.load(Ordering::Relaxed),
            "refresh_micros":{"p50":p50,"p95":p95,"p99":p99},
            "rss_delta_bytes":rss_peak.saturating_sub(rss_before),
            "unknown_kid_attempts":UNKNOWN_KID_ATTEMPTS,
            "unknown_kid_total_micros":unknown_kid_micros,
            "unknown_kid_fetch_delta":metrics.calls.load(Ordering::Relaxed)-calls_before_unknown,
            "fd_before":fd_before,
            "fd_after":file_descriptors()
        }))
        .unwrap()
    );
}
