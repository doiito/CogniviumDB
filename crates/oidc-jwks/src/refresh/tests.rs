use std::collections::VecDeque;
use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};

use super::*;
use crate::FetchResponse;
use crate::error::network;

const ISSUER: &str = "https://identity.example/tenant";
const PUBLIC_X: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn registry() -> Arc<SignatureAlgorithmRegistry> {
    Arc::new(SignatureAlgorithmRegistry::production().unwrap())
}

fn configuration(issuers: Value, parallel: usize) -> OidcConfig {
    let source = json!({
        "format": "cognivium.authorization-oidc.v1",
        "policy_epoch": 17,
        "refresh": {
            "minimum_seconds": 30,
            "maximum_seconds": 300,
            "stale_if_error_seconds": 3600,
            "connect_timeout_millis": 1000,
            "request_timeout_millis": 5000,
            "failure_backoff_initial_millis": 500,
            "failure_backoff_maximum_seconds": 60,
            "failure_jitter_percent": 20,
            "maximum_parallel_fetches": parallel
        },
        "network": {
            "address_scope": "public",
            "cache_directory": "/var/lib/cognivium/oidc-cache"
        },
        "issuers": issuers
    });
    OidcConfig::from_json(&serde_json::to_vec(&source).unwrap(), &registry()).unwrap()
}

fn issuer(issuer: &str) -> Value {
    json!({
        "issuer": issuer,
        "audiences": ["cognivium"],
        "algorithms": ["EdDSA"],
        "maximum_lifetime_seconds": 300,
        "clock_skew_seconds": 10,
        "capability_ceiling": ["resource.read"],
        "workspace_required": true,
        "purpose_required": true
    })
}

fn discovery(issuer: &str, jwks_uri: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({"issuer": issuer, "jwks_uri": jwks_uri})).unwrap()
}

fn jwks(kid: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "keys": [{
            "kty": "OKP",
            "crv": "Ed25519",
            "alg": "EdDSA",
            "kid": kid,
            "use": "sig",
            "key_ops": ["verify"],
            "x": PUBLIC_X
        }]
    }))
    .unwrap()
}

fn modified(kind: FetchKind, body: Vec<u8>, etag: &str, seconds: u64) -> FetchResponse {
    FetchResponse::modified(
        kind,
        body,
        Some(format!(r#""{etag}""#)),
        Duration::from_secs(seconds),
    )
    .unwrap()
}

#[derive(Clone)]
struct Expected {
    kind: FetchKind,
    uri: &'static str,
    etag: Option<&'static str>,
    response: Result<FetchResponse, OidcError>,
}

struct QueueFetcher {
    expected: Mutex<VecDeque<Expected>>,
    observed: Mutex<Vec<FetchRequest>>,
}

impl QueueFetcher {
    fn new(expected: Vec<Expected>) -> Self {
        Self {
            expected: Mutex::new(expected.into()),
            observed: Mutex::new(Vec::new()),
        }
    }
}

impl fmt::Debug for QueueFetcher {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("QueueFetcher { .. }")
    }
}

impl OidcFetch for QueueFetcher {
    fn fetch(&self, request: FetchRequest) -> crate::fetch::FetchFuture<'_> {
        Box::pin(async move {
            let expected = self.expected.lock().unwrap().pop_front().unwrap();
            assert_eq!(request.kind(), expected.kind);
            assert_eq!(request.uri().as_str(), expected.uri);
            assert_eq!(request.etag(), expected.etag);
            self.observed.lock().unwrap().push(request);
            expected.response
        })
    }
}

#[tokio::test]
async fn refresh_uses_conditionals_preserves_304_and_rotates_generation() {
    let config = configuration(json!([issuer(ISSUER)]), 1);
    let fetcher = Arc::new(QueueFetcher::new(vec![
        Expected {
            kind: FetchKind::Discovery,
            uri: "https://identity.example/tenant/.well-known/openid-configuration",
            etag: None,
            response: Ok(modified(
                FetchKind::Discovery,
                discovery(ISSUER, "https://identity.example/keys"),
                "discovery-one",
                120,
            )),
        },
        Expected {
            kind: FetchKind::Jwks,
            uri: "https://identity.example/keys",
            etag: None,
            response: Ok(modified(FetchKind::Jwks, jwks("one"), "jwks-one", 60)),
        },
        Expected {
            kind: FetchKind::Discovery,
            uri: "https://identity.example/tenant/.well-known/openid-configuration",
            etag: Some(r#""discovery-one""#),
            response: Ok(FetchResponse::not_modified(None, Duration::from_secs(90)).unwrap()),
        },
        Expected {
            kind: FetchKind::Jwks,
            uri: "https://identity.example/keys",
            etag: Some(r#""jwks-one""#),
            response: Ok(FetchResponse::not_modified(None, Duration::from_secs(70)).unwrap()),
        },
        Expected {
            kind: FetchKind::Discovery,
            uri: "https://identity.example/tenant/.well-known/openid-configuration",
            etag: Some(r#""discovery-one""#),
            response: Ok(FetchResponse::not_modified(None, Duration::from_secs(80)).unwrap()),
        },
        Expected {
            kind: FetchKind::Jwks,
            uri: "https://identity.example/keys",
            etag: Some(r#""jwks-one""#),
            response: Ok(modified(FetchKind::Jwks, jwks("two"), "jwks-two", 50)),
        },
    ]));
    let coordinator = RefreshCoordinator::new(fetcher.clone(), registry());
    let first = coordinator.refresh(&config, None, 1_000).await.unwrap();
    assert_eq!(first.revalidate_after(), Duration::from_secs(60));
    assert_eq!(first.prepared().record().policy_generation(), 17);
    let (first_record, _) = first.into_prepared().into_parts();

    let second = coordinator
        .refresh(&config, Some(&first_record), 1_100)
        .await
        .unwrap();
    assert_eq!(second.revalidate_after(), Duration::from_secs(70));
    assert_eq!(second.prepared().record().policy_generation(), 17);
    assert_eq!(
        second
            .prepared()
            .record()
            .issuer(ISSUER)
            .unwrap()
            .jwks_etag(),
        Some(r#""jwks-one""#)
    );
    let (second_record, _) = second.into_prepared().into_parts();

    let third = coordinator
        .refresh(&config, Some(&second_record), 1_200)
        .await
        .unwrap();
    assert_eq!(third.revalidate_after(), Duration::from_secs(50));
    assert_eq!(third.prepared().record().policy_generation(), 18);
    assert_eq!(fetcher.expected.lock().unwrap().len(), 0);
    assert_eq!(fetcher.observed.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn a_304_without_matching_material_fails_the_entire_round() {
    let config = configuration(json!([issuer(ISSUER)]), 1);
    let fetcher = Arc::new(QueueFetcher::new(vec![Expected {
        kind: FetchKind::Discovery,
        uri: "https://identity.example/tenant/.well-known/openid-configuration",
        etag: None,
        response: Ok(FetchResponse::not_modified(None, Duration::from_secs(30)).unwrap()),
    }]));
    let coordinator = RefreshCoordinator::new(fetcher, registry());
    assert_eq!(
        coordinator
            .refresh(&config, None, 1_000)
            .await
            .unwrap_err()
            .kind(),
        crate::OidcErrorKind::Refresh
    );
}

#[tokio::test]
async fn changed_jwks_uri_never_reuses_a_validator_for_the_old_resource() {
    let config = configuration(json!([issuer(ISSUER)]), 1);
    let initial_fetcher = Arc::new(QueueFetcher::new(vec![
        Expected {
            kind: FetchKind::Discovery,
            uri: "https://identity.example/tenant/.well-known/openid-configuration",
            etag: None,
            response: Ok(modified(
                FetchKind::Discovery,
                discovery(ISSUER, "https://identity.example/old-keys"),
                "discovery-one",
                60,
            )),
        },
        Expected {
            kind: FetchKind::Jwks,
            uri: "https://identity.example/old-keys",
            etag: None,
            response: Ok(modified(FetchKind::Jwks, jwks("one"), "old-jwks", 60)),
        },
    ]));
    let initial = RefreshCoordinator::new(initial_fetcher, registry())
        .refresh(&config, None, 1_000)
        .await
        .unwrap();
    let (record, _) = initial.into_prepared().into_parts();

    let fetcher = Arc::new(QueueFetcher::new(vec![
        Expected {
            kind: FetchKind::Discovery,
            uri: "https://identity.example/tenant/.well-known/openid-configuration",
            etag: Some(r#""discovery-one""#),
            response: Ok(modified(
                FetchKind::Discovery,
                discovery(ISSUER, "https://identity.example/new-keys"),
                "discovery-two",
                60,
            )),
        },
        Expected {
            kind: FetchKind::Jwks,
            uri: "https://identity.example/new-keys",
            etag: None,
            response: Ok(modified(FetchKind::Jwks, jwks("two"), "new-jwks", 60)),
        },
    ]));
    let rotated = RefreshCoordinator::new(fetcher, registry())
        .refresh(&config, Some(&record), 1_100)
        .await
        .unwrap();
    assert_eq!(rotated.prepared().record().policy_generation(), 18);
}

struct DynamicFetcher {
    active: AtomicUsize,
    peak: AtomicUsize,
    calls: AtomicUsize,
}

impl fmt::Debug for DynamicFetcher {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DynamicFetcher { .. }")
    }
}

impl OidcFetch for DynamicFetcher {
    fn fetch(&self, request: FetchRequest) -> crate::fetch::FetchFuture<'_> {
        Box::pin(async move {
            let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
            let _ = self
                .peak
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |peak| {
                    (active > peak).then_some(active)
                });
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.active.fetch_sub(1, Ordering::AcqRel);
            self.calls.fetch_add(1, Ordering::Relaxed);
            match request.kind() {
                FetchKind::Discovery => {
                    let issuer = request
                        .uri()
                        .as_str()
                        .strip_suffix("/.well-known/openid-configuration")
                        .unwrap();
                    FetchResponse::modified(
                        FetchKind::Discovery,
                        discovery(issuer, &format!("{issuer}/keys")),
                        None,
                        Duration::from_secs(60),
                    )
                }
                FetchKind::Jwks => FetchResponse::modified(
                    FetchKind::Jwks,
                    jwks("shared"),
                    None,
                    Duration::from_secs(60),
                ),
            }
        })
    }
}

#[tokio::test]
async fn issuer_parallelism_is_bounded_and_the_round_is_atomic() {
    let issuers = (0..6)
        .map(|index| issuer(&format!("https://identity-{index}.example/tenant")))
        .collect::<Vec<_>>();
    let config = configuration(Value::Array(issuers), 2);
    let fetcher = Arc::new(DynamicFetcher {
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
    });
    let coordinator = RefreshCoordinator::new(fetcher.clone(), registry());
    let round = coordinator.refresh(&config, None, 1_000).await.unwrap();
    assert_eq!(round.prepared().record().issuers().len(), 6);
    assert_eq!(fetcher.calls.load(Ordering::Acquire), 12);
    assert_eq!(fetcher.peak.load(Ordering::Acquire), 2);

    let failed = Arc::new(QueueFetcher::new(vec![Expected {
        kind: FetchKind::Discovery,
        uri: "https://identity.example/tenant/.well-known/openid-configuration",
        etag: None,
        response: Err(network("injected network failure")),
    }]));
    let one = configuration(json!([issuer(ISSUER)]), 1);
    assert!(
        RefreshCoordinator::new(failed, registry())
            .refresh(&one, None, 1_000)
            .await
            .is_err()
    );
}
