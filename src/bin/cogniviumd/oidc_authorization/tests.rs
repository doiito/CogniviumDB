use std::fs;
use std::os::unix::fs::PermissionsExt;

use cognivium_oidc_jwks::{CachedIssuer, prepare_cache_record};
use cogniviumdb::api::ApiKeys;
use serde_json::json;

use super::*;

fn persistent_temp() -> tempfile::TempDir {
    let parent = std::env::current_dir()
        .unwrap()
        .join("target/oidc-daemon-unit");
    fs::create_dir_all(&parent).unwrap();
    tempfile::tempdir_in(parent).unwrap()
}

fn write_private(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn configuration(cache: &Path, capability: &str) -> Vec<u8> {
    serde_json::to_vec_pretty(&json!({
        "format":"cognivium.authorization-oidc.v1",
        "policy_epoch":17,
        "refresh": {
            "minimum_seconds":30,
            "maximum_seconds":300,
            "stale_if_error_seconds":3600,
            "connect_timeout_millis":1000,
            "request_timeout_millis":5000,
            "failure_backoff_initial_millis":500,
            "failure_backoff_maximum_seconds":60,
            "failure_jitter_percent":20,
            "maximum_parallel_fetches":2
        },
        "network": {
            "address_scope":"public",
            "cache_directory":cache.to_str().unwrap()
        },
        "issuers":[{
            "issuer":"https://identity.example/tenant",
            "audiences":["cognivium"],
            "algorithms":["EdDSA"],
            "maximum_lifetime_seconds":300,
            "clock_skew_seconds":10,
            "capability_ceiling":[capability],
            "workspace_required":false,
            "purpose_required":false
        }]
    }))
    .unwrap()
}

fn cached_issuer() -> CachedIssuer {
    CachedIssuer::new(
        "https://identity.example/tenant",
        serde_json::to_vec(&json!({
            "issuer":"https://identity.example/tenant",
            "jwks_uri":"https://identity.example/keys"
        }))
        .unwrap(),
        serde_json::to_vec(&json!({"keys":[{
            "kty":"OKP", "crv":"Ed25519", "alg":"EdDSA", "kid":"stale-key",
            "use":"sig", "key_ops":["verify"],
            "x":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        }]}))
        .unwrap(),
        Some("\"discovery-stale\"".to_owned()),
        Some("\"jwks-stale\"".to_owned()),
    )
    .unwrap()
}

#[test]
fn source_poll_uses_stable_private_identity_and_semantic_content() {
    let root = persistent_temp();
    let path = root.path().join("oidc.json");
    let cache = root.path().join("cache");
    let original = configuration(&cache, "knowledge.read");
    write_private(&path, &original);
    let algorithms = Arc::new(SignatureAlgorithmRegistry::production().unwrap());
    let metrics = Arc::new(OidcMetricSink::default());
    let source = load_source(path.clone(), &algorithms, &metrics).unwrap();
    let identity = source.identity_view();
    assert!(matches!(
        poll_source(&identity, false, &algorithms, &metrics),
        Ok(SourcePoll::Unchanged)
    ));

    let replacement = root.path().join("replacement");
    write_private(&replacement, &original);
    fs::rename(&replacement, &path).unwrap();
    assert!(matches!(
        poll_source(&identity, false, &algorithms, &metrics),
        Ok(SourcePoll::Equivalent(_))
    ));

    write_private(&path, &configuration(&cache, "knowledge.write"));
    assert!(matches!(
        poll_source(&identity, false, &algorithms, &metrics),
        Ok(SourcePoll::Changed(_))
    ));
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(poll_source(&identity, true, &algorithms, &metrics).is_err());
}

#[test]
fn daemon_oidc_state_debug_and_errors_do_not_expose_paths_or_issuers() {
    let root = persistent_temp();
    let path = root.path().join("private-marker.json");
    let cache = root.path().join("private-cache-marker");
    write_private(&path, &configuration(&cache, "knowledge.read"));
    let algorithms = Arc::new(SignatureAlgorithmRegistry::production().unwrap());
    let metrics = Arc::new(OidcMetricSink::default());
    let source = load_source(path.clone(), &algorithms, &metrics).unwrap();
    assert!(!format!("{:?}", source.config).contains("identity.example"));
    write_private(&path, b"{private-config-marker}");
    let error = load_source(path.clone(), &algorithms, &metrics)
        .err()
        .unwrap();
    let rendered = format!("{error:?} {error}");
    assert!(!rendered.contains("private-config-marker"));
    assert!(!rendered.contains(path.to_str().unwrap()));
}

#[test]
fn oidc_metrics_wrapper_preserves_authorization_and_exports_fixed_metrics() {
    let inner = Arc::new(
        ReloadableAuthorizer::new(
            ApiKeys::parse("metric-key=tenant|allow=metrics.read|policy_generation=7")
                .unwrap()
                .authorizer(),
        )
        .unwrap(),
    );
    let metrics = Arc::new(OidcMetricSink::default());
    metrics.initialize(7, 1_000);
    metrics.refresh_started();
    metrics.refresh_failed(1);
    let wrapper = OidcMetricsAuthorizer {
        controller: inner,
        metrics,
    };
    let snapshot = wrapper.metrics();
    assert_eq!(snapshot.configuration_generation, 7);
    assert!(snapshot.configuration_available);
    assert_eq!(snapshot.oidc_refresh_attempts, 1);
    assert_eq!(snapshot.oidc_refresh_failures, 1);
    assert_eq!(snapshot.oidc_validated_at_unix_seconds, 1_000);
    assert_eq!(snapshot.oidc_consecutive_failures, 1);
}

#[test]
fn stale_cache_can_only_seed_a_controller_marked_unavailable() {
    let root = persistent_temp();
    let cache = root.path().join("cache");
    let algorithms = Arc::new(SignatureAlgorithmRegistry::production().unwrap());
    let config = OidcConfig::from_json(
        &configuration(&cache, "knowledge.read"),
        algorithms.as_ref(),
    )
    .unwrap();
    let prepared = prepare_cache_record(
        &config,
        None,
        vec![cached_issuer()],
        10_000,
        algorithms.as_ref(),
    )
    .unwrap();
    let restored = restore_cache(
        Some(prepared.record()),
        &config,
        13_600,
        algorithms.as_ref(),
    )
    .unwrap()
    .unwrap();
    let RestoredCache::Stale(snapshot) = restored else {
        panic!("stale cache was restored as available");
    };
    let provider = signed_authorizer(snapshot, Arc::new(SignedTokenMetricSink::default())).unwrap();
    let controller = ReloadableAuthorizer::new(provider).unwrap();
    assert!(controller.is_available());
    assert!(controller.mark_unavailable());
    assert!(!controller.is_available());
    assert!(!controller.mark_unavailable());
}
