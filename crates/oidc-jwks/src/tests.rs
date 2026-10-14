use std::collections::BTreeMap;

use cognivium_auth_token::SignatureAlgorithmRegistry;
use serde_json::{Value, json};

use crate::{OidcConfig, OidcErrorKind, compose_trust, validate_discovery};

const PUBLIC_X: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn registry() -> SignatureAlgorithmRegistry {
    SignatureAlgorithmRegistry::production().unwrap()
}

fn source() -> Value {
    json!({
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
            "maximum_parallel_fetches": 4
        },
        "network": {
            "address_scope": "public",
            "cache_directory": "/var/lib/cognivium/oidc-cache"
        },
        "issuers": [{
            "issuer": "https://identity.example/tenant",
            "audiences": ["cognivium"],
            "algorithms": ["EdDSA"],
            "maximum_lifetime_seconds": 300,
            "clock_skew_seconds": 10,
            "capability_ceiling": ["resource.read", "resource.write"],
            "workspace_required": true,
            "purpose_required": true
        }]
    })
}

fn config(value: &Value) -> OidcConfig {
    OidcConfig::from_json(&serde_json::to_vec(value).unwrap(), &registry()).unwrap()
}

fn jwk(kid: &str) -> Value {
    json!({
        "kty": "OKP",
        "crv": "Ed25519",
        "alg": "EdDSA",
        "kid": kid,
        "use": "sig",
        "key_ops": ["verify"],
        "x": PUBLIC_X
    })
}

#[test]
fn configuration_is_strict_bounded_canonical_and_redacted() {
    let value = source();
    let parsed = config(&value);
    assert_eq!(parsed.policy_epoch(), 17);
    assert_eq!(parsed.issuers().len(), 1);
    assert_eq!(
        parsed
            .issuer("https://identity.example/tenant")
            .unwrap()
            .discovery_url()
            .as_str(),
        "https://identity.example/tenant/.well-known/openid-configuration"
    );
    assert_eq!(parsed.refresh().maximum_parallel_fetches(), 4);
    assert_eq!(parsed.refresh().failure_jitter_percent(), 20);
    let debug = format!("{parsed:?}");
    assert!(!debug.contains("identity.example"));
    assert!(!debug.contains("/var/lib/cognivium"));

    let mut schedule_changed = value.clone();
    schedule_changed["refresh"]["maximum_seconds"] = json!(600);
    assert_eq!(
        parsed.semantic_digest(),
        config(&schedule_changed).semantic_digest()
    );

    let mut policy_changed = value.clone();
    policy_changed["issuers"][0]["capability_ceiling"] = json!(["resource.read"]);
    assert_ne!(
        parsed.semantic_digest(),
        config(&policy_changed).semantic_digest()
    );
}

#[test]
fn configuration_rejects_duplicates_unknowns_unsupported_algorithms_and_paths() {
    let duplicate = br#"{
        "format":"cognivium.authorization-oidc.v1",
        "format":"cognivium.authorization-oidc.v1"
    }"#;
    assert_eq!(
        OidcConfig::from_json(duplicate, &registry())
            .unwrap_err()
            .kind(),
        OidcErrorKind::Configuration
    );

    let mut value = source();
    value["unexpected"] = json!(true);
    assert!(OidcConfig::from_json(&serde_json::to_vec(&value).unwrap(), &registry()).is_err());

    let mut value = source();
    value["issuers"][0]["algorithms"] = json!(["HS256"]);
    assert!(OidcConfig::from_json(&serde_json::to_vec(&value).unwrap(), &registry()).is_err());

    let mut value = source();
    value["network"]["cache_directory"] = json!("../cache");
    assert!(OidcConfig::from_json(&serde_json::to_vec(&value).unwrap(), &registry()).is_err());

    let mut value = source();
    value["issuers"][0]["issuer"] = json!("https://IDENTITY.example/tenant");
    assert!(OidcConfig::from_json(&serde_json::to_vec(&value).unwrap(), &registry()).is_err());
}

#[test]
fn discovery_requires_exact_issuer_and_bounded_jwks_binding() {
    let parsed = config(&source());
    let policy = parsed.issuers().next().unwrap();
    let accepted = br#"{
        "issuer":"https://identity.example/tenant",
        "jwks_uri":"https://identity.example/keys",
        "authorization_endpoint":"https://identity.example/login"
    }"#;
    assert_eq!(
        validate_discovery(accepted, policy).unwrap().uri().as_str(),
        "https://identity.example/keys"
    );

    for rejected in [
        br#"{"issuer":"https://other.example/tenant","jwks_uri":"https://identity.example/keys"}"#
            .as_slice(),
        br#"{"issuer":"https://identity.example/tenant","jwks_uri":"https://other.example/keys"}"#
            .as_slice(),
        br#"{"issuer":"https://identity.example/tenant","jwks_uri":"http://identity.example/keys"}"#
            .as_slice(),
        br#"{"issuer":"https://identity.example/tenant","issuer":"https://identity.example/tenant","jwks_uri":"https://identity.example/keys"}"#
            .as_slice(),
    ] {
        assert_eq!(
            validate_discovery(rejected, policy).unwrap_err().kind(),
            OidcErrorKind::Discovery
        );
    }

    let mut explicit = source();
    explicit["issuers"][0]["jwks_uri"] = json!("https://keys.example/jwks?tenant=one");
    let explicit = config(&explicit);
    let discovered = validate_discovery(
        br#"{"issuer":"https://identity.example/tenant","jwks_uri":"https://keys.example/jwks?tenant=one"}"#,
        explicit.issuers().next().unwrap(),
    )
    .unwrap();
    assert_eq!(
        discovered.uri().as_str(),
        "https://keys.example/jwks?tenant=one"
    );
}

#[test]
fn composition_is_order_independent_and_reuses_strict_trust_verification() {
    let parsed = config(&source());
    let issuer = "https://identity.example/tenant".to_owned();
    let first = serde_json::to_vec(&json!({"keys": [jwk("b"), jwk("a")]})).unwrap();
    let second = serde_json::to_vec(&json!({"keys": [jwk("a"), jwk("b")]})).unwrap();
    let one = BTreeMap::from([(issuer.clone(), first)]);
    let two = BTreeMap::from([(issuer.clone(), second)]);
    let composed = compose_trust(&parsed, &one, 23, &registry()).unwrap();
    let reordered = compose_trust(&parsed, &two, 24, &registry()).unwrap();
    assert_eq!(composed.snapshot().policy_generation(), 23);
    assert!(composed.snapshot().issuer(&issuer).is_some());
    assert_eq!(composed.semantic_digest(), reordered.semantic_digest());
    assert_ne!(composed.encoded(), reordered.encoded());
    assert!(!format!("{composed:?}").contains(PUBLIC_X));

    let mut private = jwk("private");
    private["d"] = json!(PUBLIC_X);
    let invalid = BTreeMap::from([(
        issuer.clone(),
        serde_json::to_vec(&json!({"keys": [private]})).unwrap(),
    )]);
    assert_eq!(
        compose_trust(&parsed, &invalid, 25, &registry())
            .unwrap_err()
            .kind(),
        OidcErrorKind::Composition
    );
    assert!(compose_trust(&parsed, &BTreeMap::new(), 25, &registry()).is_err());
    assert!(compose_trust(&parsed, &one, 0, &registry()).is_err());
}

#[test]
fn jwks_framing_rejects_duplicate_kid_unknown_root_and_oversize_input() {
    let parsed = config(&source());
    let issuer = "https://identity.example/tenant".to_owned();
    for source in [
        serde_json::to_vec(&json!({"keys": [jwk("same"), jwk("same")]})).unwrap(),
        serde_json::to_vec(&json!({"keys": [jwk("one")], "extra": true})).unwrap(),
        vec![b' '; crate::MAXIMUM_JWKS_BYTES + 1],
    ] {
        let remote = BTreeMap::from([(issuer.clone(), source)]);
        assert_eq!(
            compose_trust(&parsed, &remote, 18, &registry())
                .unwrap_err()
                .kind(),
            OidcErrorKind::Jwks
        );
    }
}
