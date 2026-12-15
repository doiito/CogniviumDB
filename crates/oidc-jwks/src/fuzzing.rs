//! Narrow entry points that exercise production OIDC parsers from fuzz targets.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use cognivium_auth_token::SignatureAlgorithmRegistry;

use crate::cache::CacheRecord;
use crate::{MAXIMUM_CONFIG_BYTES, OidcConfig, compose_trust, validate_discovery};

const ISSUER: &str = "https://identity.example/tenant";
const VALID_CONFIGURATION: &[u8] = br#"{
  "format":"cognivium.authorization-oidc.v1",
  "policy_epoch":1,
  "refresh":{
    "minimum_seconds":30,
    "maximum_seconds":300,
    "stale_if_error_seconds":3600,
    "connect_timeout_millis":1000,
    "request_timeout_millis":5000,
    "failure_backoff_initial_millis":500,
    "failure_backoff_maximum_seconds":60,
    "failure_jitter_percent":20,
    "maximum_parallel_fetches":4
  },
  "network":{
    "address_scope":"public",
    "cache_directory":"/var/lib/cognivium/oidc-fuzz-unused"
  },
  "issuers":[{
    "issuer":"https://identity.example/tenant",
    "jwks_uri":"https://identity.example/keys",
    "audiences":["cogniviumdb"],
    "algorithms":["EdDSA"],
    "maximum_lifetime_seconds":300,
    "clock_skew_seconds":5,
    "capability_ceiling":["knowledge.read"],
    "workspace_required":false,
    "purpose_required":false
  }]
}"#;

fn algorithms() -> &'static SignatureAlgorithmRegistry {
    static ALGORITHMS: OnceLock<SignatureAlgorithmRegistry> = OnceLock::new();
    ALGORITHMS.get_or_init(|| {
        SignatureAlgorithmRegistry::production()
            .expect("production signature registry is compile-time valid")
    })
}

fn configuration() -> &'static OidcConfig {
    static CONFIGURATION: OnceLock<OidcConfig> = OnceLock::new();
    CONFIGURATION.get_or_init(|| {
        OidcConfig::from_json(VALID_CONFIGURATION, algorithms())
            .expect("fixed OIDC fuzz policy is valid")
    })
}

/// Exercises strict local configuration and Discovery binding with the same
/// bytes. Independent seeds drive each parser into its valid and invalid paths.
pub fn exercise_config_and_discovery(data: &[u8]) {
    if data.len() > MAXIMUM_CONFIG_BYTES {
        return;
    }
    let _ = OidcConfig::from_json(data, algorithms());
    let policy = configuration()
        .issuers()
        .next()
        .expect("fixed OIDC fuzz policy contains one issuer");
    let _ = validate_discovery(data, policy);
}

/// Exercises production JWKS composition and sealed cache record decoding.
pub fn exercise_jwks_and_cache(data: &[u8]) {
    if data.len() > MAXIMUM_CONFIG_BYTES {
        return;
    }
    let mut remote = BTreeMap::new();
    remote.insert(ISSUER.to_owned(), data.to_vec());
    let _ = compose_trust(configuration(), &remote, 1, algorithms());
    let _ = CacheRecord::decode(data);
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID_CACHE: &[u8] = br#"{"format":"cognivium.oidc-cache.v1","issuers":[{"discovery":"e30","discovery_etag":null,"issuer":"https://identity.example","jwks":"e30","jwks_etag":null}],"policy_digest":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","policy_epoch":1,"policy_generation":1,"previous_seal":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","seal":"l2hVIJgVXsq-5oQbWML2R0i6ImKYM88LOkb1S7pZ7Ls","semantic_digest":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","sequence":1,"validated_at_unix_seconds":1}"#;

    #[test]
    fn harnesses_reach_valid_and_adversarial_production_paths() {
        let discovery = br#"{"issuer":"https://identity.example/tenant","jwks_uri":"https://identity.example/keys"}"#;
        let jwks = br#"{"keys":[{"alg":"EdDSA","crv":"Ed25519","key_ops":["verify"],"kid":"key","kty":"OKP","use":"sig","x":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}]}"#;
        assert!(OidcConfig::from_json(VALID_CONFIGURATION, algorithms()).is_ok());
        assert!(validate_discovery(discovery, configuration().issuers().next().unwrap()).is_ok());
        let mut remote = BTreeMap::new();
        remote.insert(ISSUER.to_owned(), jwks.to_vec());
        assert!(compose_trust(configuration(), &remote, 1, algorithms()).is_ok());
        assert!(CacheRecord::decode(VALID_CACHE).is_ok());
        for seed in [b"".as_slice(), br#"{}"#, br#"{"a":1,"a":2}"#] {
            exercise_config_and_discovery(seed);
            exercise_jwks_and_cache(seed);
        }
    }
}
