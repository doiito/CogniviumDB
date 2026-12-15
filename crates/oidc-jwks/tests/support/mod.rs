use std::fs;
use std::path::{Path, PathBuf};

use cognivium_auth_token::SignatureAlgorithmRegistry;
use cognivium_oidc_jwks::{FetchKind, FetchRequest, OidcConfig};
use serde_json::json;

pub const ISSUER_COUNT: usize = 32;
pub const PARALLELISM: usize = 8;
const PUBLIC_X: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

pub fn response_body(request: &FetchRequest) -> Vec<u8> {
    let host = request.uri().host_str().unwrap();
    let index = host
        .strip_prefix("identity-")
        .and_then(|value| value.strip_suffix(".example"))
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap();
    let issuer = format!("https://{host}/tenant");
    match request.kind() {
        FetchKind::Discovery => serde_json::to_vec(&json!({
            "issuer": issuer,
            "jwks_uri": format!("https://{host}/keys")
        }))
        .unwrap(),
        FetchKind::Jwks => serde_json::to_vec(&json!({
            "keys": [{
                "kty":"OKP", "crv":"Ed25519", "alg":"EdDSA",
                "kid":format!("key-{index:02}"), "use":"sig",
                "key_ops":["verify"], "x":PUBLIC_X
            }]
        }))
        .unwrap(),
    }
}

pub fn configuration(cache: &Path) -> OidcConfig {
    let issuers = (0..ISSUER_COUNT)
        .map(|index| {
            json!({
                "issuer":format!("https://identity-{index:02}.example/tenant"),
                "jwks_uri":format!("https://identity-{index:02}.example/keys"),
                "audiences":["cogniviumdb"], "algorithms":["EdDSA"],
                "maximum_lifetime_seconds":300, "clock_skew_seconds":5,
                "capability_ceiling":["metrics.read"],
                "workspace_required":false, "purpose_required":false
            })
        })
        .collect::<Vec<_>>();
    let source = json!({
        "format":"cognivium.authorization-oidc.v1", "policy_epoch":1,
        "refresh": {
            "minimum_seconds":30, "maximum_seconds":300,
            "stale_if_error_seconds":3600, "connect_timeout_millis":1000,
            "request_timeout_millis":5000, "failure_backoff_initial_millis":500,
            "failure_backoff_maximum_seconds":60, "failure_jitter_percent":20,
            "maximum_parallel_fetches":PARALLELISM
        },
        "network":{"address_scope":"public", "cache_directory":cache.to_str().unwrap()},
        "issuers":issuers
    });
    OidcConfig::from_json(
        &serde_json::to_vec(&source).unwrap(),
        &SignatureAlgorithmRegistry::production().unwrap(),
    )
    .unwrap()
}

pub fn persistent_temp(variable: &str, default_leaf: &str) -> tempfile::TempDir {
    let parent = std::env::var_os(variable)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::current_dir()
                .unwrap()
                .join("target")
                .join(default_leaf)
        });
    assert!(parent.is_absolute());
    assert!(!parent.starts_with("/tmp"));
    assert!(!parent.starts_with("/dev/shm"));
    fs::create_dir_all(&parent).unwrap();
    tempfile::tempdir_in(parent).unwrap()
}

pub fn resident_bytes() -> u64 {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let kib = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.split_whitespace().next())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap();
    kib.saturating_mul(1_024)
}

pub fn file_descriptors() -> usize {
    fs::read_dir("/proc/self/fd").unwrap().count()
}

pub fn percentile(samples: &[u64], numerator: usize, denominator: usize) -> u64 {
    let index = samples
        .len()
        .saturating_mul(numerator)
        .div_ceil(denominator)
        .saturating_sub(1)
        .min(samples.len().saturating_sub(1));
    samples[index]
}
