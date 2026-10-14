#![allow(dead_code)]

mod daemon;
mod idp;
mod probe;

use std::fs::{self, File};
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::Arc;

use cognivium_auth_token::SignatureAlgorithmRegistry;
use cognivium_credentials::BearerCredential;
use cognivium_oidc_jwks::{OidcConfig, OidcFetch, ProductionOidcFetch, RefreshCoordinator};
use cognivium_testkit::signed_token::{TestIssuer, unix_seconds};
use serde_json::{Value, json};

pub use daemon::{Daemon, available_address, bounded_file};
#[allow(unused_imports)]
pub use idp::{IdpRequestCounts, ResponseMode, TlsIdp};
#[allow(unused_imports)]
pub use probe::{
    ProbeResult, client, health, request, try_wait_generation, try_wait_status, wait_generation,
    wait_status,
};

pub const AUDIENCE: &str = "cogniviumdb-oidc-e2e";

pub fn persistent_temp() -> tempfile::TempDir {
    let parent = std::env::current_dir()
        .expect("current directory")
        .join("target/oidc-production-e2e");
    fs::create_dir_all(&parent).expect("create persistent OIDC E2E parent");
    tempfile::tempdir_in(parent).expect("create persistent OIDC E2E root")
}

pub fn write_private(path: &Path, bytes: &[u8]) {
    let staging = path.with_extension("next");
    fs::write(&staging, bytes).expect("write private staging file");
    fs::set_permissions(&staging, fs::Permissions::from_mode(0o600))
        .expect("set private staging mode");
    File::open(&staging)
        .and_then(|file| file.sync_all())
        .expect("sync private staging file");
    fs::rename(&staging, path).expect("publish private file");
    File::open(path.parent().expect("private file parent"))
        .and_then(|file| file.sync_all())
        .expect("sync private file directory");
}

pub fn configuration(idp: &TlsIdp, root: &Path, epoch: u64) -> Vec<u8> {
    configuration_with_stale(idp, root, epoch, 32)
}

pub fn configuration_with_stale(
    idp: &TlsIdp,
    root: &Path,
    epoch: u64,
    stale_if_error_seconds: u64,
) -> Vec<u8> {
    assert!((32..=3_600).contains(&stale_if_error_seconds));
    serde_json::to_vec_pretty(&json!({
        "format":"cognivium.authorization-oidc.v1",
        "policy_epoch":epoch,
        "refresh": {
            "minimum_seconds":30,
            "maximum_seconds":30,
            "stale_if_error_seconds":stale_if_error_seconds,
            "connect_timeout_millis":1000,
            "request_timeout_millis":3000,
            "failure_backoff_initial_millis":100,
            "failure_backoff_maximum_seconds":1,
            "failure_jitter_percent":0,
            "maximum_parallel_fetches":1
        },
        "network": {
            "address_scope":"private",
            "cache_directory":root.join("oidc-cache").to_str().expect("UTF-8 cache path"),
            "additional_root_ca_file":root.join("ca.pem").to_str().expect("UTF-8 CA path")
        },
        "issuers":[{
            "issuer":idp.issuer(),
            "jwks_uri":idp.jwks_uri(),
            "audiences":[AUDIENCE],
            "algorithms":["EdDSA"],
            "maximum_lifetime_seconds":300,
            "clock_skew_seconds":5,
            "capability_ceiling":["metrics.read"],
            "workspace_required":false,
            "purpose_required":false
        }]
    }))
    .expect("serialize OIDC configuration")
}

pub fn key_values(issuers: &[&TestIssuer]) -> Vec<Value> {
    issuers
        .iter()
        .map(|issuer| issuer.jwks()["keys"][0].clone())
        .collect()
}

pub fn token(issuer: &TestIssuer, subject: &str) -> BearerCredential {
    issuer.token(subject, "tenant-oidc", &["metrics.read"], &["metrics"])
}

pub async fn production_refresh(idp: &TlsIdp, root: &Path) -> Result<(), String> {
    let algorithms =
        Arc::new(SignatureAlgorithmRegistry::production().map_err(|error| error.to_string())?);
    let config = OidcConfig::from_json(&configuration(idp, root, 1), &algorithms)
        .map_err(|error| error.to_string())?;
    let fetcher: Arc<dyn OidcFetch> = Arc::new(
        ProductionOidcFetch::new(
            config.refresh(),
            config.network().address_scope(),
            Some(idp.ca_pem().as_bytes()),
        )
        .map_err(|error| error.to_string())?,
    );
    RefreshCoordinator::new(fetcher, algorithms)
        .refresh(&config, None, unix_seconds())
        .await
        .map(|_| ())
        .map_err(|error| format!("{error:?} {error}"))
}
