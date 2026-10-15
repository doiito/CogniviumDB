mod certificates;
mod daemon;

use std::fs::{self, File};
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::time::Duration;

pub use certificates::CertificateFixture;
pub use daemon::{Daemon, available_address};

#[derive(Debug)]
pub struct RequestResult {
    pub status: u16,
    pub body: serde_json::Value,
}

impl RequestResult {
    pub const fn transport_failure() -> Self {
        Self {
            status: 0,
            body: serde_json::Value::Null,
        }
    }
}

pub fn persistent_temp() -> tempfile::TempDir {
    let parent = std::env::current_dir()
        .expect("current directory")
        .join("target/inbound-tls-e2e");
    fs::create_dir_all(&parent).expect("create persistent inbound TLS E2E parent");
    tempfile::tempdir_in(parent).expect("create persistent inbound TLS E2E root")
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

pub fn tls_configuration(root: &Path, generation: u64) -> Vec<u8> {
    serde_json::to_vec_pretty(&serde_json::json!({
        "format":"cognivium.transport-tls.v1",
        "generation":generation,
        "mode":"mutual-spiffe",
        "certificateChainFile":root.join("server.pem").to_str().expect("UTF-8 path"),
        "privateKeyFile":root.join("server.key").to_str().expect("UTF-8 path"),
        "clientCaFile":root.join("client-ca.pem").to_str().expect("UTF-8 path"),
        "trustDomains":["example.org"],
        "bindings":[{
            "identity":"spiffe://example.org/agents/reader",
            "tenants":["tenant-a"],
            "subjects":["agent-a"],
            "actions":["metrics.read"]
        }],
        "connections":{
            "maximumConcurrent":32,
            "maximumPerIp":16
        },
        "handshake":{
            "timeoutMillis":1000,
            "maximumConcurrent":8,
            "acceptedQueue":8
        }
    }))
    .expect("serialize TLS configuration")
}

pub fn server_tls_configuration(root: &Path, generation: u64) -> Vec<u8> {
    serde_json::to_vec_pretty(&serde_json::json!({
        "format":"cognivium.transport-tls.v1",
        "generation":generation,
        "mode":"server",
        "certificateChainFile":root.join("server.pem").to_str().expect("UTF-8 path"),
        "privateKeyFile":root.join("server.key").to_str().expect("UTF-8 path"),
        "connections":{
            "maximumConcurrent":32,
            "maximumPerIp":16
        },
        "handshake":{
            "timeoutMillis":1000,
            "maximumConcurrent":8,
            "acceptedQueue":8
        }
    }))
    .expect("serialize server TLS configuration")
}

pub fn build_client(
    root_pem: &[u8],
    identity_pem: Option<&[u8]>,
    maximum_tls_version: Option<reqwest::tls::Version>,
) -> reqwest::Client {
    let roots = reqwest::Certificate::from_pem_bundle(root_pem).expect("parse test root");
    let minimum_tls_version = if maximum_tls_version.is_some() {
        reqwest::tls::Version::TLS_1_2
    } else {
        reqwest::tls::Version::TLS_1_3
    };
    let mut builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(1))
        .timeout(Duration::from_secs(3))
        .no_proxy()
        .https_only(true)
        .tls_certs_only(roots)
        .tls_version_min(minimum_tls_version);
    if let Some(identity) = identity_pem {
        builder = builder.identity(reqwest::Identity::from_pem(identity).expect("parse identity"));
    }
    if let Some(version) = maximum_tls_version {
        builder = builder.tls_version_max(version);
    }
    builder.build().expect("build TLS client")
}
