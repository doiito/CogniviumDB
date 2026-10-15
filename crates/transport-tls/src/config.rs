use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::Deserialize;

use crate::error::{boundary, configuration};
use crate::{SpiffeId, TlsError, TlsErrorKind};

const FORMAT: &str = "cognivium.transport-tls.v1";
pub const MAXIMUM_CONFIG_BYTES: usize = 1024 * 1024;
pub const MAXIMUM_CERTIFICATE_PEM_BYTES: u64 = 1024 * 1024;
pub const MAXIMUM_PRIVATE_KEY_PEM_BYTES: u64 = 64 * 1024;
pub const MAXIMUM_CA_PEM_BYTES: u64 = 4 * 1024 * 1024;
pub const MAXIMUM_CRL_PEM_BYTES: u64 = 4 * 1024 * 1024;
pub const MAXIMUM_CERTIFICATE_CHAIN: usize = 16;
pub const MAXIMUM_CA_CERTIFICATES: usize = 256;
pub(crate) const MAXIMUM_CRLS: usize = 256;
const MAXIMUM_TRUST_DOMAINS: usize = 64;
const MAXIMUM_BINDINGS: usize = 4_096;
const MAXIMUM_BINDING_VALUES: usize = 256;
const MAXIMUM_IDENTIFIER_BYTES: usize = 128;
const MAXIMUM_ACTION_BYTES: usize = 64;
const MAXIMUM_JSON_DEPTH: usize = 8;
const MAXIMUM_JSON_NODES: usize = 32_768;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportTlsMode {
    Server,
    MutualSpiffe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandshakeLimits {
    timeout: Duration,
    maximum_concurrent: usize,
    accepted_queue: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionLimits {
    maximum_concurrent: usize,
    maximum_per_ip: usize,
}

impl ConnectionLimits {
    #[must_use]
    pub const fn maximum_concurrent(self) -> usize {
        self.maximum_concurrent
    }

    #[must_use]
    pub const fn maximum_per_ip(self) -> usize {
        self.maximum_per_ip
    }
}

impl HandshakeLimits {
    #[must_use]
    pub const fn timeout(self) -> Duration {
        self.timeout
    }

    #[must_use]
    pub const fn maximum_concurrent(self) -> usize {
        self.maximum_concurrent
    }

    #[must_use]
    pub const fn accepted_queue(self) -> usize {
        self.accepted_queue
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct BindingConfig {
    identity: SpiffeId,
    tenants: BTreeSet<String>,
    subjects: BTreeSet<String>,
    actions: BTreeSet<String>,
}

impl BindingConfig {
    #[must_use]
    pub fn identity(&self) -> &SpiffeId {
        &self.identity
    }

    #[must_use]
    pub fn tenants(&self) -> &BTreeSet<String> {
        &self.tenants
    }

    #[must_use]
    pub fn subjects(&self) -> &BTreeSet<String> {
        &self.subjects
    }

    #[must_use]
    pub fn actions(&self) -> &BTreeSet<String> {
        &self.actions
    }
}

impl fmt::Debug for BindingConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BindingConfig")
            .field("identity", &"[REDACTED]")
            .field("tenant_count", &self.tenants.len())
            .field("subject_count", &self.subjects.len())
            .field("action_count", &self.actions.len())
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct TransportTlsConfig {
    generation: u64,
    mode: TransportTlsMode,
    certificate_chain_file: PathBuf,
    private_key_file: PathBuf,
    client_ca_file: Option<PathBuf>,
    client_crl_file: Option<PathBuf>,
    trust_domains: BTreeSet<String>,
    bindings: BTreeMap<SpiffeId, BindingConfig>,
    connections: ConnectionLimits,
    handshake: HandshakeLimits,
}

impl fmt::Debug for TransportTlsConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TransportTlsConfig")
            .field("generation", &self.generation)
            .field("mode", &self.mode)
            .field("certificate_chain_file", &"[REDACTED]")
            .field("private_key_file", &"[REDACTED]")
            .field(
                "client_ca_file",
                &self.client_ca_file.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "client_crl_file",
                &self.client_crl_file.as_ref().map(|_| "[REDACTED]"),
            )
            .field("trust_domain_count", &self.trust_domains.len())
            .field("binding_count", &self.bindings.len())
            .field("connections", &self.connections)
            .field("handshake", &self.handshake)
            .finish()
    }
}

impl TransportTlsConfig {
    pub fn from_json(
        bytes: &[u8],
        is_known_action: impl Fn(&str) -> bool,
    ) -> Result<Self, TlsError> {
        let value = cognivium_strict_json::parse_strict_json(
            bytes,
            MAXIMUM_CONFIG_BYTES,
            MAXIMUM_JSON_DEPTH,
            MAXIMUM_JSON_NODES,
        )
        .map_err(|_| configuration("TLS configuration JSON is invalid"))?;
        let raw: RawConfig = serde_json::from_value(value)
            .map_err(|_| configuration("TLS configuration schema is invalid"))?;
        if raw.format != FORMAT || raw.generation == 0 {
            return Err(configuration("TLS format or generation is invalid"));
        }
        validate_path(&raw.certificate_chain_file)?;
        validate_path(&raw.private_key_file)?;
        if let Some(path) = &raw.client_ca_file {
            validate_path(path)?;
        }
        if let Some(path) = &raw.client_crl_file {
            validate_path(path)?;
        }
        let connections = validate_connections(raw.connections)?;
        let handshake = validate_handshake(raw.handshake)?;
        if handshake.maximum_concurrent() > connections.maximum_concurrent()
            || handshake.accepted_queue() > connections.maximum_concurrent()
        {
            return Err(configuration(
                "TLS handshake limits cannot exceed the connection limit",
            ));
        }
        let mode = match raw.mode {
            RawMode::Server => TransportTlsMode::Server,
            RawMode::MutualSpiffe => TransportTlsMode::MutualSpiffe,
        };
        let trust_domains = unique_values(
            raw.trust_domains,
            MAXIMUM_TRUST_DOMAINS,
            validate_trust_domain,
            "TLS trust domains are invalid",
        )?;
        let bindings = validate_bindings(raw.bindings, &trust_domains, is_known_action)?;
        match mode {
            TransportTlsMode::Server
                if raw.client_ca_file.is_some()
                    || raw.client_crl_file.is_some()
                    || !trust_domains.is_empty()
                    || !bindings.is_empty() =>
            {
                return Err(configuration(
                    "server TLS mode cannot contain client identity settings",
                ));
            }
            TransportTlsMode::MutualSpiffe
                if raw.client_ca_file.is_none()
                    || trust_domains.is_empty()
                    || bindings.is_empty() =>
            {
                return Err(configuration(
                    "mutual TLS mode requires CA, trust domains, and bindings",
                ));
            }
            _ => {}
        }
        Ok(Self {
            generation: raw.generation,
            mode,
            certificate_chain_file: raw.certificate_chain_file,
            private_key_file: raw.private_key_file,
            client_ca_file: raw.client_ca_file,
            client_crl_file: raw.client_crl_file,
            trust_domains,
            bindings,
            connections,
            handshake,
        })
    }

    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    #[must_use]
    pub const fn mode(&self) -> TransportTlsMode {
        self.mode
    }

    #[must_use]
    pub fn certificate_chain_file(&self) -> &Path {
        &self.certificate_chain_file
    }

    #[must_use]
    pub fn private_key_file(&self) -> &Path {
        &self.private_key_file
    }

    #[must_use]
    pub fn client_ca_file(&self) -> Option<&Path> {
        self.client_ca_file.as_deref()
    }

    #[must_use]
    pub fn client_crl_file(&self) -> Option<&Path> {
        self.client_crl_file.as_deref()
    }

    #[must_use]
    pub fn trust_domains(&self) -> &BTreeSet<String> {
        &self.trust_domains
    }

    #[must_use]
    pub fn bindings(&self) -> &BTreeMap<SpiffeId, BindingConfig> {
        &self.bindings
    }

    #[must_use]
    pub const fn handshake(&self) -> HandshakeLimits {
        self.handshake
    }

    #[must_use]
    pub const fn connections(&self) -> ConnectionLimits {
        self.connections
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawConfig {
    format: String,
    generation: u64,
    mode: RawMode,
    certificate_chain_file: PathBuf,
    private_key_file: PathBuf,
    #[serde(default)]
    client_ca_file: Option<PathBuf>,
    #[serde(default)]
    client_crl_file: Option<PathBuf>,
    #[serde(default)]
    trust_domains: Vec<String>,
    #[serde(default)]
    bindings: Vec<RawBinding>,
    #[serde(default)]
    connections: RawConnections,
    #[serde(default)]
    handshake: RawHandshake,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum RawMode {
    Server,
    MutualSpiffe,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawBinding {
    identity: String,
    tenants: Vec<String>,
    #[serde(default)]
    subjects: Vec<String>,
    #[serde(default)]
    actions: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawHandshake {
    #[serde(default = "default_timeout_millis")]
    timeout_millis: u64,
    #[serde(default = "default_maximum_concurrent")]
    maximum_concurrent: usize,
    #[serde(default = "default_accepted_queue")]
    accepted_queue: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawConnections {
    #[serde(default = "default_maximum_connections")]
    maximum_concurrent: usize,
    #[serde(default = "default_maximum_connections_per_ip")]
    maximum_per_ip: usize,
}

impl Default for RawConnections {
    fn default() -> Self {
        Self {
            maximum_concurrent: default_maximum_connections(),
            maximum_per_ip: default_maximum_connections_per_ip(),
        }
    }
}

impl Default for RawHandshake {
    fn default() -> Self {
        Self {
            timeout_millis: default_timeout_millis(),
            maximum_concurrent: default_maximum_concurrent(),
            accepted_queue: default_accepted_queue(),
        }
    }
}

const fn default_timeout_millis() -> u64 {
    5_000
}

const fn default_maximum_concurrent() -> usize {
    256
}

const fn default_accepted_queue() -> usize {
    256
}

const fn default_maximum_connections() -> usize {
    512
}

const fn default_maximum_connections_per_ip() -> usize {
    128
}

fn validate_connections(raw: RawConnections) -> Result<ConnectionLimits, TlsError> {
    if !(1..=4_096).contains(&raw.maximum_concurrent)
        || !(1..=4_096).contains(&raw.maximum_per_ip)
        || raw.maximum_per_ip > raw.maximum_concurrent
    {
        return Err(boundary("TLS connection limits are invalid"));
    }
    Ok(ConnectionLimits {
        maximum_concurrent: raw.maximum_concurrent,
        maximum_per_ip: raw.maximum_per_ip,
    })
}

fn validate_handshake(raw: RawHandshake) -> Result<HandshakeLimits, TlsError> {
    if !(100..=30_000).contains(&raw.timeout_millis)
        || !(1..=4_096).contains(&raw.maximum_concurrent)
        || !(1..=4_096).contains(&raw.accepted_queue)
    {
        return Err(boundary("TLS handshake limits are invalid"));
    }
    Ok(HandshakeLimits {
        timeout: Duration::from_millis(raw.timeout_millis),
        maximum_concurrent: raw.maximum_concurrent,
        accepted_queue: raw.accepted_queue,
    })
}

fn validate_bindings(
    raw: Vec<RawBinding>,
    trust_domains: &BTreeSet<String>,
    is_known_action: impl Fn(&str) -> bool,
) -> Result<BTreeMap<SpiffeId, BindingConfig>, TlsError> {
    if raw.len() > MAXIMUM_BINDINGS {
        return Err(boundary("TLS binding count exceeds its boundary"));
    }
    let mut output = BTreeMap::new();
    for binding in raw {
        let identity = SpiffeId::parse(&binding.identity)?;
        if !trust_domains.contains(identity.trust_domain()) {
            return Err(configuration("TLS binding trust domain is not allowed"));
        }
        let tenants = unique_values(
            binding.tenants,
            MAXIMUM_BINDING_VALUES,
            validate_identifier,
            "TLS binding tenants are invalid",
        )?;
        if tenants.is_empty() {
            return Err(configuration("TLS binding tenants cannot be empty"));
        }
        let subjects = unique_values(
            binding.subjects,
            MAXIMUM_BINDING_VALUES,
            validate_identifier,
            "TLS binding subjects are invalid",
        )?;
        let actions = unique_values(
            binding.actions,
            MAXIMUM_BINDING_VALUES,
            |value| validate_action(value) && is_known_action(value),
            "TLS binding actions are invalid",
        )?;
        let record = BindingConfig {
            identity: identity.clone(),
            tenants,
            subjects,
            actions,
        };
        if output.insert(identity, record).is_some() {
            return Err(configuration("TLS binding identities must be unique"));
        }
    }
    Ok(output)
}

fn unique_values(
    values: Vec<String>,
    maximum: usize,
    validate: impl Fn(&str) -> bool,
    error: &'static str,
) -> Result<BTreeSet<String>, TlsError> {
    if values.len() > maximum {
        return Err(boundary(error));
    }
    let mut output = BTreeSet::new();
    for value in values {
        if !validate(&value) || !output.insert(value) {
            return Err(configuration(error));
        }
    }
    Ok(output)
}

fn validate_path(path: &Path) -> Result<(), TlsError> {
    if !path.is_absolute() || path.to_str().is_none() {
        Err(TlsError::new(
            TlsErrorKind::Path,
            "TLS material path must be absolute UTF-8",
        ))
    } else {
        Ok(())
    }
}

pub(crate) fn validate_trust_domain(value: &str) -> bool {
    if value.is_empty() || value.len() > 253 || value.bytes().any(|byte| byte.is_ascii_uppercase())
    {
        return false;
    }
    value.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            && label
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            && label
                .as_bytes()
                .last()
                .is_some_and(u8::is_ascii_alphanumeric)
    })
}

fn validate_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAXIMUM_IDENTIFIER_BYTES
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-' | b'/')
        })
}

fn validate_action(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAXIMUM_ACTION_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'.')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(mode: &str, extra: &str) -> Vec<u8> {
        format!(
            r#"{{
                "format":"cognivium.transport-tls.v1",
                "generation":7,
                "mode":"{mode}",
                "certificateChainFile":"/run/tls/server.pem",
                "privateKeyFile":"/run/tls/server.key"{extra}
            }}"#
        )
        .into_bytes()
    }

    #[test]
    fn server_mode_defaults_and_rejects_identity_material() {
        let parsed = TransportTlsConfig::from_json(&config("server", ""), |_| true).unwrap();
        assert_eq!(parsed.mode(), TransportTlsMode::Server);
        assert_eq!(parsed.handshake().timeout(), Duration::from_secs(5));
        assert_eq!(parsed.handshake().maximum_concurrent(), 256);
        assert_eq!(parsed.connections().maximum_concurrent(), 512);
        assert_eq!(parsed.connections().maximum_per_ip(), 128);
        assert!(
            TransportTlsConfig::from_json(
                &config("server", r#", "clientCaFile":"/run/tls/ca.pem""#),
                |_| true
            )
            .is_err()
        );
    }

    #[test]
    fn mutual_mode_requires_complete_unique_bindings_and_known_actions() {
        let extra = r#",
            "clientCaFile":"/run/tls/ca.pem",
            "trustDomains":["example.org"],
            "bindings":[{
                "identity":"spiffe://example.org/agents/reader",
                "tenants":["tenant-a"],
                "subjects":["agent-a"],
                "actions":["knowledge.read"]
            }]"#;
        let parsed = TransportTlsConfig::from_json(&config("mutual-spiffe", extra), |action| {
            action == "knowledge.read"
        })
        .unwrap();
        assert_eq!(parsed.bindings().len(), 1);
        assert!(TransportTlsConfig::from_json(&config("mutual-spiffe", extra), |_| false).is_err());

        let duplicate = extra.replace(
            r#""tenants":["tenant-a"]"#,
            r#""tenants":["tenant-a","tenant-a"]"#,
        );
        assert!(
            TransportTlsConfig::from_json(&config("mutual-spiffe", &duplicate), |_| true).is_err()
        );
    }

    #[test]
    fn strict_json_paths_generations_and_handshake_boundaries_fail_closed() {
        let duplicate = config("server", r#", "generation":8"#);
        assert!(TransportTlsConfig::from_json(&duplicate, |_| true).is_err());
        let relative = String::from_utf8(config("server", ""))
            .unwrap()
            .replace("/run/tls/server.pem", "relative.pem");
        assert!(TransportTlsConfig::from_json(relative.as_bytes(), |_| true).is_err());
        let zero = String::from_utf8(config("server", ""))
            .unwrap()
            .replace(r#""generation":7"#, r#""generation":0"#);
        assert!(TransportTlsConfig::from_json(zero.as_bytes(), |_| true).is_err());
        for handshake in [
            r#", "handshake":{"timeoutMillis":99}"#,
            r#", "handshake":{"maximumConcurrent":4097}"#,
            r#", "handshake":{"acceptedQueue":0}"#,
        ] {
            assert!(TransportTlsConfig::from_json(&config("server", handshake), |_| true).is_err());
        }
        for limits in [
            r#", "connections":{"maximumConcurrent":0}"#,
            r#", "connections":{"maximumPerIp":4097}"#,
            r#", "connections":{"maximumConcurrent":2,"maximumPerIp":3}"#,
            r#", "connections":{"unknown":1}"#,
            r#", "connections":{"maximumConcurrent":2}, "handshake":{"maximumConcurrent":3}"#,
            r#", "connections":{"maximumConcurrent":2}, "handshake":{"acceptedQueue":3}"#,
        ] {
            assert!(TransportTlsConfig::from_json(&config("server", limits), |_| true).is_err());
        }
    }
}
