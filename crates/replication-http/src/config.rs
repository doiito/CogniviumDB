use std::fmt;
use std::time::Duration;

use cognivium_common::Digest;
use reqwest::Url;

use crate::ReplicationHttpError;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_MAX_MANIFEST_BYTES: usize = 8 * 1024 * 1024;
const MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;
const MAX_TIMEOUT: Duration = Duration::from_secs(300);
pub const MAX_REPAIR_APPLICATION_REQUEST_HEADER_BYTES: u64 = 64 * 1024;

#[derive(Clone)]
pub struct ReplicationHttpConfig {
    pub(crate) base_url: Url,
    pub(crate) bearer_token: String,
    pub(crate) connect_timeout: Duration,
    pub(crate) request_timeout: Duration,
    pub(crate) max_manifest_bytes: usize,
    pub(crate) user_agent: String,
    pub(crate) maximum_repair_request_header_bytes: u64,
    pub(crate) maximum_repair_response_header_bytes: u64,
    repair_source_configuration_digest: Digest,
}

impl fmt::Debug for ReplicationHttpConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReplicationHttpConfig")
            .field("base_url", &self.base_url)
            .field("bearer_token", &"[REDACTED]")
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("max_manifest_bytes", &self.max_manifest_bytes)
            .field(
                "maximum_repair_request_header_bytes",
                &self.maximum_repair_request_header_bytes,
            )
            .field(
                "maximum_repair_response_header_bytes",
                &self.maximum_repair_response_header_bytes,
            )
            .field("user_agent", &self.user_agent)
            .field(
                "repair_source_configuration_digest",
                &self.repair_source_configuration_digest,
            )
            .finish()
    }
}

impl ReplicationHttpConfig {
    pub fn builder(
        base_url: impl Into<String>,
        bearer_token: impl Into<String>,
    ) -> ReplicationHttpConfigBuilder {
        ReplicationHttpConfigBuilder {
            base_url: base_url.into(),
            bearer_token: bearer_token.into(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            max_manifest_bytes: DEFAULT_MAX_MANIFEST_BYTES,
            user_agent: format!("cognivium-replication/{}", env!("CARGO_PKG_VERSION")),
            allow_insecure_loopback: false,
            maximum_repair_request_header_bytes: MAX_REPAIR_APPLICATION_REQUEST_HEADER_BYTES,
            maximum_repair_response_header_bytes:
                cognivium_replication_local::GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
        }
    }

    pub fn base_url(&self) -> &Url {
        &self.base_url
    }

    pub fn repair_source_configuration_digest(&self) -> &Digest {
        &self.repair_source_configuration_digest
    }
}

#[derive(Debug, Clone)]
pub struct ReplicationHttpConfigBuilder {
    base_url: String,
    bearer_token: String,
    connect_timeout: Duration,
    request_timeout: Duration,
    max_manifest_bytes: usize,
    user_agent: String,
    allow_insecure_loopback: bool,
    maximum_repair_request_header_bytes: u64,
    maximum_repair_response_header_bytes: u64,
}

impl ReplicationHttpConfigBuilder {
    pub const fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    pub const fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    pub const fn max_manifest_bytes(mut self, bytes: usize) -> Self {
        self.max_manifest_bytes = bytes;
        self
    }

    pub fn user_agent(mut self, value: impl Into<String>) -> Self {
        self.user_agent = value.into();
        self
    }

    pub const fn allow_insecure_loopback(mut self, allow: bool) -> Self {
        self.allow_insecure_loopback = allow;
        self
    }

    pub const fn maximum_repair_response_header_bytes(mut self, bytes: u64) -> Self {
        self.maximum_repair_response_header_bytes = bytes;
        self
    }

    pub const fn maximum_repair_request_header_bytes(mut self, bytes: u64) -> Self {
        self.maximum_repair_request_header_bytes = bytes;
        self
    }

    pub fn build(self) -> Result<ReplicationHttpConfig, ReplicationHttpError> {
        let mut base_url = Url::parse(&self.base_url).map_err(|error| {
            ReplicationHttpError::configuration(format!("invalid base URL: {error}"))
        })?;
        if base_url.cannot_be_a_base()
            || !base_url.username().is_empty()
            || base_url.password().is_some()
            || base_url.query().is_some()
            || base_url.fragment().is_some()
            || !matches!(base_url.path(), "" | "/")
        {
            return Err(ReplicationHttpError::configuration(
                "base URL must be an absolute origin without user-info, path, query or fragment",
            ));
        }
        let secure = base_url.scheme() == "https";
        let loopback = base_url.scheme() == "http"
            && self.allow_insecure_loopback
            && matches!(base_url.host_str(), Some("localhost" | "127.0.0.1" | "::1"));
        if !secure && !loopback {
            return Err(ReplicationHttpError::configuration(
                "HTTPS is required unless insecure loopback is explicitly enabled",
            ));
        }
        validate_timeout("connect timeout", self.connect_timeout)?;
        validate_timeout("request timeout", self.request_timeout)?;
        if !(1..=MAX_MANIFEST_BYTES).contains(&self.max_manifest_bytes) {
            return Err(ReplicationHttpError::configuration(format!(
                "max manifest bytes must be within 1..={MAX_MANIFEST_BYTES}"
            )));
        }
        if self.maximum_repair_request_header_bytes == 0
            || self.maximum_repair_request_header_bytes
                > MAX_REPAIR_APPLICATION_REQUEST_HEADER_BYTES
        {
            return Err(ReplicationHttpError::configuration(
                "repair request header limit is invalid",
            ));
        }
        if self.maximum_repair_response_header_bytes == 0
            || self.maximum_repair_response_header_bytes
                > cognivium_replication_local::GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES
        {
            return Err(ReplicationHttpError::configuration(
                "repair response header limit is invalid",
            ));
        }
        if !(8..=16 * 1024).contains(&self.bearer_token.len())
            || self
                .bearer_token
                .bytes()
                .any(|byte| byte.is_ascii_control())
        {
            return Err(ReplicationHttpError::configuration(
                "bearer token must be 8..=16384 bytes without control bytes",
            ));
        }
        if self.user_agent.is_empty()
            || self.user_agent.len() > 256
            || !self.user_agent.is_ascii()
            || self.user_agent.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(ReplicationHttpError::configuration(
                "user agent must be 1..=256 printable ASCII bytes",
            ));
        }
        base_url.set_path("");
        let repair_source_configuration_digest = repair_source_configuration_digest(
            &base_url,
            self.connect_timeout,
            self.request_timeout,
            self.max_manifest_bytes,
            &self.user_agent,
            self.maximum_repair_request_header_bytes,
            self.maximum_repair_response_header_bytes,
        );
        Ok(ReplicationHttpConfig {
            base_url,
            bearer_token: self.bearer_token,
            connect_timeout: self.connect_timeout,
            request_timeout: self.request_timeout,
            max_manifest_bytes: self.max_manifest_bytes,
            user_agent: self.user_agent,
            maximum_repair_request_header_bytes: self.maximum_repair_request_header_bytes,
            maximum_repair_response_header_bytes: self.maximum_repair_response_header_bytes,
            repair_source_configuration_digest,
        })
    }
}

fn repair_source_configuration_digest(
    base_url: &Url,
    connect_timeout: Duration,
    request_timeout: Duration,
    max_manifest_bytes: usize,
    user_agent: &str,
    maximum_repair_request_header_bytes: u64,
    maximum_repair_response_header_bytes: u64,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-repair-http-source-configuration-v2\0");
    update_bytes(&mut hasher, base_url.as_str().as_bytes());
    update_duration(&mut hasher, connect_timeout);
    update_duration(&mut hasher, request_timeout);
    hasher.update(&(max_manifest_bytes as u64).to_be_bytes());
    update_bytes(&mut hasher, user_agent.as_bytes());
    hasher.update(&maximum_repair_request_header_bytes.to_be_bytes());
    hasher.update(&maximum_repair_response_header_bytes.to_be_bytes());
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_duration(hasher: &mut blake3::Hasher, duration: Duration) {
    hasher.update(&duration.as_secs().to_be_bytes());
    hasher.update(&duration.subsec_nanos().to_be_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn validate_timeout(name: &str, value: Duration) -> Result<(), ReplicationHttpError> {
    if value.is_zero() || value > MAX_TIMEOUT {
        Err(ReplicationHttpError::configuration(format!(
            "{name} must be within 1ns..={MAX_TIMEOUT:?}"
        )))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secure_origin_and_redacted_credentials_are_enforced() {
        let secure = ReplicationHttpConfig::builder("https://db.example", "secret-token")
            .build()
            .unwrap();
        assert_eq!(secure.base_url().as_str(), "https://db.example/");
        assert!(!format!("{secure:?}").contains("secret-token"));
        assert!(
            ReplicationHttpConfig::builder("http://127.0.0.1:8080", "secret-token")
                .build()
                .is_err()
        );
        ReplicationHttpConfig::builder("http://127.0.0.1:8080", "secret-token")
            .allow_insecure_loopback(true)
            .build()
            .unwrap();
    }

    #[test]
    fn paths_remote_plaintext_and_unbounded_limits_are_rejected() {
        for base in [
            "https://user@example.com",
            "https://example.com/root",
            "https://example.com?x=1",
            "http://example.com",
        ] {
            assert!(
                ReplicationHttpConfig::builder(base, "secret-token")
                    .allow_insecure_loopback(true)
                    .build()
                    .is_err(),
                "{base}"
            );
        }
        assert!(
            ReplicationHttpConfig::builder("https://example.com", "secret-token")
                .max_manifest_bytes(MAX_MANIFEST_BYTES + 1)
                .build()
                .is_err()
        );
        assert!(
            ReplicationHttpConfig::builder("https://example.com", "secret-token")
                .maximum_repair_request_header_bytes(0)
                .build()
                .is_err()
        );
        assert!(
            ReplicationHttpConfig::builder("https://example.com", "secret-token")
                .maximum_repair_request_header_bytes(
                    MAX_REPAIR_APPLICATION_REQUEST_HEADER_BYTES + 1,
                )
                .build()
                .is_err()
        );
        assert!(
            ReplicationHttpConfig::builder("https://example.com", "secret-token")
                .maximum_repair_response_header_bytes(0)
                .build()
                .is_err()
        );
        assert!(
            ReplicationHttpConfig::builder("https://example.com", "secret-token")
                .maximum_repair_response_header_bytes(
                    cognivium_replication_local::GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES + 1,
                )
                .build()
                .is_err()
        );
    }

    #[test]
    fn source_configuration_digest_excludes_credentials_and_binds_public_policy() {
        let base = ReplicationHttpConfig::builder("https://example.com", "first-secret")
            .build()
            .unwrap();
        let rotated = ReplicationHttpConfig::builder("https://example.com", "second-secret")
            .build()
            .unwrap();
        assert_eq!(
            base.repair_source_configuration_digest(),
            rotated.repair_source_configuration_digest()
        );

        let changed = [
            ReplicationHttpConfig::builder("https://other.example.com", "first-secret")
                .build()
                .unwrap(),
            ReplicationHttpConfig::builder("https://example.com", "first-secret")
                .connect_timeout(Duration::from_secs(6))
                .build()
                .unwrap(),
            ReplicationHttpConfig::builder("https://example.com", "first-secret")
                .request_timeout(Duration::from_secs(31))
                .build()
                .unwrap(),
            ReplicationHttpConfig::builder("https://example.com", "first-secret")
                .max_manifest_bytes(DEFAULT_MAX_MANIFEST_BYTES - 1)
                .build()
                .unwrap(),
            ReplicationHttpConfig::builder("https://example.com", "first-secret")
                .user_agent("different-agent")
                .build()
                .unwrap(),
            ReplicationHttpConfig::builder("https://example.com", "first-secret")
                .maximum_repair_request_header_bytes(
                    MAX_REPAIR_APPLICATION_REQUEST_HEADER_BYTES - 1,
                )
                .build()
                .unwrap(),
            ReplicationHttpConfig::builder("https://example.com", "first-secret")
                .maximum_repair_response_header_bytes(
                    cognivium_replication_local::GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES - 1,
                )
                .build()
                .unwrap(),
        ];
        for config in changed {
            assert_ne!(
                base.repair_source_configuration_digest(),
                config.repair_source_configuration_digest()
            );
        }
        assert!(!format!("{base:?}").contains("first-secret"));
    }
}
