use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use cognivium_credentials::BearerCredential;
use reqwest::Url;

use crate::ClientError;
use crate::tls::{TlsClientMaterial, TlsClientPaths, load_tls_material};

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_MESSAGE_BYTES: usize = 256 * 1024 * 1024;
const MAX_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone)]
pub struct ClientConfig {
    pub(crate) base_url: Url,
    pub(crate) bearer_token: BearerCredential,
    pub(crate) connect_timeout: Duration,
    pub(crate) request_timeout: Duration,
    pub(crate) max_request_bytes: usize,
    pub(crate) max_response_bytes: usize,
    pub(crate) user_agent: String,
    pub(crate) tls: TlsClientMaterial,
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClientConfig")
            .field("base_url", &self.base_url)
            .field("bearer_token", &"[REDACTED]")
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("max_request_bytes", &self.max_request_bytes)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("user_agent", &self.user_agent)
            .field("tls", &self.tls)
            .finish()
    }
}

impl ClientConfig {
    pub fn builder(
        base_url: impl Into<String>,
        bearer_token: impl Into<String>,
    ) -> ClientConfigBuilder {
        ClientConfigBuilder {
            base_url: base_url.into(),
            bearer_token: bearer_token.into(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            user_agent: format!("cognivium-rust/{}", env!("CARGO_PKG_VERSION")),
            allow_insecure_loopback: false,
            tls: TlsClientPaths::default(),
        }
    }

    pub fn base_url(&self) -> &Url {
        &self.base_url
    }

    pub const fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }

    pub const fn max_request_bytes(&self) -> usize {
        self.max_request_bytes
    }
}

#[derive(Clone)]
pub struct ClientConfigBuilder {
    base_url: String,
    bearer_token: String,
    connect_timeout: Duration,
    request_timeout: Duration,
    max_request_bytes: usize,
    max_response_bytes: usize,
    user_agent: String,
    allow_insecure_loopback: bool,
    tls: TlsClientPaths,
}

impl fmt::Debug for ClientConfigBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClientConfigBuilder")
            .field("base_url", &self.base_url)
            .field("bearer_token", &"[REDACTED]")
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("max_request_bytes", &self.max_request_bytes)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("user_agent", &self.user_agent)
            .field("allow_insecure_loopback", &self.allow_insecure_loopback)
            .field("tls", &self.tls)
            .finish()
    }
}

impl ClientConfigBuilder {
    pub const fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    pub const fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    pub const fn max_response_bytes(mut self, bytes: usize) -> Self {
        self.max_response_bytes = bytes;
        self
    }

    pub const fn max_request_bytes(mut self, bytes: usize) -> Self {
        self.max_request_bytes = bytes;
        self
    }

    pub fn user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = user_agent.into();
        self
    }

    pub const fn allow_insecure_loopback(mut self, allow: bool) -> Self {
        self.allow_insecure_loopback = allow;
        self
    }

    pub fn server_ca_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.tls.server_ca_file = Some(path.into());
        self
    }

    pub fn client_certificate_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.tls.client_certificate_file = Some(path.into());
        self
    }

    pub fn client_private_key_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.tls.client_private_key_file = Some(path.into());
        self
    }

    pub fn server_name(mut self, name: impl Into<String>) -> Self {
        self.tls.server_name = Some(name.into());
        self
    }

    pub fn build(self) -> Result<ClientConfig, ClientError> {
        let mut base_url = Url::parse(&self.base_url)
            .map_err(|error| ClientError::configuration(format!("invalid base URL: {error}")))?;
        if base_url.cannot_be_a_base()
            || !base_url.username().is_empty()
            || base_url.password().is_some()
            || base_url.query().is_some()
            || base_url.fragment().is_some()
        {
            return Err(ClientError::configuration(
                "base URL must be an absolute origin without user-info, query or fragment",
            ));
        }
        if base_url.path() != "/" && !base_url.path().is_empty() {
            return Err(ClientError::configuration(
                "base URL must not contain a path",
            ));
        }
        let secure = base_url.scheme() == "https";
        let insecure_loopback = base_url.scheme() == "http"
            && self.allow_insecure_loopback
            && is_loopback_host(base_url.host_str());
        if !secure && !insecure_loopback {
            return Err(ClientError::configuration(
                "HTTPS is required unless insecure loopback is explicitly enabled",
            ));
        }
        validate_timeout("connect timeout", self.connect_timeout)?;
        validate_timeout("request timeout", self.request_timeout)?;
        if self.max_request_bytes == 0 || self.max_request_bytes > MAX_MESSAGE_BYTES {
            return Err(ClientError::configuration(format!(
                "max_request_bytes must be within 1..={MAX_MESSAGE_BYTES}"
            )));
        }
        if self.max_response_bytes == 0 || self.max_response_bytes > MAX_MESSAGE_BYTES {
            return Err(ClientError::configuration(format!(
                "max_response_bytes must be within 1..={MAX_MESSAGE_BYTES}"
            )));
        }
        let bearer_token = BearerCredential::from_owned(self.bearer_token).map_err(|_| {
            ClientError::configuration("bearer token must contain 8..=16384 token-safe ASCII bytes")
        })?;
        if self.user_agent.is_empty()
            || self.user_agent.len() > 256
            || !self.user_agent.is_ascii()
            || self.user_agent.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(ClientError::configuration(
                "user agent must be 1..=256 printable ASCII bytes",
            ));
        }
        base_url.set_path("");
        let tls = load_tls_material(base_url.scheme(), base_url.host_str(), &self.tls)?;
        Ok(ClientConfig {
            base_url,
            bearer_token,
            connect_timeout: self.connect_timeout,
            request_timeout: self.request_timeout,
            max_request_bytes: self.max_request_bytes,
            max_response_bytes: self.max_response_bytes,
            user_agent: self.user_agent,
            tls,
        })
    }
}

fn validate_timeout(name: &str, timeout: Duration) -> Result<(), ClientError> {
    if timeout.is_zero() || timeout > MAX_TIMEOUT {
        return Err(ClientError::configuration(format!(
            "{name} must be within 1ns..={MAX_TIMEOUT:?}"
        )));
    }
    Ok(())
}

fn is_loopback_host(host: Option<&str>) -> bool {
    matches!(host, Some("localhost" | "127.0.0.1" | "::1"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secure_defaults_and_explicit_loopback_are_enforced() {
        let builder = ClientConfig::builder("https://db.example", "builder-secret-token");
        assert!(!format!("{builder:?}").contains("builder-secret-token"));
        let secure = ClientConfig::builder("https://db.example", "secret-token")
            .build()
            .unwrap();
        assert_eq!(secure.base_url().as_str(), "https://db.example/");
        assert!(!format!("{secure:?}").contains("secret-token"));

        assert!(
            ClientConfig::builder("http://127.0.0.1:8080", "secret-token")
                .build()
                .is_err()
        );
        ClientConfig::builder("http://127.0.0.1:8080", "secret-token")
            .allow_insecure_loopback(true)
            .build()
            .unwrap();
        assert!(
            ClientConfig::builder("http://example.com", "secret-token")
                .allow_insecure_loopback(true)
                .build()
                .is_err()
        );
    }

    #[test]
    fn authority_paths_credentials_and_unbounded_limits_are_rejected() {
        for base in [
            "https://user@example.com",
            "https://example.com/root",
            "https://example.com?x=1",
            "https://example.com/#fragment",
        ] {
            assert!(
                ClientConfig::builder(base, "secret-token").build().is_err(),
                "{base}"
            );
        }
        assert!(
            ClientConfig::builder("https://example.com", "short")
                .build()
                .is_err()
        );
        for token in [
            "a".repeat(cognivium_credentials::MIN_BEARER_BYTES - 1),
            "a".repeat(cognivium_credentials::MAX_BEARER_BYTES + 1),
            "token=padding".to_owned(),
            "token:colon".to_owned(),
            "token\u{5bc6}\u{94a5}".to_owned(),
        ] {
            let error = ClientConfig::builder("https://example.com", &token)
                .build()
                .unwrap_err();
            assert!(!format!("{error:?} {error}").contains(&token));
        }
        ClientConfig::builder(
            "https://example.com",
            "a".repeat(cognivium_credentials::MIN_BEARER_BYTES),
        )
        .build()
        .unwrap();
        ClientConfig::builder(
            "https://example.com",
            "a".repeat(cognivium_credentials::MAX_BEARER_BYTES),
        )
        .build()
        .unwrap();
        assert!(
            ClientConfig::builder("https://example.com", "secret-token")
                .max_response_bytes(MAX_MESSAGE_BYTES + 1)
                .build()
                .is_err()
        );
        assert!(
            ClientConfig::builder("https://example.com", "secret-token")
                .max_request_bytes(0)
                .build()
                .is_err()
        );
    }
}
