use std::collections::BTreeSet;
use std::env;
use std::fmt;
use std::time::Duration;

use clap::Parser;
use cognivium_client::ClientConfig;
use thiserror::Error;

use crate::capabilities::{ALL_TOOLS, DEFAULT_TOOLS};

const MAX_MCP_RESULT_BYTES: usize = 16 * 1024 * 1024;
const MAX_JSON_DEPTH: usize = 128;
const MAX_JSON_NODES: usize = 1_000_000;
const MAX_EOF_DRAIN_TIMEOUT_MILLIS: u64 = 5_000;

#[derive(Debug, Parser)]
#[command(name = "cognivium-mcp", version, about)]
pub struct Cli {
    /// CogniviumDB origin. A path, query, fragment or user-info is rejected.
    #[arg(long, env = "COGNIVIUM_MCP_BASE_URL")]
    pub base_url: String,

    /// Name of the environment variable containing the bearer token.
    #[arg(
        long,
        env = "COGNIVIUM_MCP_TOKEN_ENV",
        default_value = "COGNIVIUM_API_TOKEN"
    )]
    pub token_env: String,

    /// Permit cleartext HTTP only when the origin host is loopback.
    #[arg(
        long,
        env = "COGNIVIUM_MCP_ALLOW_INSECURE_LOOPBACK",
        default_value_t = false
    )]
    pub allow_insecure_loopback: bool,

    /// Exact tool allowlist. Mutating and database-administrative tools are opt-in.
    #[arg(long, env = "COGNIVIUM_MCP_TOOLS", value_delimiter = ',')]
    pub tools: Vec<String>,

    #[arg(
        long,
        env = "COGNIVIUM_MCP_REQUEST_TIMEOUT_MS",
        default_value_t = 30_000
    )]
    pub request_timeout_ms: u64,

    /// Grace for requests submitted before normal stdin EOF.
    #[arg(
        long,
        env = "COGNIVIUM_MCP_EOF_DRAIN_TIMEOUT_MS",
        default_value_t = 2_000
    )]
    pub eof_drain_timeout_ms: u64,

    #[arg(long, env = "COGNIVIUM_MCP_MAX_REQUEST_BYTES", default_value_t = 4 * 1024 * 1024)]
    pub max_request_bytes: usize,

    #[arg(long, env = "COGNIVIUM_MCP_MAX_RESULT_BYTES", default_value_t = 1024 * 1024)]
    pub max_result_bytes: usize,

    #[arg(long, env = "COGNIVIUM_MCP_MAX_JSON_DEPTH", default_value_t = 64)]
    pub max_json_depth: usize,

    #[arg(long, env = "COGNIVIUM_MCP_MAX_JSON_NODES", default_value_t = 100_000)]
    pub max_json_nodes: usize,

    #[arg(
        long,
        env = "COGNIVIUM_MCP_MAX_CONCURRENT_REQUESTS",
        default_value_t = 32
    )]
    /// Hard limit for retained upstream-bound requests; excess calls fail fast.
    pub max_concurrent_requests: usize,

    /// Validate configuration and secret availability without connecting.
    #[arg(long, conflicts_with = "list_capabilities")]
    pub check_config: bool,

    /// Print the effective, non-secret capability manifest and exit.
    #[arg(long, conflicts_with = "check_config")]
    pub list_capabilities: bool,
}

#[derive(Clone)]
pub struct McpConfig {
    pub client: ClientConfig,
    pub enabled_tools: BTreeSet<String>,
    pub request_timeout: Duration,
    pub eof_drain_timeout: Duration,
    pub max_result_bytes: usize,
    pub max_message_bytes: usize,
    pub max_json_depth: usize,
    pub max_json_nodes: usize,
    pub max_concurrent_requests: usize,
}

impl fmt::Debug for McpConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("McpConfig")
            .field("client", &self.client)
            .field("enabled_tools", &self.enabled_tools)
            .field("request_timeout", &self.request_timeout)
            .field("eof_drain_timeout", &self.eof_drain_timeout)
            .field("max_result_bytes", &self.max_result_bytes)
            .field("max_message_bytes", &self.max_message_bytes)
            .field("max_json_depth", &self.max_json_depth)
            .field("max_json_nodes", &self.max_json_nodes)
            .field("max_concurrent_requests", &self.max_concurrent_requests)
            .finish()
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("token environment variable name must be 1..=128 portable ASCII characters")]
    InvalidTokenEnvironmentName,
    #[error("required token environment variable {0:?} is not set or is not valid Unicode")]
    MissingToken(String),
    #[error("request_timeout_ms must be within 1..=300000")]
    InvalidTimeout,
    #[error("eof_drain_timeout_ms must be within 1..={MAX_EOF_DRAIN_TIMEOUT_MILLIS}")]
    InvalidEofDrainTimeout,
    #[error("max_result_bytes must be within 1..={MAX_MCP_RESULT_BYTES}")]
    InvalidResultLimit,
    #[error("max_json_depth must be within 1..={MAX_JSON_DEPTH}")]
    InvalidDepth,
    #[error("max_json_nodes must be within 1..={MAX_JSON_NODES}")]
    InvalidNodeLimit,
    #[error("max_concurrent_requests must be within 1..=1024")]
    InvalidConcurrency,
    #[error("unknown MCP tool {0:?}")]
    UnknownTool(String),
    #[error(transparent)]
    Client(#[from] cognivium_client::ClientError),
}

impl McpConfig {
    pub fn enabled_tools_from_cli(cli: &Cli) -> Result<BTreeSet<String>, ConfigError> {
        normalize_tools(&cli.tools)
    }

    pub fn from_cli(cli: &Cli) -> Result<Self, ConfigError> {
        validate_token_env_name(&cli.token_env)?;
        let token = env::var(&cli.token_env)
            .map_err(|_| ConfigError::MissingToken(cli.token_env.clone()))?;
        if !(1..=300_000).contains(&cli.request_timeout_ms) {
            return Err(ConfigError::InvalidTimeout);
        }
        if !(1..=MAX_EOF_DRAIN_TIMEOUT_MILLIS).contains(&cli.eof_drain_timeout_ms) {
            return Err(ConfigError::InvalidEofDrainTimeout);
        }
        if !(1..=MAX_MCP_RESULT_BYTES).contains(&cli.max_result_bytes) {
            return Err(ConfigError::InvalidResultLimit);
        }
        if !(1..=MAX_JSON_DEPTH).contains(&cli.max_json_depth) {
            return Err(ConfigError::InvalidDepth);
        }
        if !(1..=MAX_JSON_NODES).contains(&cli.max_json_nodes) {
            return Err(ConfigError::InvalidNodeLimit);
        }
        if !(1..=1024).contains(&cli.max_concurrent_requests) {
            return Err(ConfigError::InvalidConcurrency);
        }
        let enabled_tools = Self::enabled_tools_from_cli(cli)?;
        let request_timeout = Duration::from_millis(cli.request_timeout_ms);
        let eof_drain_timeout = Duration::from_millis(cli.eof_drain_timeout_ms);
        let client = ClientConfig::builder(&cli.base_url, token)
            .allow_insecure_loopback(cli.allow_insecure_loopback)
            .request_timeout(request_timeout)
            .max_request_bytes(cli.max_request_bytes)
            .max_response_bytes(cli.max_result_bytes)
            .user_agent(format!("cognivium-mcp/{}", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self {
            client,
            enabled_tools,
            request_timeout,
            eof_drain_timeout,
            max_result_bytes: cli.max_result_bytes,
            max_message_bytes: cli.max_request_bytes,
            max_json_depth: cli.max_json_depth,
            max_json_nodes: cli.max_json_nodes,
            max_concurrent_requests: cli.max_concurrent_requests,
        })
    }
}

fn normalize_tools(values: &[String]) -> Result<BTreeSet<String>, ConfigError> {
    let values: Vec<&str> = if values.is_empty() {
        DEFAULT_TOOLS.to_vec()
    } else {
        values
            .iter()
            .map(String::as_str)
            .filter(|value| !value.is_empty())
            .collect()
    };
    let mut enabled = BTreeSet::new();
    for value in values {
        if !ALL_TOOLS.contains(&value) {
            return Err(ConfigError::UnknownTool(value.to_owned()));
        }
        enabled.insert(value.to_owned());
    }
    Ok(enabled)
}

fn validate_token_env_name(name: &str) -> Result<(), ConfigError> {
    let valid = !name.is_empty()
        && name.len() <= 128
        && name.is_ascii()
        && name.bytes().enumerate().all(|(index, byte)| {
            byte == b'_' || byte.is_ascii_alphabetic() || (index > 0 && byte.is_ascii_digit())
        });
    if valid {
        Ok(())
    } else {
        Err(ConfigError::InvalidTokenEnvironmentName)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_allowlist_is_exact_and_defaults_read_only() {
        assert_eq!(normalize_tools(&[]).unwrap().len(), DEFAULT_TOOLS.len());
        assert!(matches!(
            normalize_tools(&["cognivium_query_typo".to_owned()]),
            Err(ConfigError::UnknownTool(_))
        ));
        assert_eq!(
            normalize_tools(&["cognivium_query".to_owned(), "cognivium_query".to_owned()])
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn token_environment_name_is_portable() {
        for valid in ["TOKEN", "COGNIVIUM_API_TOKEN", "_TOKEN2"] {
            validate_token_env_name(valid).unwrap();
        }
        for invalid in ["", "2TOKEN", "TOKEN-NAME", "TOKEN=VALUE"] {
            assert!(validate_token_env_name(invalid).is_err());
        }
    }
}
