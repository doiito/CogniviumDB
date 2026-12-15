use std::collections::BTreeSet;
use std::env;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use cognivium_client::ClientConfig;
use thiserror::Error;

use crate::approval::{
    ApprovalBroker, ApprovalConfigurationError, ApprovalOperation, GrantFileApprovalProvider,
    MAX_CONCURRENT_APPROVAL_RESOLVES,
};
use crate::capabilities::{ALL_TOOLS, DEFAULT_TOOLS};

const MAX_MCP_RESULT_BYTES: usize = 16 * 1024 * 1024;
const MAX_JSON_DEPTH: usize = 128;
const MAX_JSON_NODES: usize = 1_000_000;
const MAX_EOF_DRAIN_TIMEOUT_MILLIS: u64 = 5_000;

#[derive(Debug, Parser)]
#[command(name = "cognivium-mcp", version, about)]
pub struct Cli {
    /// CogniviumDB origin. A path, query, fragment or user-info is rejected.
    #[arg(
        long,
        env = "COGNIVIUM_MCP_BASE_URL",
        required_unless_present_any = ["generate_approval_reference", "digest_approval_request", "list_capabilities"]
    )]
    pub base_url: Option<String>,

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

    /// Absolute path to the private server CA bundle. This replaces platform roots.
    #[arg(long, env = "COGNIVIUM_MCP_SERVER_CA_FILE")]
    pub server_ca_file: Option<PathBuf>,

    /// Absolute path to the private client certificate chain.
    #[arg(long, env = "COGNIVIUM_MCP_CLIENT_CERTIFICATE_FILE")]
    pub client_certificate_file: Option<PathBuf>,

    /// Absolute path to the private PKCS#8 client key.
    #[arg(long, env = "COGNIVIUM_MCP_CLIENT_PRIVATE_KEY_FILE")]
    pub client_private_key_file: Option<PathBuf>,

    /// Canonical TLS name, which must exactly match the base URL host.
    #[arg(long, env = "COGNIVIUM_MCP_SERVER_NAME")]
    pub server_name: Option<String>,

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

    /// Absolute path to the private immutable approval grant snapshot.
    #[arg(long, env = "COGNIVIUM_MCP_APPROVAL_GRANTS_FILE")]
    pub approval_grants_file: Option<PathBuf>,

    /// Independent fail-fast limit for in-memory approval resolution.
    #[arg(
        long,
        env = "COGNIVIUM_MCP_MAX_CONCURRENT_APPROVAL_RESOLVES",
        default_value_t = 8
    )]
    pub max_concurrent_approval_resolves: usize,

    /// Validate configuration and secret availability without connecting.
    #[arg(
        long,
        conflicts_with_all = ["list_capabilities", "generate_approval_reference", "digest_approval_request"]
    )]
    pub check_config: bool,

    /// Print the effective, non-secret capability manifest and exit.
    #[arg(
        long,
        conflicts_with_all = ["check_config", "generate_approval_reference", "digest_approval_request"]
    )]
    pub list_capabilities: bool,

    /// Generate one opaque 256-bit approval reference and exit.
    #[arg(
        long,
        conflicts_with_all = ["check_config", "list_capabilities", "digest_approval_request"]
    )]
    pub generate_approval_reference: bool,

    /// Read one bounded request JSON object from stdin, print its digest and exit.
    #[arg(
        long,
        conflicts_with_all = ["check_config", "list_capabilities", "generate_approval_reference"]
    )]
    pub digest_approval_request: bool,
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
    pub approval_broker: ApprovalBroker,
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
            .field("approval_broker", &self.approval_broker)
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
    #[error(
        "max_concurrent_approval_resolves must be within 1..={MAX_CONCURRENT_APPROVAL_RESOLVES}"
    )]
    InvalidApprovalConcurrency,
    #[error("base URL is required in server and configuration-check modes")]
    MissingBaseUrl,
    #[error("enabled governance tools require a private approval grant file")]
    MissingApprovalGrantFile,
    #[error("approval grant file is not accepted when governance tools are disabled")]
    UnusedApprovalGrantFile,
    #[error("approval grant operations must exactly cover the enabled governance tools")]
    ApprovalGrantCoverage,
    #[error(transparent)]
    Approval(#[from] ApprovalConfigurationError),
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
        if !(1..=MAX_CONCURRENT_APPROVAL_RESOLVES).contains(&cli.max_concurrent_approval_resolves) {
            return Err(ConfigError::InvalidApprovalConcurrency);
        }
        let enabled_tools = Self::enabled_tools_from_cli(cli)?;
        let approval_broker = approval_broker(cli, &enabled_tools)?;
        let request_timeout = Duration::from_millis(cli.request_timeout_ms);
        let eof_drain_timeout = Duration::from_millis(cli.eof_drain_timeout_ms);
        let base_url = cli.base_url.as_ref().ok_or(ConfigError::MissingBaseUrl)?;
        let mut client_builder = ClientConfig::builder(base_url, token)
            .allow_insecure_loopback(cli.allow_insecure_loopback)
            .request_timeout(request_timeout)
            .max_request_bytes(cli.max_request_bytes)
            .max_response_bytes(cli.max_result_bytes)
            .user_agent(format!("cognivium-mcp/{}", env!("CARGO_PKG_VERSION")));
        if let Some(path) = &cli.server_ca_file {
            client_builder = client_builder.server_ca_file(path);
        }
        if let Some(path) = &cli.client_certificate_file {
            client_builder = client_builder.client_certificate_file(path);
        }
        if let Some(path) = &cli.client_private_key_file {
            client_builder = client_builder.client_private_key_file(path);
        }
        if let Some(name) = &cli.server_name {
            client_builder = client_builder.server_name(name);
        }
        let client = client_builder.build()?;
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
            approval_broker,
        })
    }
}

fn approval_broker(
    cli: &Cli,
    enabled_tools: &BTreeSet<String>,
) -> Result<ApprovalBroker, ConfigError> {
    let operations = [
        ApprovalOperation::DeletionHoldEstablish,
        ApprovalOperation::DeletionHoldRelease,
    ];
    let governance_enabled = operations
        .iter()
        .any(|operation| enabled_tools.contains(operation.tool_name()));
    match (governance_enabled, cli.approval_grants_file.as_deref()) {
        (false, None) => Ok(ApprovalBroker::deny()),
        (false, Some(_)) => Err(ConfigError::UnusedApprovalGrantFile),
        (true, None) => Err(ConfigError::MissingApprovalGrantFile),
        (true, Some(path)) => {
            let provider = GrantFileApprovalProvider::from_private_file(path)?;
            for operation in operations {
                let enabled = enabled_tools.contains(operation.tool_name());
                let covered = provider.operation_count(operation) > 0;
                if enabled != covered {
                    return Err(ConfigError::ApprovalGrantCoverage);
                }
            }
            Ok(
                ApprovalBroker::new(Arc::new(provider), cli.max_concurrent_approval_resolves)
                    .expect("approval concurrency was validated before provider construction"),
            )
        }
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
    use crate::approval::{
        ApprovalRequestDigest, DELETION_HOLD_ESTABLISH_TOOL, DELETION_HOLD_RELEASE_TOOL,
    };
    use serde_json::json;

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

    fn parse(arguments: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("cognivium-mcp").chain(arguments.iter().copied()))
            .unwrap()
    }

    #[test]
    fn governance_configuration_requires_an_exact_private_provider_pairing() {
        let missing = parse(&[
            "--base-url",
            "https://db.example",
            "--tools",
            DELETION_HOLD_ESTABLISH_TOOL,
        ]);
        assert!(matches!(
            approval_broker(
                &missing,
                &McpConfig::enabled_tools_from_cli(&missing).unwrap()
            ),
            Err(ConfigError::MissingApprovalGrantFile)
        ));

        let unused = parse(&[
            "--base-url",
            "https://db.example",
            "--approval-grants-file",
            "/private/path-that-must-not-be-read",
        ]);
        assert!(matches!(
            approval_broker(
                &unused,
                &McpConfig::enabled_tools_from_cli(&unused).unwrap()
            ),
            Err(ConfigError::UnusedApprovalGrantFile)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn grant_operations_exactly_cover_enabled_governance_tools() {
        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("grants.json");
        let request = json!({"expected_revision": 7});
        let grants = json!({
            "schema": "cognivium.mcp-approval-grants.v1",
            "grants": [{
                "reference": "cogap_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "tool": DELETION_HOLD_ESTABLISH_TOOL,
                "deletion_id": "deletion:alpha",
                "request_digest": ApprovalRequestDigest::for_value(&request).unwrap().encode(),
                "not_before_unix_seconds": 1,
                "expires_at_unix_seconds": 2,
                "approval_bearer_token": "private-approval-token",
            }]
        });
        fs::write(&path, serde_json::to_vec(&grants).unwrap()).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();

        let establish = parse(&[
            "--base-url",
            "https://db.example",
            "--tools",
            DELETION_HOLD_ESTABLISH_TOOL,
            "--approval-grants-file",
            path.to_str().unwrap(),
        ]);
        let enabled = McpConfig::enabled_tools_from_cli(&establish).unwrap();
        let broker = approval_broker(&establish, &enabled).unwrap();
        let rendered = format!("{broker:?}");
        assert!(!rendered.contains("private-approval-token"));
        assert!(!rendered.contains(path.to_str().unwrap()));

        let release = parse(&[
            "--base-url",
            "https://db.example",
            "--tools",
            DELETION_HOLD_RELEASE_TOOL,
            "--approval-grants-file",
            path.to_str().unwrap(),
        ]);
        assert!(matches!(
            approval_broker(
                &release,
                &McpConfig::enabled_tools_from_cli(&release).unwrap()
            ),
            Err(ConfigError::ApprovalGrantCoverage)
        ));
    }
}
