use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use cognivium_auth_token::SignatureAlgorithmRegistry;
use serde_json::{Map, Value, json};
use url::Url;

use crate::MAXIMUM_CONFIG_BYTES;
use crate::endpoint::{configured_jwks_url, issuer_url};
use crate::error::{OidcError, configuration};

const FORMAT: &str = "cognivium.authorization-oidc.v1";
const MAXIMUM_ISSUERS: usize = 32;
const MAXIMUM_LIFETIME_SECONDS: u64 = 3_600;
const MAXIMUM_CLOCK_SKEW_SECONDS: u64 = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressScope {
    Public,
    Private,
}

#[derive(Clone, PartialEq, Eq)]
pub struct RefreshConfig {
    minimum: Duration,
    maximum: Duration,
    stale_if_error: Duration,
    connect_timeout: Duration,
    request_timeout: Duration,
    failure_backoff_initial: Duration,
    failure_backoff_maximum: Duration,
    failure_jitter_percent: u8,
    maximum_parallel_fetches: usize,
}

impl fmt::Debug for RefreshConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RefreshConfig")
            .field("minimum", &self.minimum)
            .field("maximum", &self.maximum)
            .field("stale_if_error", &self.stale_if_error)
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("failure_backoff_initial", &self.failure_backoff_initial)
            .field("failure_backoff_maximum", &self.failure_backoff_maximum)
            .field("failure_jitter_percent", &self.failure_jitter_percent)
            .field("maximum_parallel_fetches", &self.maximum_parallel_fetches)
            .finish()
    }
}

impl RefreshConfig {
    #[must_use]
    pub const fn minimum(&self) -> Duration {
        self.minimum
    }
    #[must_use]
    pub const fn maximum(&self) -> Duration {
        self.maximum
    }
    #[must_use]
    pub const fn stale_if_error(&self) -> Duration {
        self.stale_if_error
    }
    #[must_use]
    pub const fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }
    #[must_use]
    pub const fn request_timeout(&self) -> Duration {
        self.request_timeout
    }
    #[must_use]
    pub const fn failure_backoff_initial(&self) -> Duration {
        self.failure_backoff_initial
    }
    #[must_use]
    pub const fn failure_backoff_maximum(&self) -> Duration {
        self.failure_backoff_maximum
    }
    #[must_use]
    pub const fn failure_jitter_percent(&self) -> u8 {
        self.failure_jitter_percent
    }
    #[must_use]
    pub const fn maximum_parallel_fetches(&self) -> usize {
        self.maximum_parallel_fetches
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct NetworkConfig {
    address_scope: AddressScope,
    cache_directory: PathBuf,
    additional_root_ca_file: Option<PathBuf>,
}

impl fmt::Debug for NetworkConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NetworkConfig")
            .field("address_scope", &self.address_scope)
            .field("cache_directory", &"[REDACTED]")
            .field(
                "additional_root_ca_file",
                &self.additional_root_ca_file.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

impl NetworkConfig {
    #[must_use]
    pub const fn address_scope(&self) -> AddressScope {
        self.address_scope
    }
    #[must_use]
    pub fn cache_directory(&self) -> &Path {
        &self.cache_directory
    }
    #[must_use]
    pub fn additional_root_ca_file(&self) -> Option<&Path> {
        self.additional_root_ca_file.as_deref()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct IssuerConfig {
    issuer: String,
    issuer_url: Url,
    discovery_url: Url,
    expected_jwks_uri: Option<String>,
    expected_jwks_url: Option<Url>,
    audiences: BTreeSet<String>,
    algorithms: BTreeSet<String>,
    maximum_lifetime_seconds: u64,
    clock_skew_seconds: u64,
    capability_ceiling: BTreeSet<String>,
    workspace_required: bool,
    purpose_required: bool,
    minimum_issued_at: Option<u64>,
}

impl fmt::Debug for IssuerConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IssuerConfig")
            .field("issuer", &"[REDACTED]")
            .field("audience_count", &self.audiences.len())
            .field("algorithms", &self.algorithms)
            .field("capability_count", &self.capability_ceiling.len())
            .finish_non_exhaustive()
    }
}

impl IssuerConfig {
    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
    }
    #[must_use]
    pub fn discovery_url(&self) -> &Url {
        &self.discovery_url
    }
    #[must_use]
    pub fn expected_jwks_uri(&self) -> Option<&str> {
        self.expected_jwks_uri.as_deref()
    }

    pub(crate) fn issuer_url(&self) -> &Url {
        &self.issuer_url
    }
    pub(crate) fn expected_jwks_url(&self) -> Option<&Url> {
        self.expected_jwks_url.as_ref()
    }
    #[must_use]
    pub fn audiences(&self) -> &BTreeSet<String> {
        &self.audiences
    }
    #[must_use]
    pub fn algorithms(&self) -> &BTreeSet<String> {
        &self.algorithms
    }
    #[must_use]
    pub const fn maximum_lifetime_seconds(&self) -> u64 {
        self.maximum_lifetime_seconds
    }
    #[must_use]
    pub const fn clock_skew_seconds(&self) -> u64 {
        self.clock_skew_seconds
    }
    #[must_use]
    pub fn capability_ceiling(&self) -> &BTreeSet<String> {
        &self.capability_ceiling
    }
    #[must_use]
    pub const fn workspace_required(&self) -> bool {
        self.workspace_required
    }
    #[must_use]
    pub const fn purpose_required(&self) -> bool {
        self.purpose_required
    }
    #[must_use]
    pub const fn minimum_issued_at(&self) -> Option<u64> {
        self.minimum_issued_at
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct OidcConfig {
    policy_epoch: u64,
    refresh: RefreshConfig,
    network: NetworkConfig,
    issuers: BTreeMap<String, IssuerConfig>,
    semantic_digest: [u8; 32],
}

impl fmt::Debug for OidcConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OidcConfig")
            .field("policy_epoch", &self.policy_epoch)
            .field("issuer_count", &self.issuers.len())
            .field("refresh", &self.refresh)
            .field("network", &self.network)
            .finish_non_exhaustive()
    }
}

impl OidcConfig {
    pub fn from_json(
        source: &[u8],
        algorithms: &SignatureAlgorithmRegistry,
    ) -> Result<Self, OidcError> {
        let value =
            cognivium_strict_json::parse_strict_json(source, MAXIMUM_CONFIG_BYTES, 16, 8_192)
                .map_err(|_| configuration("OIDC configuration JSON is invalid"))?;
        let root = object(&value, "OIDC configuration root must be an object")?;
        exact(
            root,
            &["format", "issuers", "network", "policy_epoch", "refresh"],
        )?;
        if string(root, "format", 128)? != FORMAT {
            return Err(configuration("OIDC configuration format is unsupported"));
        }
        let policy_epoch = integer(root, "policy_epoch")?;
        if policy_epoch == 0 {
            return Err(configuration("OIDC policy epoch must be non-zero"));
        }
        let refresh = parse_refresh(required(root, "refresh")?)?;
        let network = parse_network(required(root, "network")?)?;
        let values = array(root, "issuers", 1, MAXIMUM_ISSUERS)?;
        let mut issuers = BTreeMap::new();
        for value in values {
            let issuer = parse_issuer(value, algorithms)?;
            if issuers.insert(issuer.issuer.clone(), issuer).is_some() {
                return Err(configuration("OIDC issuer is duplicated"));
            }
        }
        let semantic_digest = semantic_digest(policy_epoch, issuers.values())?;
        Ok(Self {
            policy_epoch,
            refresh,
            network,
            issuers,
            semantic_digest,
        })
    }

    #[must_use]
    pub const fn policy_epoch(&self) -> u64 {
        self.policy_epoch
    }
    #[must_use]
    pub const fn refresh(&self) -> &RefreshConfig {
        &self.refresh
    }
    #[must_use]
    pub const fn network(&self) -> &NetworkConfig {
        &self.network
    }
    #[must_use]
    pub const fn semantic_digest(&self) -> &[u8; 32] {
        &self.semantic_digest
    }
    #[must_use]
    pub fn issuer(&self, issuer: &str) -> Option<&IssuerConfig> {
        self.issuers.get(issuer)
    }
    pub fn issuers(&self) -> impl ExactSizeIterator<Item = &IssuerConfig> {
        self.issuers.values()
    }
}

fn parse_refresh(value: &Value) -> Result<RefreshConfig, OidcError> {
    let value = object(value, "OIDC refresh configuration must be an object")?;
    exact(
        value,
        &[
            "connect_timeout_millis",
            "failure_backoff_initial_millis",
            "failure_backoff_maximum_seconds",
            "failure_jitter_percent",
            "maximum_parallel_fetches",
            "maximum_seconds",
            "minimum_seconds",
            "request_timeout_millis",
            "stale_if_error_seconds",
        ],
    )?;
    let minimum = integer(value, "minimum_seconds")?;
    let maximum = integer(value, "maximum_seconds")?;
    let stale = integer(value, "stale_if_error_seconds")?;
    let connect = integer(value, "connect_timeout_millis")?;
    let request = integer(value, "request_timeout_millis")?;
    let backoff_initial = integer(value, "failure_backoff_initial_millis")?;
    let backoff_maximum = integer(value, "failure_backoff_maximum_seconds")?;
    let jitter = integer(value, "failure_jitter_percent")?;
    let parallel = integer(value, "maximum_parallel_fetches")?;
    if !(30..=86_400).contains(&minimum)
        || !(minimum..=86_400).contains(&maximum)
        || !(maximum..=604_800).contains(&stale)
        || !(100..=30_000).contains(&connect)
        || !(connect..=60_000).contains(&request)
        || !(100..=30_000).contains(&backoff_initial)
        || !(1..=3_600).contains(&backoff_maximum)
        || backoff_initial > backoff_maximum.saturating_mul(1_000)
        || backoff_maximum >= stale
        || jitter > 25
        || !(1..=32).contains(&parallel)
    {
        return Err(configuration("OIDC refresh boundary is invalid"));
    }
    Ok(RefreshConfig {
        minimum: Duration::from_secs(minimum),
        maximum: Duration::from_secs(maximum),
        stale_if_error: Duration::from_secs(stale),
        connect_timeout: Duration::from_millis(connect),
        request_timeout: Duration::from_millis(request),
        failure_backoff_initial: Duration::from_millis(backoff_initial),
        failure_backoff_maximum: Duration::from_secs(backoff_maximum),
        failure_jitter_percent: u8::try_from(jitter)
            .map_err(|_| configuration("OIDC failure jitter is invalid"))?,
        maximum_parallel_fetches: usize::try_from(parallel)
            .map_err(|_| configuration("OIDC fetch concurrency is invalid"))?,
    })
}

fn parse_network(value: &Value) -> Result<NetworkConfig, OidcError> {
    let value = object(value, "OIDC network configuration must be an object")?;
    exact(
        value,
        &[
            "additional_root_ca_file",
            "address_scope",
            "cache_directory",
        ],
    )?;
    let address_scope = match string(value, "address_scope", 16)? {
        "public" => AddressScope::Public,
        "private" => AddressScope::Private,
        _ => return Err(configuration("OIDC network address scope is invalid")),
    };
    let cache_directory = absolute_path(string(value, "cache_directory", 4_096)?)?;
    let additional_root_ca_file = optional_string(value, "additional_root_ca_file", 4_096)?
        .map(absolute_path)
        .transpose()?;
    Ok(NetworkConfig {
        address_scope,
        cache_directory,
        additional_root_ca_file,
    })
}

fn parse_issuer(
    value: &Value,
    registry: &SignatureAlgorithmRegistry,
) -> Result<IssuerConfig, OidcError> {
    let value = object(value, "OIDC issuer policy must be an object")?;
    exact(
        value,
        &[
            "algorithms",
            "audiences",
            "capability_ceiling",
            "clock_skew_seconds",
            "issuer",
            "jwks_uri",
            "maximum_lifetime_seconds",
            "minimum_issued_at",
            "purpose_required",
            "workspace_required",
        ],
    )?;
    let issuer = string(value, "issuer", 512)?.to_owned();
    let (issuer_url, discovery_url) = issuer_url(&issuer)?;
    let expected_jwks_uri = optional_string(value, "jwks_uri", 2_048)?.map(str::to_owned);
    let expected_jwks_url = expected_jwks_uri
        .as_deref()
        .map(configured_jwks_url)
        .transpose()?;
    let audiences = string_set(value, "audiences", 16, 256)?;
    let algorithms = string_set(value, "algorithms", 8, 32)?;
    if algorithms.iter().any(|name| !registry.supports(name)) {
        return Err(configuration(
            "OIDC issuer enables an unsupported algorithm",
        ));
    }
    let maximum_lifetime_seconds = integer(value, "maximum_lifetime_seconds")?;
    let clock_skew_seconds = integer(value, "clock_skew_seconds")?;
    if maximum_lifetime_seconds == 0 || maximum_lifetime_seconds > MAXIMUM_LIFETIME_SECONDS {
        return Err(configuration("OIDC token lifetime boundary is invalid"));
    }
    if clock_skew_seconds > MAXIMUM_CLOCK_SKEW_SECONDS {
        return Err(configuration("OIDC token clock skew boundary is invalid"));
    }
    Ok(IssuerConfig {
        issuer,
        issuer_url,
        discovery_url,
        expected_jwks_uri,
        expected_jwks_url,
        audiences,
        algorithms,
        maximum_lifetime_seconds,
        clock_skew_seconds,
        capability_ceiling: string_set(value, "capability_ceiling", 64, 128)?,
        workspace_required: boolean(value, "workspace_required")?,
        purpose_required: boolean(value, "purpose_required")?,
        minimum_issued_at: optional_integer(value, "minimum_issued_at")?,
    })
}

fn semantic_digest<'a>(
    policy_epoch: u64,
    issuers: impl Iterator<Item = &'a IssuerConfig>,
) -> Result<[u8; 32], OidcError> {
    let policies = issuers.map(policy_json).collect::<Vec<_>>();
    let canonical = serde_json::to_vec(&json!({
        "policy_epoch": policy_epoch,
        "issuers": policies,
    }))
    .map_err(|_| configuration("OIDC policy could not be canonicalized"))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-oidc-policy-v1\0");
    hasher.update(&canonical);
    Ok(*hasher.finalize().as_bytes())
}

pub(crate) fn policy_json(policy: &IssuerConfig) -> Value {
    let mut value = Map::new();
    value.insert("issuer".into(), json!(policy.issuer));
    value.insert("audiences".into(), json!(policy.audiences));
    value.insert("algorithms".into(), json!(policy.algorithms));
    value.insert(
        "maximum_lifetime_seconds".into(),
        json!(policy.maximum_lifetime_seconds),
    );
    value.insert(
        "clock_skew_seconds".into(),
        json!(policy.clock_skew_seconds),
    );
    value.insert(
        "capability_ceiling".into(),
        json!(policy.capability_ceiling),
    );
    value.insert(
        "workspace_required".into(),
        json!(policy.workspace_required),
    );
    value.insert("purpose_required".into(), json!(policy.purpose_required));
    if let Some(minimum) = policy.minimum_issued_at {
        value.insert("minimum_issued_at".into(), json!(minimum));
    }
    Value::Object(value)
}

fn absolute_path(value: &str) -> Result<PathBuf, OidcError> {
    let path = PathBuf::from(value);
    if !path.is_absolute()
        || path == Path::new("/")
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
    {
        return Err(configuration(
            "OIDC local path must be absolute and normalized",
        ));
    }
    Ok(path)
}

fn exact(value: &Map<String, Value>, allowed: &[&str]) -> Result<(), OidcError> {
    if value.keys().any(|name| !allowed.contains(&name.as_str())) {
        return Err(configuration(
            "OIDC configuration has missing or unknown members",
        ));
    }
    Ok(())
}

fn object<'a>(
    value: &'a Value,
    message: &'static str,
) -> Result<&'a Map<String, Value>, OidcError> {
    value.as_object().ok_or_else(|| configuration(message))
}

fn required<'a>(value: &'a Map<String, Value>, name: &str) -> Result<&'a Value, OidcError> {
    value
        .get(name)
        .ok_or_else(|| configuration("OIDC configuration member is missing"))
}

fn string<'a>(
    value: &'a Map<String, Value>,
    name: &str,
    maximum: usize,
) -> Result<&'a str, OidcError> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|text| valid_text(text, maximum))
        .ok_or_else(|| configuration("OIDC string member is invalid"))
}

fn optional_string<'a>(
    value: &'a Map<String, Value>,
    name: &str,
    maximum: usize,
) -> Result<Option<&'a str>, OidcError> {
    value
        .get(name)
        .map(|entry| {
            entry
                .as_str()
                .filter(|text| valid_text(text, maximum))
                .ok_or_else(|| configuration("OIDC optional string member is invalid"))
        })
        .transpose()
}

fn valid_text(value: &str, maximum: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

fn integer(value: &Map<String, Value>, name: &str) -> Result<u64, OidcError> {
    value
        .get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| configuration("OIDC integer member is invalid"))
}

fn optional_integer(value: &Map<String, Value>, name: &str) -> Result<Option<u64>, OidcError> {
    value
        .get(name)
        .map(|entry| {
            entry
                .as_u64()
                .ok_or_else(|| configuration("OIDC optional integer member is invalid"))
        })
        .transpose()
}

fn boolean(value: &Map<String, Value>, name: &str) -> Result<bool, OidcError> {
    value
        .get(name)
        .and_then(Value::as_bool)
        .ok_or_else(|| configuration("OIDC boolean member is invalid"))
}

fn array<'a>(
    value: &'a Map<String, Value>,
    name: &str,
    minimum: usize,
    maximum: usize,
) -> Result<&'a [Value], OidcError> {
    value
        .get(name)
        .and_then(Value::as_array)
        .filter(|items| (minimum..=maximum).contains(&items.len()))
        .map(Vec::as_slice)
        .ok_or_else(|| configuration("OIDC array member is invalid"))
}

fn string_set(
    value: &Map<String, Value>,
    name: &str,
    maximum_items: usize,
    maximum_bytes: usize,
) -> Result<BTreeSet<String>, OidcError> {
    let values = array(value, name, 1, maximum_items)?;
    let mut output = BTreeSet::new();
    let mut total = 0_usize;
    for value in values {
        let text = value
            .as_str()
            .filter(|text| valid_text(text, maximum_bytes))
            .ok_or_else(|| configuration("OIDC set entry is invalid"))?;
        total = total
            .checked_add(text.len())
            .ok_or_else(|| configuration("OIDC set size overflow"))?;
        if total > 8_192 || !output.insert(text.to_owned()) {
            return Err(configuration("OIDC set is duplicated or too large"));
        }
    }
    Ok(output)
}
