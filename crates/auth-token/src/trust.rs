use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::VerifiedCapability;
use crate::algorithm::{SignatureAlgorithmRegistry, VerificationKey};
use crate::claims;
use crate::error::{TokenError, TokenErrorKind, configuration, invalid_signature};
use crate::json::parse_strict_json;
use crate::jws::parse_compact;

const TRUST_FORMAT: &str = "cognivium.authorization-trust.v1";
const MAXIMUM_TRUST_BYTES: usize = 1_048_576;
const MAXIMUM_ISSUERS: usize = 32;
const MAXIMUM_KEYS: usize = 256;
const MAXIMUM_LIFETIME_SECONDS: u64 = 3_600;
const MAXIMUM_CLOCK_SKEW_SECONDS: u64 = 300;

pub struct TrustSnapshot {
    policy_generation: u64,
    issuers: BTreeMap<String, IssuerPolicy>,
    source_digest: [u8; 32],
}

impl fmt::Debug for TrustSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TrustSnapshot")
            .field("policy_generation", &self.policy_generation)
            .field("issuers", &self.issuers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl TrustSnapshot {
    pub fn from_json(
        source: &[u8],
        algorithms: &SignatureAlgorithmRegistry,
    ) -> Result<Self, TokenError> {
        let root = parse_strict_json(source, MAXIMUM_TRUST_BYTES, 16, 8_192)
            .map_err(|_| configuration("trust snapshot JSON is malformed or duplicated"))?;
        let root = root
            .as_object()
            .ok_or_else(|| configuration("trust snapshot root must be an object"))?;
        exact_members(root, &["format", "issuers", "policy_generation"])?;
        if required_string(root, "format", 128)? != TRUST_FORMAT {
            return Err(configuration("trust snapshot format is unsupported"));
        }
        let policy_generation = required_u64(root, "policy_generation")?;
        if policy_generation == 0 {
            return Err(configuration("trust snapshot generation must be non-zero"));
        }
        let issuer_values = required_array(root, "issuers", 1, MAXIMUM_ISSUERS)?;
        let mut issuers = BTreeMap::new();
        let mut total_keys = 0_usize;
        for issuer in issuer_values {
            let policy = IssuerPolicy::parse(issuer, algorithms)?;
            total_keys = total_keys
                .checked_add(policy.keys.len())
                .ok_or_else(|| configuration("trust snapshot key count overflow"))?;
            if total_keys > MAXIMUM_KEYS || issuers.insert(policy.issuer.clone(), policy).is_some()
            {
                return Err(configuration(
                    "trust snapshot has duplicate issuers or too many keys",
                ));
            }
        }
        Ok(Self {
            policy_generation,
            issuers,
            source_digest: *blake3::hash(source).as_bytes(),
        })
    }

    #[must_use]
    pub const fn policy_generation(&self) -> u64 {
        self.policy_generation
    }

    #[must_use]
    pub const fn source_digest(&self) -> &[u8; 32] {
        &self.source_digest
    }

    #[must_use]
    pub fn issuer(&self, issuer: &str) -> Option<&IssuerPolicy> {
        self.issuers.get(issuer)
    }

    pub fn issuer_policies(&self) -> impl ExactSizeIterator<Item = &IssuerPolicy> {
        self.issuers.values()
    }

    pub fn verify_at(
        &self,
        compact_jws: &str,
        now_seconds: u64,
    ) -> Result<VerifiedCapability, TokenError> {
        let parsed = parse_compact(compact_jws)?;
        let issuer = claims::untrusted_issuer(&parsed.payload)?;
        let policy = self.issuers.get(issuer).ok_or_else(|| {
            TokenError::new(
                TokenErrorKind::InvalidIssuer,
                "signed token issuer is not trusted",
            )
        })?;
        let key = policy
            .keys
            .get(&parsed.key_id)
            .ok_or_else(|| invalid_signature("signed token key or signature is not accepted"))?;
        if key.algorithm != parsed.algorithm
            || !policy
                .allowed_algorithms
                .contains(parsed.algorithm.as_str())
            || !key.key.verify(parsed.signing_input, &parsed.signature)
        {
            return Err(invalid_signature(
                "signed token key or signature is not accepted",
            ));
        }
        claims::validate(
            &parsed.payload,
            policy,
            self.policy_generation,
            self.source_digest,
            now_seconds,
        )
    }

    /// Re-checks every time-dependent and mutable-policy invariant for a
    /// capability previously verified by this immutable snapshot. This is the
    /// only supported way for a success cache to reuse signature work.
    pub fn revalidate_at(
        &self,
        capability: &VerifiedCapability,
        now_seconds: u64,
    ) -> Result<(), TokenError> {
        let policy = self.issuers.get(&capability.issuer).ok_or_else(|| {
            TokenError::new(
                TokenErrorKind::InvalidIssuer,
                "cached signed token issuer is not trusted",
            )
        })?;
        claims::revalidate(
            capability,
            policy,
            self.policy_generation,
            &self.source_digest,
            now_seconds,
        )
    }
}

pub struct IssuerPolicy {
    issuer: String,
    audiences: BTreeSet<String>,
    allowed_algorithms: BTreeSet<String>,
    maximum_lifetime_seconds: u64,
    clock_skew_seconds: u64,
    capability_ceiling: BTreeSet<String>,
    workspace_required: bool,
    purpose_required: bool,
    minimum_issued_at: Option<u64>,
    keys: BTreeMap<String, StoredKey>,
}

impl fmt::Debug for IssuerPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IssuerPolicy")
            .field("issuer", &self.issuer)
            .field("audiences", &self.audiences)
            .field("allowed_algorithms", &self.allowed_algorithms)
            .field("maximum_lifetime_seconds", &self.maximum_lifetime_seconds)
            .field("clock_skew_seconds", &self.clock_skew_seconds)
            .field("capability_ceiling", &self.capability_ceiling)
            .field("workspace_required", &self.workspace_required)
            .field("purpose_required", &self.purpose_required)
            .field("minimum_issued_at", &self.minimum_issued_at)
            .field("key_count", &self.keys.len())
            .finish_non_exhaustive()
    }
}

impl IssuerPolicy {
    fn parse(value: &Value, algorithms: &SignatureAlgorithmRegistry) -> Result<Self, TokenError> {
        let value = value
            .as_object()
            .ok_or_else(|| configuration("issuer policy must be an object"))?;
        exact_members(
            value,
            &[
                "algorithms",
                "audiences",
                "capability_ceiling",
                "clock_skew_seconds",
                "issuer",
                "jwks",
                "maximum_lifetime_seconds",
                "minimum_issued_at",
                "purpose_required",
                "workspace_required",
            ],
        )?;
        let issuer = required_string(value, "issuer", 512)?.to_owned();
        validate_text(&issuer)?;
        let audiences = parse_string_set(value, "audiences", 16, 256)?;
        let allowed_algorithms = parse_string_set(value, "algorithms", 8, 32)?;
        if allowed_algorithms
            .iter()
            .any(|algorithm| !algorithms.contains(algorithm))
        {
            return Err(configuration("issuer enables an unregistered algorithm"));
        }
        let maximum_lifetime_seconds = required_u64(value, "maximum_lifetime_seconds")?;
        if maximum_lifetime_seconds == 0 || maximum_lifetime_seconds > MAXIMUM_LIFETIME_SECONDS {
            return Err(configuration(
                "issuer maximum lifetime is outside its boundary",
            ));
        }
        let clock_skew_seconds = required_u64(value, "clock_skew_seconds")?;
        if clock_skew_seconds > MAXIMUM_CLOCK_SKEW_SECONDS {
            return Err(configuration("issuer clock skew is outside its boundary"));
        }
        let capability_ceiling = parse_string_set(value, "capability_ceiling", 64, 128)?;
        let workspace_required = required_bool(value, "workspace_required")?;
        let purpose_required = required_bool(value, "purpose_required")?;
        let minimum_issued_at = optional_u64(value, "minimum_issued_at")?;
        let keys = parse_jwks(
            value
                .get("jwks")
                .ok_or_else(|| configuration("issuer JWKS is missing"))?,
            &allowed_algorithms,
            algorithms,
        )?;
        Ok(Self {
            issuer,
            audiences,
            allowed_algorithms,
            maximum_lifetime_seconds,
            clock_skew_seconds,
            capability_ceiling,
            workspace_required,
            purpose_required,
            minimum_issued_at,
            keys,
        })
    }

    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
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
    pub const fn minimum_issued_at(&self) -> Option<u64> {
        self.minimum_issued_at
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
    pub fn audiences(&self) -> &BTreeSet<String> {
        &self.audiences
    }

    #[must_use]
    pub fn capability_ceiling(&self) -> &BTreeSet<String> {
        &self.capability_ceiling
    }

    #[must_use]
    pub fn allowed_algorithms(&self) -> &BTreeSet<String> {
        &self.allowed_algorithms
    }
}

struct StoredKey {
    algorithm: String,
    key: Arc<dyn VerificationKey>,
}

fn parse_jwks(
    value: &Value,
    allowed_algorithms: &BTreeSet<String>,
    algorithms: &SignatureAlgorithmRegistry,
) -> Result<BTreeMap<String, StoredKey>, TokenError> {
    let jwks = value
        .as_object()
        .ok_or_else(|| configuration("issuer JWKS must be an object"))?;
    exact_members(jwks, &["keys"])?;
    let values = required_array(jwks, "keys", 1, MAXIMUM_KEYS)?;
    let mut keys = BTreeMap::new();
    for value in values {
        let value = value
            .as_object()
            .ok_or_else(|| configuration("JWK must be an object"))?;
        let key_id = required_string(value, "kid", 128)?;
        if !key_id.bytes().all(is_token_safe_ascii) {
            return Err(configuration("JWK kid contains a non-token-safe character"));
        }
        let algorithm = required_string(value, "alg", 32)?;
        if !allowed_algorithms.contains(algorithm) {
            return Err(configuration("JWK algorithm is not enabled for its issuer"));
        }
        let key = algorithms.parse_key(algorithm, value)?;
        if keys
            .insert(
                key_id.to_owned(),
                StoredKey {
                    algorithm: algorithm.to_owned(),
                    key,
                },
            )
            .is_some()
        {
            return Err(configuration("issuer JWKS contains duplicate kid values"));
        }
    }
    Ok(keys)
}

fn exact_members(value: &Map<String, Value>, allowed: &[&str]) -> Result<(), TokenError> {
    let allowed = allowed.iter().copied().collect::<BTreeSet<_>>();
    if value.keys().any(|name| !allowed.contains(name.as_str())) {
        return Err(configuration("trust snapshot contains an unknown member"));
    }
    Ok(())
}

fn required_string<'a>(
    value: &'a Map<String, Value>,
    name: &'static str,
    maximum_bytes: usize,
) -> Result<&'a str, TokenError> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= maximum_bytes)
        .ok_or_else(|| configuration("trust snapshot string member is missing or invalid"))
}

fn required_u64(value: &Map<String, Value>, name: &'static str) -> Result<u64, TokenError> {
    value
        .get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| configuration("trust snapshot integer member is missing or invalid"))
}

fn optional_u64(value: &Map<String, Value>, name: &'static str) -> Result<Option<u64>, TokenError> {
    value
        .get(name)
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| configuration("trust snapshot optional integer is invalid"))
        })
        .transpose()
}

fn required_bool(value: &Map<String, Value>, name: &'static str) -> Result<bool, TokenError> {
    value
        .get(name)
        .and_then(Value::as_bool)
        .ok_or_else(|| configuration("trust snapshot boolean member is missing or invalid"))
}

fn required_array<'a>(
    value: &'a Map<String, Value>,
    name: &'static str,
    minimum: usize,
    maximum: usize,
) -> Result<&'a [Value], TokenError> {
    value
        .get(name)
        .and_then(Value::as_array)
        .filter(|values| (minimum..=maximum).contains(&values.len()))
        .map(Vec::as_slice)
        .ok_or_else(|| configuration("trust snapshot array member is missing or invalid"))
}

fn parse_string_set(
    value: &Map<String, Value>,
    name: &'static str,
    maximum_items: usize,
    maximum_item_bytes: usize,
) -> Result<BTreeSet<String>, TokenError> {
    let values = required_array(value, name, 1, maximum_items)?;
    let mut result = BTreeSet::new();
    let mut total_bytes = 0_usize;
    for value in values {
        let value = value
            .as_str()
            .filter(|value| !value.is_empty() && value.len() <= maximum_item_bytes)
            .ok_or_else(|| configuration("trust snapshot set entry is invalid"))?;
        validate_text(value)?;
        total_bytes = total_bytes
            .checked_add(value.len())
            .ok_or_else(|| configuration("trust snapshot set size overflow"))?;
        if total_bytes > 8_192 || !result.insert(value.to_owned()) {
            return Err(configuration(
                "trust snapshot set is duplicate or too large",
            ));
        }
    }
    Ok(result)
}

fn validate_text(value: &str) -> Result<(), TokenError> {
    if value.trim() != value || value.chars().any(char::is_control) {
        return Err(configuration("trust snapshot text member is invalid"));
    }
    Ok(())
}

fn is_token_safe_ascii(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
}
