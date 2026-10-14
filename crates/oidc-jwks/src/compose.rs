use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use cognivium_auth_token::{SignatureAlgorithmRegistry, TrustSnapshot};
use serde_json::{Map, Value, json};

use crate::MAXIMUM_JWKS_BYTES;
use crate::config::{OidcConfig, policy_json};
use crate::error::{OidcError, composition, jwks};

pub struct ComposedTrust {
    encoded: Vec<u8>,
    semantic_digest: [u8; 32],
    snapshot: TrustSnapshot,
}

impl fmt::Debug for ComposedTrust {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ComposedTrust")
            .field("policy_generation", &self.snapshot.policy_generation())
            .field("encoded_bytes", &self.encoded.len())
            .finish_non_exhaustive()
    }
}

impl ComposedTrust {
    #[must_use]
    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }
    #[must_use]
    pub const fn semantic_digest(&self) -> &[u8; 32] {
        &self.semantic_digest
    }
    #[must_use]
    pub const fn snapshot(&self) -> &TrustSnapshot {
        &self.snapshot
    }
    #[must_use]
    pub fn into_snapshot(self) -> TrustSnapshot {
        self.snapshot
    }
}

pub fn compose_trust(
    config: &OidcConfig,
    remote_jwks: &BTreeMap<String, Vec<u8>>,
    policy_generation: u64,
    algorithms: &SignatureAlgorithmRegistry,
) -> Result<ComposedTrust, OidcError> {
    if policy_generation == 0 || remote_jwks.len() != config.issuers().len() {
        return Err(composition("OIDC trust composition input is incomplete"));
    }
    let configured = config
        .issuers()
        .map(|policy| policy.issuer())
        .collect::<BTreeSet<_>>();
    if remote_jwks
        .keys()
        .any(|issuer| !configured.contains(issuer.as_str()))
    {
        return Err(composition(
            "OIDC trust composition contains an unknown issuer",
        ));
    }

    let mut policies = Vec::with_capacity(configured.len());
    for policy in config.issuers() {
        let source = remote_jwks
            .get(policy.issuer())
            .ok_or_else(|| composition("OIDC trust composition is missing an issuer"))?;
        let jwks = canonical_jwks(source)?;
        let mut object = policy_json(policy)
            .as_object()
            .cloned()
            .ok_or_else(|| composition("OIDC issuer policy canonicalization failed"))?;
        object.insert("jwks".into(), jwks);
        policies.push(Value::Object(object));
    }
    let semantic_bytes = serde_json::to_vec(&policies)
        .map_err(|_| composition("OIDC trust semantics could not be encoded"))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-oidc-trust-semantics-v1\0");
    hasher.update(config.semantic_digest());
    hasher.update(&semantic_bytes);
    let semantic_digest = *hasher.finalize().as_bytes();

    let encoded = serde_json::to_vec(&json!({
        "format": "cognivium.authorization-trust.v1",
        "policy_generation": policy_generation,
        "issuers": policies,
    }))
    .map_err(|_| composition("OIDC trust snapshot could not be encoded"))?;
    let snapshot = TrustSnapshot::from_json(&encoded, algorithms)
        .map_err(|_| composition("OIDC trust snapshot failed strict verification"))?;
    Ok(ComposedTrust {
        encoded,
        semantic_digest,
        snapshot,
    })
}

fn canonical_jwks(source: &[u8]) -> Result<Value, OidcError> {
    let value = cognivium_strict_json::parse_strict_json(source, MAXIMUM_JWKS_BYTES, 16, 8_192)
        .map_err(|_| jwks("remote JWKS JSON is invalid"))?;
    let object = value
        .as_object()
        .ok_or_else(|| jwks("remote JWKS root must be an object"))?;
    if object.len() != 1 || !object.contains_key("keys") {
        return Err(jwks("remote JWKS contains missing or unknown members"));
    }
    let keys = object
        .get("keys")
        .and_then(Value::as_array)
        .filter(|keys| (1..=256).contains(&keys.len()))
        .ok_or_else(|| jwks("remote JWKS key array boundary is invalid"))?;
    let mut ordered = BTreeMap::new();
    for key in keys {
        let key = key
            .as_object()
            .ok_or_else(|| jwks("remote JWK must be an object"))?;
        let kid = key
            .get("kid")
            .and_then(Value::as_str)
            .filter(|kid| {
                !kid.is_empty()
                    && kid.len() <= 128
                    && kid.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
                    })
            })
            .ok_or_else(|| jwks("remote JWK key identifier is invalid"))?;
        if ordered
            .insert(kid.to_owned(), Value::Object(key.clone()))
            .is_some()
        {
            return Err(jwks("remote JWKS key identifier is duplicated"));
        }
    }
    let mut output = Map::new();
    output.insert("keys".into(), Value::Array(ordered.into_values().collect()));
    Ok(Value::Object(output))
}
