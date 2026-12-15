use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::signature::{self, RsaPublicKeyComponents};
use serde_json::{Map, Value};

use crate::error::{TokenError, configuration};

pub trait VerificationKey: fmt::Debug + Send + Sync + 'static {
    fn verify(&self, message: &[u8], signature: &[u8]) -> bool;
}

pub trait SignatureAlgorithm: fmt::Debug + Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn parse_jwk(&self, value: &Map<String, Value>)
    -> Result<Arc<dyn VerificationKey>, TokenError>;
}

#[derive(Default)]
pub struct SignatureAlgorithmRegistry {
    algorithms: BTreeMap<&'static str, Arc<dyn SignatureAlgorithm>>,
}

impl fmt::Debug for SignatureAlgorithmRegistry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SignatureAlgorithmRegistry")
            .field("algorithms", &self.algorithms.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl SignatureAlgorithmRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, algorithm: Arc<dyn SignatureAlgorithm>) -> Result<(), TokenError> {
        let name = algorithm.name();
        if name.is_empty()
            || name.len() > 32
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            || self.algorithms.contains_key(name)
        {
            return Err(configuration("invalid or duplicate signature algorithm"));
        }
        self.algorithms.insert(name, algorithm);
        Ok(())
    }

    pub fn production() -> Result<Self, TokenError> {
        let mut registry = Self::new();
        registry.register(Arc::new(Ed25519Algorithm))?;
        registry.register(Arc::new(P256Algorithm))?;
        registry.register(Arc::new(Rsa256Algorithm))?;
        Ok(registry)
    }

    pub(crate) fn parse_key(
        &self,
        algorithm: &str,
        value: &Map<String, Value>,
    ) -> Result<Arc<dyn VerificationKey>, TokenError> {
        self.algorithms
            .get(algorithm)
            .ok_or_else(|| configuration("JWK uses an unregistered algorithm"))?
            .parse_jwk(value)
    }

    /// Reports whether an algorithm is explicitly registered. Callers use
    /// this to reject trust policy before accepting any remote key material.
    #[must_use]
    pub fn supports(&self, algorithm: &str) -> bool {
        self.algorithms.contains_key(algorithm)
    }
}

#[derive(Debug)]
struct Ed25519Algorithm;

impl SignatureAlgorithm for Ed25519Algorithm {
    fn name(&self) -> &'static str {
        "EdDSA"
    }

    fn parse_jwk(
        &self,
        value: &Map<String, Value>,
    ) -> Result<Arc<dyn VerificationKey>, TokenError> {
        exact_fields(value, &["alg", "crv", "key_ops", "kid", "kty", "use", "x"])?;
        require_equal(value, "kty", "OKP")?;
        require_equal(value, "crv", "Ed25519")?;
        require_equal(value, "alg", self.name())?;
        validate_use(value)?;
        let public_key = decode_exact(value, "x", 32)?;
        Ok(Arc::new(UnparsedKey {
            algorithm: &signature::ED25519,
            public_key,
            signature_length: 64,
        }))
    }
}

#[derive(Debug)]
struct P256Algorithm;

impl SignatureAlgorithm for P256Algorithm {
    fn name(&self) -> &'static str {
        "ES256"
    }

    fn parse_jwk(
        &self,
        value: &Map<String, Value>,
    ) -> Result<Arc<dyn VerificationKey>, TokenError> {
        exact_fields(
            value,
            &["alg", "crv", "key_ops", "kid", "kty", "use", "x", "y"],
        )?;
        require_equal(value, "kty", "EC")?;
        require_equal(value, "crv", "P-256")?;
        require_equal(value, "alg", self.name())?;
        validate_use(value)?;
        let x = decode_exact(value, "x", 32)?;
        let y = decode_exact(value, "y", 32)?;
        let mut public_key = Vec::with_capacity(65);
        public_key.push(4);
        public_key.extend_from_slice(&x);
        public_key.extend_from_slice(&y);
        Ok(Arc::new(UnparsedKey {
            algorithm: &signature::ECDSA_P256_SHA256_FIXED,
            public_key,
            signature_length: 64,
        }))
    }
}

#[derive(Debug)]
struct Rsa256Algorithm;

impl SignatureAlgorithm for Rsa256Algorithm {
    fn name(&self) -> &'static str {
        "RS256"
    }

    fn parse_jwk(
        &self,
        value: &Map<String, Value>,
    ) -> Result<Arc<dyn VerificationKey>, TokenError> {
        exact_fields(value, &["alg", "e", "key_ops", "kid", "kty", "n", "use"])?;
        require_equal(value, "kty", "RSA")?;
        require_equal(value, "alg", self.name())?;
        validate_use(value)?;
        let modulus = decode_bounded(value, "n", 256, 1_024)?;
        let exponent = decode_bounded(value, "e", 1, 5)?;
        if modulus.first() == Some(&0) || exponent.first() == Some(&0) {
            return Err(configuration(
                "RSA integers must use minimal unsigned encoding",
            ));
        }
        let leading_bits = 8_u32.saturating_sub(modulus[0].leading_zeros());
        let modulus_bits = (modulus.len() - 1)
            .checked_mul(8)
            .and_then(|bits| bits.checked_add(leading_bits as usize))
            .ok_or_else(|| configuration("RSA modulus size overflow"))?;
        if !(2_048..=8_192).contains(&modulus_bits)
            || modulus.last().is_none_or(|byte| byte & 1 == 0)
        {
            return Err(configuration(
                "RSA modulus must be an odd 2048 to 8192 bit integer",
            ));
        }
        let exponent_value = exponent
            .iter()
            .try_fold(0_u64, |value, byte| {
                value.checked_mul(256)?.checked_add(u64::from(*byte))
            })
            .ok_or_else(|| configuration("RSA exponent is out of range"))?;
        if !(3..=(1_u64 << 33) - 1).contains(&exponent_value) || exponent_value % 2 == 0 {
            return Err(configuration(
                "RSA exponent is outside the verification backend boundary",
            ));
        }
        Ok(Arc::new(RsaKey { modulus, exponent }))
    }
}

struct UnparsedKey {
    algorithm: &'static dyn signature::VerificationAlgorithm,
    public_key: Vec<u8>,
    signature_length: usize,
}

impl fmt::Debug for UnparsedKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UnparsedKey")
            .field("signature_length", &self.signature_length)
            .finish_non_exhaustive()
    }
}

impl VerificationKey for UnparsedKey {
    fn verify(&self, message: &[u8], signature_bytes: &[u8]) -> bool {
        signature_bytes.len() == self.signature_length
            && signature::UnparsedPublicKey::new(self.algorithm, &self.public_key)
                .verify(message, signature_bytes)
                .is_ok()
    }
}

struct RsaKey {
    modulus: Vec<u8>,
    exponent: Vec<u8>,
}

impl fmt::Debug for RsaKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RsaKey")
            .field("modulus_bytes", &self.modulus.len())
            .finish_non_exhaustive()
    }
}

impl VerificationKey for RsaKey {
    fn verify(&self, message: &[u8], signature_bytes: &[u8]) -> bool {
        signature_bytes.len() == self.modulus.len()
            && RsaPublicKeyComponents {
                n: &self.modulus,
                e: &self.exponent,
            }
            .verify(
                &signature::RSA_PKCS1_2048_8192_SHA256,
                message,
                signature_bytes,
            )
            .is_ok()
    }
}

fn exact_fields(value: &Map<String, Value>, allowed: &[&str]) -> Result<(), TokenError> {
    let allowed = allowed.iter().copied().collect::<BTreeSet<_>>();
    if value.keys().any(|name| !allowed.contains(name.as_str())) {
        return Err(configuration("JWK contains an unknown or private member"));
    }
    Ok(())
}

fn require_equal(
    value: &Map<String, Value>,
    name: &'static str,
    expected: &'static str,
) -> Result<(), TokenError> {
    if require_string(value, name)? != expected {
        return Err(configuration("JWK member does not match its algorithm"));
    }
    Ok(())
}

fn require_string<'a>(
    value: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a str, TokenError> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| configuration("JWK requires a non-empty string member"))
}

fn validate_use(value: &Map<String, Value>) -> Result<(), TokenError> {
    if value
        .get("use")
        .is_some_and(|value| value.as_str() != Some("sig"))
    {
        return Err(configuration("JWK use must be sig"));
    }
    if let Some(operations) = value.get("key_ops") {
        let operations = operations
            .as_array()
            .ok_or_else(|| configuration("JWK key_ops must be an array"))?;
        let mut seen = BTreeSet::new();
        for operation in operations {
            let operation = operation
                .as_str()
                .ok_or_else(|| configuration("JWK key_ops entries must be strings"))?;
            if !seen.insert(operation) || operation != "verify" {
                return Err(configuration("JWK key_ops may contain only verify"));
            }
        }
        if !seen.contains("verify") {
            return Err(configuration("JWK key_ops must contain verify"));
        }
    }
    Ok(())
}

fn decode_exact(
    value: &Map<String, Value>,
    name: &'static str,
    length: usize,
) -> Result<Vec<u8>, TokenError> {
    decode_bounded(value, name, length, length)
}

fn decode_bounded(
    value: &Map<String, Value>,
    name: &'static str,
    minimum: usize,
    maximum: usize,
) -> Result<Vec<u8>, TokenError> {
    let encoded = require_string(value, name)?;
    if encoded.contains('=') {
        return Err(configuration("JWK base64url must be unpadded"));
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| configuration("JWK member is not canonical base64url"))?;
    if !(minimum..=maximum).contains(&decoded.len()) || URL_SAFE_NO_PAD.encode(&decoded) != encoded
    {
        return Err(configuration(
            "JWK member violates its decoded byte boundary",
        ));
    }
    Ok(decoded)
}
