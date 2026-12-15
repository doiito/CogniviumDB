//! Test-only short-lived signed credential issuer shared by process E2E suites.

use std::time::{SystemTime, UNIX_EPOCH};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use cognivium_credentials::BearerCredential;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};

const ISSUER: &str = "https://signed-e2e.invalid/issuer";
const AUDIENCE: &str = "cogniviumdb";
const KEY_ID: &str = "signed-e2e-ed25519";

/// Ephemeral Ed25519 issuer that never exposes its signing key.
pub struct TestIssuer {
    key: Ed25519KeyPair,
    generation: u64,
    issuer: String,
    audience: String,
    key_id: String,
}

impl std::fmt::Debug for TestIssuer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TestIssuer")
            .field("generation", &self.generation)
            .field("key", &"[REDACTED]")
            .finish()
    }
}

impl TestIssuer {
    /// Creates a new issuer from the operating-system random source.
    #[must_use]
    pub fn random(generation: u64) -> Self {
        Self::random_for(generation, ISSUER, AUDIENCE, KEY_ID)
    }

    /// Creates an ephemeral issuer for a caller-owned HTTPS test endpoint.
    #[must_use]
    pub fn random_for(
        generation: u64,
        issuer: impl Into<String>,
        audience: impl Into<String>,
        key_id: impl Into<String>,
    ) -> Self {
        assert_ne!(generation, 0, "test trust generation must be nonzero");
        let mut seed = [0_u8; 32];
        getrandom::fill(&mut seed).expect("operating-system random source");
        let key = Ed25519KeyPair::from_seed_unchecked(&seed).expect("Ed25519 seed");
        seed.fill(0);
        Self {
            key,
            generation,
            issuer: issuer.into(),
            audience: audience.into(),
            key_id: key_id.into(),
        }
    }

    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Returns the public-only trust snapshot consumed by the production daemon.
    #[must_use]
    pub fn trust(&self) -> Value {
        json!({
            "format": "cognivium.authorization-trust.v1",
            "policy_generation": self.generation,
            "issuers": [{
                "issuer": self.issuer,
                "audiences": [self.audience],
                "algorithms": ["EdDSA"],
                "maximum_lifetime_seconds": 300,
                "clock_skew_seconds": 5,
                "capability_ceiling": [
                    "audit.read",
                    "deletion.govern",
                    "resource.manage",
                    "resource.write",
                    "retention.manage"
                ],
                "workspace_required": false,
                "purpose_required": false,
                "jwks": {"keys": [{
                    "alg": "EdDSA",
                    "kid": self.key_id,
                    "kty": "OKP",
                    "crv": "Ed25519",
                    "x": URL_SAFE_NO_PAD.encode(self.key.public_key().as_ref()),
                    "use": "sig",
                    "key_ops": ["verify"]
                }]}
            }]
        })
    }

    /// Returns only the public JWKS served by an OIDC test endpoint.
    #[must_use]
    pub fn jwks(&self) -> Value {
        self.trust()["issuers"][0]["jwks"].clone()
    }

    /// Signs a short-lived capability token using the current wall clock.
    #[must_use]
    pub fn token(
        &self,
        subject: &str,
        tenant: &str,
        capabilities: &[&str],
        resources: &[&str],
    ) -> BearerCredential {
        let now = unix_seconds();
        self.token_at(
            subject,
            tenant,
            capabilities,
            resources,
            now.saturating_sub(1),
            now.saturating_add(240),
        )
    }

    /// Signs an already expired token for authorization negative tests.
    #[must_use]
    pub fn expired_token(
        &self,
        subject: &str,
        tenant: &str,
        capabilities: &[&str],
        resources: &[&str],
    ) -> BearerCredential {
        let now = unix_seconds();
        self.token_at(
            subject,
            tenant,
            capabilities,
            resources,
            now.saturating_sub(240),
            now.saturating_sub(30),
        )
    }

    fn token_at(
        &self,
        subject: &str,
        tenant: &str,
        capabilities: &[&str],
        resources: &[&str],
        issued_at: u64,
        expires_at: u64,
    ) -> BearerCredential {
        let header = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({"alg":"EdDSA", "kid":self.key_id, "typ":"at+jwt"}))
                .expect("serialize signed header"),
        );
        let mut token_id = [0_u8; 16];
        getrandom::fill(&mut token_id).expect("operating-system random source");
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "iss": self.issuer,
                "sub": subject,
                "aud": self.audience,
                "iat": issued_at,
                "nbf": issued_at,
                "exp": expires_at,
                "jti": hex(&token_id),
                "cognivium": {
                    "tenant": tenant,
                    "capabilities": capabilities,
                    "resources": resources
                }
            }))
            .expect("serialize signed claims"),
        );
        token_id.fill(0);
        let input = format!("{header}.{payload}");
        let signature = URL_SAFE_NO_PAD.encode(self.key.sign(input.as_bytes()).as_ref());
        BearerCredential::from_owned(format!("{input}.{signature}"))
            .expect("generated compact JWS satisfies bearer boundary")
    }
}

#[must_use]
pub fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_secs()
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(encoded, "{byte:02x}").expect("writing to String cannot fail");
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trust_is_public_and_debug_is_redacted() {
        let issuer = TestIssuer::random(7);
        let trust = issuer.trust();
        assert_eq!(trust["policy_generation"], 7);
        assert!(trust.to_string().contains("\"kty\":\"OKP\""));
        assert!(!trust.to_string().contains("private"));
        let debug = format!("{issuer:?}");
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("Ed25519KeyPair"));
    }

    #[test]
    fn signed_tokens_are_unique_bounded_and_redacted() {
        let issuer = TestIssuer::random(9);
        let first = issuer.token("alice", "tenant", &["deletion.govern"], &["deletion"]);
        let second = issuer.token("alice", "tenant", &["deletion.govern"], &["deletion"]);
        assert_ne!(first.expose(), second.expose());
        assert!(first.expose().len() <= 16_384);
        assert_eq!(first.expose().split('.').count(), 3);
        assert!(!format!("{first:?}").contains(first.expose()));
    }
}
