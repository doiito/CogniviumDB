use std::time::{SystemTime, UNIX_EPOCH};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use cognivium_credentials::BearerCredential;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};

const ISSUER: &str = "https://signed-e2e.invalid/issuer";
const AUDIENCE: &str = "cogniviumdb";
const KEY_ID: &str = "signed-e2e-ed25519";

pub(crate) struct TestIssuer {
    key: Ed25519KeyPair,
    generation: u64,
}

impl std::fmt::Debug for TestIssuer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TestIssuer")
            .field("generation", &self.generation)
            .field("key", &"redacted")
            .finish()
    }
}

impl TestIssuer {
    pub(crate) fn random(generation: u64) -> Self {
        let mut seed = [0_u8; 32];
        getrandom::fill(&mut seed).expect("operating-system random source");
        let key = Ed25519KeyPair::from_seed_unchecked(&seed).expect("Ed25519 seed");
        seed.fill(0);
        Self { key, generation }
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) fn trust(&self) -> Value {
        json!({
            "format": "cognivium.authorization-trust.v1",
            "policy_generation": self.generation,
            "issuers": [{
                "issuer": ISSUER,
                "audiences": [AUDIENCE],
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
                    "kid": KEY_ID,
                    "kty": "OKP",
                    "crv": "Ed25519",
                    "x": URL_SAFE_NO_PAD.encode(self.key.public_key().as_ref()),
                    "use": "sig",
                    "key_ops": ["verify"]
                }]}
            }]
        })
    }

    pub(crate) fn token(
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

    pub(crate) fn expired_token(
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
            serde_json::to_vec(&json!({"alg":"EdDSA", "kid":KEY_ID, "typ":"at+jwt"}))
                .expect("serialize signed header"),
        );
        let mut token_id = [0_u8; 16];
        getrandom::fill(&mut token_id).expect("operating-system random source");
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "iss": ISSUER,
                "sub": subject,
                "aud": AUDIENCE,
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

pub(crate) fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_secs()
}

pub(crate) fn unix_millis() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_millis(),
    )
    .expect("current Unix millisecond fits i64")
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(encoded, "{byte:02x}").expect("writing to String cannot fail");
    }
    encoded
}
