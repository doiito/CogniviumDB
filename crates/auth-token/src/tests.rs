use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use ring::rand::SystemRandom;
use ring::signature::{
    ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, Ed25519KeyPair, KeyPair, RSA_PKCS1_SHA256,
    RsaKeyPair,
};
use serde_json::{Map, Value, json};

use crate::{
    SignatureAlgorithm, SignatureAlgorithmRegistry, TokenError, TokenErrorKind, TrustSnapshot,
    VerificationKey,
};

const NOW: u64 = 1_000;

enum TestSigner {
    Ed25519(Ed25519KeyPair),
    P256(EcdsaKeyPair),
    Rsa {
        key: Box<RsaKeyPair>,
        modulus: Vec<u8>,
    },
}

impl TestSigner {
    fn ed25519() -> Self {
        let rng = SystemRandom::new();
        let document = Ed25519KeyPair::generate_pkcs8(&rng).expect("generate Ed25519 PKCS#8");
        Self::Ed25519(Ed25519KeyPair::from_pkcs8(document.as_ref()).expect("parse Ed25519 PKCS#8"))
    }

    fn p256() -> Self {
        let rng = SystemRandom::new();
        let document = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
            .expect("generate P-256 PKCS#8");
        Self::P256(
            EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, document.as_ref(), &rng)
                .expect("parse P-256 PKCS#8"),
        )
    }

    fn rsa() -> Self {
        let fixture: Value =
            serde_json::from_str(include_str!("../testdata/rsa2048-public-test-key.json"))
                .expect("public test fixture");
        let pkcs8 = STANDARD
            .decode(fixture["pkcs8_base64"].as_str().expect("PKCS#8"))
            .expect("base64 PKCS#8");
        let encoded = fixture["modulus_hex"].as_str().expect("modulus hex");
        let modulus = encoded
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|bytes| {
                u8::from_str_radix(std::str::from_utf8(bytes).unwrap(), 16).expect("hex modulus")
            })
            .collect();
        Self::Rsa {
            key: Box::new(RsaKeyPair::from_pkcs8(&pkcs8).expect("RSA PKCS#8")),
            modulus,
        }
    }

    fn algorithm(&self) -> &'static str {
        match self {
            Self::Ed25519(_) => "EdDSA",
            Self::P256(_) => "ES256",
            Self::Rsa { .. } => "RS256",
        }
    }

    fn jwk(&self, key_id: &str) -> Value {
        match self {
            Self::Ed25519(key) => json!({
                "alg": "EdDSA",
                "crv": "Ed25519",
                "key_ops": ["verify"],
                "kid": key_id,
                "kty": "OKP",
                "use": "sig",
                "x": encode(key.public_key().as_ref()),
            }),
            Self::P256(key) => {
                let public = key.public_key().as_ref();
                assert_eq!(public.len(), 65);
                json!({
                    "alg": "ES256",
                    "crv": "P-256",
                    "key_ops": ["verify"],
                    "kid": key_id,
                    "kty": "EC",
                    "use": "sig",
                    "x": encode(&public[1..33]),
                    "y": encode(&public[33..65]),
                })
            }
            Self::Rsa { modulus, .. } => json!({
                "alg": "RS256",
                "e": "AQAB",
                "key_ops": ["verify"],
                "kid": key_id,
                "kty": "RSA",
                "n": encode(modulus),
                "use": "sig",
            }),
        }
    }

    fn sign(&self, message: &[u8]) -> Vec<u8> {
        match self {
            Self::Ed25519(key) => key.sign(message).as_ref().to_vec(),
            Self::P256(key) => key
                .sign(&SystemRandom::new(), message)
                .expect("sign P-256 input")
                .as_ref()
                .to_vec(),
            Self::Rsa { key, .. } => {
                let mut signature = vec![0; key.public().modulus_len()];
                key.sign(
                    &RSA_PKCS1_SHA256,
                    &SystemRandom::new(),
                    message,
                    &mut signature,
                )
                .expect("sign RSA input");
                signature
            }
        }
    }
}

fn encode(value: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(value)
}

fn base_claims() -> Value {
    json!({
        "iss": "https://issuer.example/auth",
        "sub": "agent-7",
        "aud": ["cogniviumdb", "secondary"],
        "iat": 900,
        "nbf": 900,
        "exp": 1100,
        "jti": "request-token-1",
        "cognivium": {
            "tenant": "tenant-a",
            "capabilities": ["query.execute", "memory.read"],
            "resources": ["query", "memory"],
            "workspaces": ["workspace-a"],
            "purposes": ["agent-retrieval"]
        }
    })
}

fn trust_source(jwk: Value, algorithm: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "format": "cognivium.authorization-trust.v1",
        "policy_generation": 7,
        "issuers": [{
            "issuer": "https://issuer.example/auth",
            "audiences": ["cogniviumdb"],
            "algorithms": [algorithm],
            "maximum_lifetime_seconds": 300,
            "clock_skew_seconds": 10,
            "capability_ceiling": ["query.execute", "memory.read", "memory.write"],
            "workspace_required": true,
            "purpose_required": true,
            "minimum_issued_at": 800,
            "jwks": {"keys": [jwk]}
        }]
    }))
    .expect("serialize trust source")
}

fn snapshot(signer: &TestSigner) -> TrustSnapshot {
    TrustSnapshot::from_json(
        &trust_source(signer.jwk("current-key"), signer.algorithm()),
        &SignatureAlgorithmRegistry::production().expect("production algorithm registry"),
    )
    .expect("parse test trust snapshot")
}

fn token(signer: &TestSigner, header: Value, claims: &Value) -> String {
    token_from_payload_bytes(
        signer,
        header,
        &serde_json::to_vec(claims).expect("serialize claims"),
    )
}

fn token_from_payload_bytes(signer: &TestSigner, header: Value, payload: &[u8]) -> String {
    let header = encode(&serde_json::to_vec(&header).expect("serialize header"));
    let payload = encode(payload);
    let signing_input = format!("{header}.{payload}");
    let signature = encode(&signer.sign(signing_input.as_bytes()));
    format!("{signing_input}.{signature}")
}

fn standard_header(signer: &TestSigner) -> Value {
    json!({"alg": signer.algorithm(), "kid": "current-key", "typ": "at+jwt"})
}

fn assert_valid_algorithm(signer: TestSigner) {
    let snapshot = snapshot(&signer);
    let compact = token(&signer, standard_header(&signer), &base_claims());
    let verified = snapshot
        .verify_at(&compact, NOW)
        .expect("verify signed capability");
    assert_eq!(verified.tenant, "tenant-a");
    assert_eq!(verified.subject, "agent-7");
    assert_eq!(verified.policy_generation, 7);
    assert!(verified.capabilities.contains("query.execute"));
    verified
        .authorize(
            "query.execute",
            "query",
            Some("workspace-a"),
            Some("agent-retrieval"),
        )
        .expect("authorize matching request");

    let (prefix, encoded_signature) = compact.rsplit_once('.').expect("signature segment");
    let mut signature = URL_SAFE_NO_PAD
        .decode(encoded_signature)
        .expect("decode signature");
    signature[0] ^= 1;
    assert_eq!(
        snapshot
            .verify_at(&format!("{prefix}.{}", encode(&signature)), NOW)
            .expect_err("reject signature bit flip")
            .kind,
        TokenErrorKind::InvalidSignature
    );

    let wrong_key = json!({"alg": signer.algorithm(), "kid": "retired-key", "typ": "at+jwt"});
    assert_eq!(
        snapshot
            .verify_at(&token(&signer, wrong_key, &base_claims()), NOW)
            .expect_err("reject unknown key id")
            .kind,
        TokenErrorKind::InvalidSignature
    );
}

#[test]
fn verifies_ed25519_capability_token() {
    assert_valid_algorithm(TestSigner::ed25519());
}

#[test]
fn verifies_p256_capability_token() {
    assert_valid_algorithm(TestSigner::p256());
}

#[test]
fn verifies_rsa_capability_token() {
    assert_valid_algorithm(TestSigner::rsa());
}

#[test]
fn signature_bit_flip_and_algorithm_confusion_fail_closed() {
    let signer = TestSigner::ed25519();
    let snapshot = snapshot(&signer);
    let valid = token(&signer, standard_header(&signer), &base_claims());
    let (prefix, encoded_signature) = valid.rsplit_once('.').expect("signature segment");
    let mut signature = URL_SAFE_NO_PAD
        .decode(encoded_signature)
        .expect("decode signature");
    signature[0] ^= 1;
    let changed = format!("{prefix}.{}", encode(&signature));
    assert_eq!(
        snapshot
            .verify_at(&changed, NOW)
            .expect_err("reject bit flip")
            .kind,
        TokenErrorKind::InvalidSignature
    );

    let confused_header = json!({"alg": "ES256", "kid": "current-key", "typ": "at+jwt"});
    assert_eq!(
        snapshot
            .verify_at(&token(&signer, confused_header, &base_claims()), NOW)
            .expect_err("reject algorithm confusion")
            .kind,
        TokenErrorKind::InvalidSignature
    );
}

#[test]
fn strict_jws_framing_rejects_unsafe_headers_and_encoding() {
    let signer = TestSigner::ed25519();
    let snapshot = snapshot(&signer);
    for header in [
        json!({"alg": "EdDSA", "kid": "current-key", "typ": "JWT"}),
        json!({"alg": "EdDSA", "kid": "current-key", "typ": "at+jwt", "jku": "https://evil"}),
        json!({"alg": "none", "kid": "current-key", "typ": "at+jwt"}),
    ] {
        assert!(
            snapshot
                .verify_at(&token(&signer, header, &base_claims()), NOW)
                .is_err()
        );
    }
    let valid = token(&signer, standard_header(&signer), &base_claims());
    assert!(snapshot.verify_at(&format!("{valid}.extra"), NOW).is_err());
    let padded = valid.replacen('.', "=.", 1);
    assert!(snapshot.verify_at(&padded, NOW).is_err());
    assert!(
        snapshot
            .verify_at(&"x".repeat(16 * 1_024 + 1), NOW)
            .is_err()
    );
}

#[test]
fn duplicate_payload_member_is_rejected_before_authorization() {
    let signer = TestSigner::ed25519();
    let snapshot = snapshot(&signer);
    let payload = br#"{"iss":"https://issuer.example/auth","iss":"https://issuer.example/auth"}"#;
    let compact = token_from_payload_bytes(&signer, standard_header(&signer), payload);
    assert_eq!(
        snapshot
            .verify_at(&compact, NOW)
            .expect_err("reject duplicate claim")
            .kind,
        TokenErrorKind::Malformed
    );
}

#[test]
fn temporal_audience_revocation_and_ceiling_rules_are_enforced() {
    let signer = TestSigner::ed25519();
    let snapshot = snapshot(&signer);
    let cases = [
        ("aud", json!("other"), TokenErrorKind::InvalidAudience),
        ("nbf", json!(1_031), TokenErrorKind::NotYetValid),
        ("iat", json!(700), TokenErrorKind::Malformed),
        ("exp", json!(1_010), TokenErrorKind::Expired),
        ("nbf", json!(1_100), TokenErrorKind::Malformed),
    ];
    for (name, value, expected) in cases {
        let mut claims = base_claims();
        claims[name] = value;
        assert_eq!(
            snapshot
                .verify_at(&token(&signer, standard_header(&signer), &claims), 1_020)
                .expect_err("reject temporal or audience violation")
                .kind,
            expected,
            "claim {name}"
        );
    }

    let mut claims = base_claims();
    claims["cognivium"]["capabilities"] = json!(["administration.root"]);
    assert_eq!(
        snapshot
            .verify_at(&token(&signer, standard_header(&signer), &claims), NOW)
            .expect_err("reject capability above ceiling")
            .kind,
        TokenErrorKind::CapabilityDenied
    );

    let mut revoked = base_claims();
    revoked["iat"] = json!(799);
    revoked["nbf"] = json!(799);
    revoked["exp"] = json!(999);
    assert_eq!(
        snapshot
            .verify_at(&token(&signer, standard_header(&signer), &revoked), 900)
            .expect_err("reject token below revocation watermark")
            .kind,
        TokenErrorKind::Revoked
    );
}

#[test]
fn request_constraints_are_exact_and_fail_closed() {
    let signer = TestSigner::ed25519();
    let verified = snapshot(&signer)
        .verify_at(
            &token(&signer, standard_header(&signer), &base_claims()),
            NOW,
        )
        .expect("verify token");
    for result in [
        verified.authorize(
            "memory.write",
            "memory",
            Some("workspace-a"),
            Some("agent-retrieval"),
        ),
        verified.authorize(
            "memory.read",
            "administration",
            Some("workspace-a"),
            Some("agent-retrieval"),
        ),
        verified.authorize("memory.read", "memory", None, Some("agent-retrieval")),
        verified.authorize(
            "memory.read",
            "memory",
            Some("workspace-b"),
            Some("agent-retrieval"),
        ),
        verified.authorize("memory.read", "memory", Some("workspace-a"), Some("other")),
    ] {
        assert!(result.is_err());
    }
    assert_eq!(
        verified
            .authorize(
                "memory.read",
                "administration",
                Some("workspace-a"),
                Some("agent-retrieval")
            )
            .unwrap_err()
            .kind,
        TokenErrorKind::ConstraintDenied
    );
}

#[test]
fn cached_capability_revalidation_binds_exact_snapshot_and_time_boundaries() {
    let signer = TestSigner::ed25519();
    let original = snapshot(&signer);
    let compact = token(&signer, standard_header(&signer), &base_claims());
    let verified = original
        .verify_at(&compact, NOW)
        .expect("verified capability");
    original
        .revalidate_at(&verified, 1_109)
        .expect("inside skew-adjusted lifetime");
    assert_eq!(
        original.revalidate_at(&verified, 1_110).unwrap_err().kind,
        TokenErrorKind::Expired
    );
    assert_eq!(
        original.revalidate_at(&verified, 889).unwrap_err().kind,
        TokenErrorKind::NotYetValid
    );
    original
        .revalidate_at(&verified, 890)
        .expect("exact nbf minus skew boundary");

    let mut changed: Value =
        serde_json::from_slice(&trust_source(signer.jwk("current-key"), signer.algorithm()))
            .unwrap();
    changed["issuers"][0]["minimum_issued_at"] = json!(901);
    let same_generation = TrustSnapshot::from_json(
        &serde_json::to_vec(&changed).unwrap(),
        &SignatureAlgorithmRegistry::production().unwrap(),
    )
    .unwrap();
    assert_eq!(
        same_generation
            .revalidate_at(&verified, NOW)
            .unwrap_err()
            .kind,
        TokenErrorKind::InvalidIssuer
    );
    assert_eq!(
        same_generation.verify_at(&compact, NOW).unwrap_err().kind,
        TokenErrorKind::Revoked
    );
    let debug = format!("{verified:?}");
    for sensitive in [
        "tenant-a",
        "workspace-a",
        "agent-retrieval",
        "query.execute",
        "https://issuer.example/auth",
    ] {
        assert!(!debug.contains(sensitive));
    }
}

#[test]
fn trust_snapshot_rejects_duplicates_private_material_and_weak_rsa() {
    let registry = SignatureAlgorithmRegistry::production().expect("registry");
    let duplicate = br#"{"format":"cognivium.authorization-trust.v1","policy_generation":1,"policy_generation":2,"issuers":[]}"#;
    assert!(TrustSnapshot::from_json(duplicate, &registry).is_err());

    let signer = TestSigner::ed25519();
    let mut private_jwk = signer.jwk("current-key");
    private_jwk["d"] = json!(encode(&[7; 32]));
    assert!(
        TrustSnapshot::from_json(&trust_source(private_jwk, signer.algorithm()), &registry)
            .is_err()
    );

    let weak = json!({
        "alg": "RS256", "e": encode(&[1, 0, 1]), "kid": "weak", "kty": "RSA",
        "n": encode(&[0xff; 128]), "use": "sig", "key_ops": ["verify"]
    });
    assert!(TrustSnapshot::from_json(&trust_source(weak, "RS256"), &registry).is_err());
}

#[test]
fn trust_snapshot_rejects_wrong_key_shapes_and_noncanonical_material() {
    let registry = SignatureAlgorithmRegistry::production().expect("registry");
    let ed = TestSigner::ed25519();
    let p256 = TestSigner::p256();

    let mut wrong_type = ed.jwk("current-key");
    wrong_type["kty"] = json!("EC");
    let mut wrong_curve = p256.jwk("current-key");
    wrong_curve["crv"] = json!("P-384");
    let mut padded = ed.jwk("current-key");
    padded["x"] = json!(format!("{}=", padded["x"].as_str().expect("x")));
    let mut signing_key = ed.jwk("current-key");
    signing_key["key_ops"] = json!(["sign", "verify"]);
    let mut wrong_algorithm = ed.jwk("current-key");
    wrong_algorithm["alg"] = json!("ES256");

    for (jwk, algorithm) in [
        (wrong_type, "EdDSA"),
        (wrong_curve, "ES256"),
        (padded, "EdDSA"),
        (signing_key, "EdDSA"),
        (wrong_algorithm, "EdDSA"),
    ] {
        assert!(
            TrustSnapshot::from_json(&trust_source(jwk, algorithm), &registry).is_err(),
            "reject invalid {algorithm} key"
        );
    }
}

#[test]
fn rsa_trust_rejects_nonminimal_weak_even_or_excessive_integer_components() {
    let registry = SignatureAlgorithmRegistry::production().unwrap();
    let signer = TestSigner::rsa();
    let original = signer.jwk("current-key");
    for exponent in [vec![2], vec![0, 3], vec![2, 0, 0, 0, 1], vec![1; 6]] {
        let mut invalid = original.clone();
        invalid["e"] = json!(encode(&exponent));
        assert!(TrustSnapshot::from_json(&trust_source(invalid, "RS256"), &registry).is_err());
    }
    let mut modulus = URL_SAFE_NO_PAD
        .decode(original["n"].as_str().unwrap())
        .unwrap();
    modulus[0] = 0x40; // 2047 bits, even though the byte count is still 256.
    let mut invalid = original.clone();
    invalid["n"] = json!(encode(&modulus));
    assert!(TrustSnapshot::from_json(&trust_source(invalid, "RS256"), &registry).is_err());
    modulus[0] = 0x80;
    *modulus.last_mut().unwrap() &= 0xfe;
    let mut invalid = original;
    invalid["n"] = json!(encode(&modulus));
    assert!(TrustSnapshot::from_json(&trust_source(invalid, "RS256"), &registry).is_err());
}

#[test]
fn malformed_claim_types_sets_and_required_context_are_rejected() {
    let signer = TestSigner::ed25519();
    let snapshot = snapshot(&signer);
    let mut invalid_claims = Vec::new();

    let mut string_time = base_claims();
    string_time["iat"] = json!("900");
    invalid_claims.push(string_time);
    let mut controlled_audience = base_claims();
    controlled_audience["aud"] = json!(["cogniviumdb", "secondary\nline"]);
    invalid_claims.push(controlled_audience);
    let mut duplicate_capability = base_claims();
    duplicate_capability["cognivium"]["capabilities"] = json!(["query.execute", "query.execute"]);
    invalid_claims.push(duplicate_capability);
    let mut empty_resource = base_claims();
    empty_resource["cognivium"]["resources"] = json!([]);
    invalid_claims.push(empty_resource);
    let mut missing_workspace = base_claims();
    missing_workspace["cognivium"]
        .as_object_mut()
        .expect("cognivium object")
        .remove("workspaces");
    invalid_claims.push(missing_workspace);
    let mut unknown_constraint = base_claims();
    unknown_constraint["cognivium"]["role"] = json!("admin");
    invalid_claims.push(unknown_constraint);

    for claims in invalid_claims {
        assert!(
            snapshot
                .verify_at(&token(&signer, standard_header(&signer), &claims), NOW)
                .is_err()
        );
    }
}

#[test]
fn debug_output_does_not_expose_keys_or_snapshot_digest() {
    let signer = TestSigner::ed25519();
    let public_key = signer.jwk("sensitive-kid")["x"]
        .as_str()
        .expect("public key")
        .to_owned();
    let source = trust_source(signer.jwk("sensitive-kid"), signer.algorithm());
    let snapshot = TrustSnapshot::from_json(
        &source,
        &SignatureAlgorithmRegistry::production().expect("registry"),
    )
    .expect("snapshot");
    let output = format!("{snapshot:?}");
    assert!(!output.contains("sensitive-kid"));
    assert!(!output.contains(&public_key));
    assert!(!output.contains(&encode(snapshot.source_digest())));
}

#[derive(Debug)]
struct TestAlgorithm;

impl SignatureAlgorithm for TestAlgorithm {
    fn name(&self) -> &'static str {
        "Test1"
    }

    fn parse_jwk(
        &self,
        value: &Map<String, Value>,
    ) -> Result<Arc<dyn VerificationKey>, TokenError> {
        if value.get("kty").and_then(Value::as_str) != Some("TEST") {
            return Err(TokenError::new(
                TokenErrorKind::Configuration,
                "test key type is invalid",
            ));
        }
        Ok(Arc::new(TestKey))
    }
}

#[derive(Debug)]
struct TestKey;

impl VerificationKey for TestKey {
    fn verify(&self, message: &[u8], signature: &[u8]) -> bool {
        blake3::hash(message).as_bytes() == signature
    }
}

#[test]
fn algorithm_registry_can_be_extended_without_changing_claims_or_trust_code() {
    let mut registry = SignatureAlgorithmRegistry::new();
    registry
        .register(Arc::new(TestAlgorithm))
        .expect("register test algorithm");
    let source = trust_source(
        json!({"alg": "Test1", "kid": "current-key", "kty": "TEST"}),
        "Test1",
    );
    let snapshot = TrustSnapshot::from_json(&source, &registry).expect("custom snapshot");
    let header = encode(br#"{"alg":"Test1","kid":"current-key","typ":"at+jwt"}"#);
    let payload = encode(&serde_json::to_vec(&base_claims()).expect("claims"));
    let input = format!("{header}.{payload}");
    let compact = format!(
        "{input}.{}",
        encode(blake3::hash(input.as_bytes()).as_bytes())
    );
    snapshot
        .verify_at(&compact, NOW)
        .expect("verify custom algorithm");
}

#[test]
fn rsa_private_components_are_never_passed_to_the_verifier() {
    let signer = TestSigner::rsa();
    let source = trust_source(signer.jwk("current-key"), signer.algorithm());
    let serialized = String::from_utf8(source).expect("UTF-8 trust source");
    assert!(!serialized.contains("\"d\""));
    assert!(!serialized.contains("\"p\""));
}
