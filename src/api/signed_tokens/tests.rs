use std::collections::BTreeSet;
use std::sync::{Condvar, MutexGuard};
use std::thread;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use cognivium_auth_token::{
    SignatureAlgorithm, SignatureAlgorithmRegistry, TokenError, VerificationKey,
};
use serde_json::{Map, Value, json};

use super::*;

const NOW_MS: u64 = 1_000_000;

#[derive(Debug)]
struct DigestAlgorithm;

impl SignatureAlgorithm for DigestAlgorithm {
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
                "test JWK type is invalid",
            ));
        }
        Ok(Arc::new(DigestKey))
    }
}

#[derive(Debug)]
struct DigestKey;

impl VerificationKey for DigestKey {
    fn verify(&self, message: &[u8], signature: &[u8]) -> bool {
        blake3::hash(message).as_bytes() == signature
    }
}

fn registry() -> SignatureAlgorithmRegistry {
    let mut registry = SignatureAlgorithmRegistry::new();
    registry
        .register(Arc::new(DigestAlgorithm))
        .expect("register digest algorithm");
    registry
}

fn trust_source(generation: u64, capabilities: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "format": "cognivium.authorization-trust.v1",
        "policy_generation": generation,
        "issuers": [{
            "issuer": "https://issuer.example/auth",
            "audiences": ["cogniviumdb"],
            "algorithms": ["Test1"],
            "maximum_lifetime_seconds": 300,
            "clock_skew_seconds": 0,
            "capability_ceiling": capabilities,
            "workspace_required": true,
            "purpose_required": true,
            "minimum_issued_at": 800,
            "jwks": {"keys": [{
                "alg": "Test1", "kid": "current-key", "kty": "TEST"
            }]}
        }]
    }))
    .expect("serialize trust source")
}

fn snapshot(generation: u64) -> TrustSnapshot {
    TrustSnapshot::from_json(
        &trust_source(generation, json!(["query.execute", "memory.read"])),
        &registry(),
    )
    .expect("parse trust snapshot")
}

fn claims(resources: Value) -> Value {
    json!({
        "iss": "https://issuer.example/auth",
        "sub": "agent-7",
        "aud": "cogniviumdb",
        "iat": 900,
        "nbf": 900,
        "exp": 1100,
        "jti": "token-1",
        "cognivium": {
            "tenant": "tenant-a",
            "capabilities": ["query.execute", "memory.read"],
            "resources": resources,
            "workspaces": ["workspace-a"],
            "purposes": ["agent-retrieval"]
        }
    })
}

fn token_with_claims(claims: &Value) -> String {
    let header = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&json!({"alg": "Test1", "kid": "current-key", "typ": "at+jwt"}))
            .expect("header"),
    );
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).expect("claims"));
    let input = format!("{header}.{payload}");
    format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(blake3::hash(input.as_bytes()).as_bytes())
    )
}

fn token() -> String {
    token_with_claims(&claims(json!(["query", "memory"])))
}

fn context(action: Action) -> RequestSecurityContext {
    RequestSecurityContext {
        action,
        purpose: Some("agent-retrieval".to_owned()),
        workspace: Some("workspace-a".to_owned()),
        resource_domain: action.resource_domain(),
    }
}

fn options(cache_entries: usize) -> SignedTokenOptions {
    SignedTokenOptions {
        cache_entries,
        cache_shards: if cache_entries == 0 { 1 } else { 4 },
        maximum_concurrent_verifications: 1,
    }
}

#[test]
fn successful_verification_is_cached_but_time_is_rechecked() {
    let provider = SignedTokenProvider::new(snapshot(7), options(16)).expect("provider");
    let compact = token();
    let first = provider
        .authorize(compact.as_bytes(), &context(Action::QueryExecute), NOW_MS)
        .expect("first authorization");
    let second = provider
        .authorize(compact.as_bytes(), &context(Action::QueryExecute), NOW_MS)
        .expect("cached authorization");
    assert_eq!(first.context_digest(), second.context_digest());
    assert_eq!(first.policy_generation(), 7);
    assert!(first.permits(Action::MemoryRead));
    assert_eq!(provider.metrics().signature_verifications, 1);
    assert_eq!(provider.metrics().signature_cache_hits, 1);

    assert_eq!(
        provider
            .authorize(
                compact.as_bytes(),
                &context(Action::QueryExecute),
                1_100_000
            )
            .expect_err("cached token must expire")
            .reason,
        DenialReason::Expired
    );
    assert_eq!(provider.metrics().signature_verifications, 1);
}

#[test]
fn failed_signatures_and_unknown_vocabulary_are_never_cached() {
    let provider = SignedTokenProvider::new(snapshot(7), options(16)).expect("provider");
    let valid = token();
    let (input, _) = valid.rsplit_once('.').expect("signature");
    let invalid = format!("{input}.{}", URL_SAFE_NO_PAD.encode([0_u8; 32]));
    for _ in 0..2 {
        assert_eq!(
            provider
                .authorize(invalid.as_bytes(), &context(Action::QueryExecute), NOW_MS)
                .expect_err("invalid signature")
                .reason,
            DenialReason::InvalidCredential
        );
    }
    assert_eq!(provider.metrics().signature_verifications, 2);
    assert_eq!(provider.metrics().signature_cache_hits, 0);

    let unknown_resource = token_with_claims(&claims(json!(["query", "unknown-domain"])));
    for _ in 0..2 {
        assert_eq!(
            provider
                .authorize(
                    unknown_resource.as_bytes(),
                    &context(Action::QueryExecute),
                    NOW_MS,
                )
                .expect_err("unknown resource vocabulary")
                .reason,
            DenialReason::ConstraintDenied
        );
    }
    assert_eq!(provider.metrics().signature_verifications, 4);
    assert_eq!(provider.metrics().signature_cache_hits, 0);
}

#[test]
fn cache_and_no_cache_produce_identical_principals_and_denials() {
    let cached = SignedTokenProvider::new(snapshot(7), options(16)).expect("cached provider");
    let oracle = SignedTokenProvider::new(snapshot(7), options(0)).expect("oracle provider");
    let compact = token();
    for request in [
        context(Action::QueryExecute),
        context(Action::MemoryRead),
        RequestSecurityContext {
            action: Action::QueryExecute,
            purpose: Some("wrong".to_owned()),
            workspace: Some("workspace-a".to_owned()),
            resource_domain: Action::QueryExecute.resource_domain(),
        },
    ] {
        let left = cached.authorize(compact.as_bytes(), &request, NOW_MS);
        let right = oracle.authorize(compact.as_bytes(), &request, NOW_MS);
        match (left, right) {
            (Ok(left), Ok(right)) => {
                assert_eq!(left.tenant(), right.tenant());
                assert_eq!(left.subject(), right.subject());
                assert_eq!(left.context_digest(), right.context_digest());
            }
            (Err(left), Err(right)) => assert_eq!(left, right),
            result => panic!("cache changed authorization result: {result:?}"),
        }
    }
}

#[test]
fn provider_rejects_unknown_ceiling_and_invalid_resource_binding() {
    let invalid_snapshot =
        TrustSnapshot::from_json(&trust_source(7, json!(["unknown.root"])), &registry())
            .expect("core accepts dependency-neutral vocabulary");
    assert!(SignedTokenProvider::new(invalid_snapshot, options(16)).is_err());

    let provider = SignedTokenProvider::new(snapshot(7), options(16)).expect("provider");
    let denial = provider
        .authorize(token().as_bytes(), &context(Action::KnowledgeRead), NOW_MS)
        .expect_err("token does not grant knowledge read");
    assert_eq!(denial.reason, DenialReason::CapabilityDenied);
    let mut mismatched = context(Action::MemoryRead);
    mismatched.resource_domain = "query";
    assert_eq!(
        provider
            .authorize(token().as_bytes(), &mismatched, NOW_MS)
            .unwrap_err()
            .reason,
        DenialReason::ConstraintDenied
    );
}

#[test]
fn security_context_digest_binds_request_and_excludes_token_id() {
    let provider = SignedTokenProvider::new(snapshot(7), options(16)).expect("provider");
    let compact = token();
    let query = provider
        .authorize(compact.as_bytes(), &context(Action::QueryExecute), NOW_MS)
        .expect("query");
    let memory = provider
        .authorize(compact.as_bytes(), &context(Action::MemoryRead), NOW_MS)
        .expect("memory");
    assert_ne!(query.context_digest(), memory.context_digest());

    let mut same_semantics = claims(json!(["query", "memory"]));
    same_semantics["jti"] = json!("different-token-id");
    let equivalent = provider
        .authorize(
            token_with_claims(&same_semantics).as_bytes(),
            &context(Action::QueryExecute),
            NOW_MS,
        )
        .expect("same security semantics");
    assert_eq!(query.context_digest(), equivalent.context_digest());
}

#[test]
fn shared_work_metrics_remain_monotonic_across_provider_generations() {
    use super::super::ReloadableAuthorizer;
    let sink = Arc::new(SignedTokenMetricSink::default());
    let first = Arc::new(
        SignedTokenProvider::with_metric_sink(snapshot(7), options(0), sink.clone())
            .expect("first provider"),
    );
    let controller = ReloadableAuthorizer::new(first.clone()).unwrap();
    controller
        .authorize(token().as_bytes(), &context(Action::QueryExecute), NOW_MS)
        .expect("first provider");
    controller
        .activate(
            SignedTokenProvider::with_metric_sink(snapshot(8), options(0), sink)
                .expect("second provider")
                .authorizer(),
        )
        .unwrap();
    controller
        .authorize(token().as_bytes(), &context(Action::QueryExecute), NOW_MS)
        .expect("second generation");
    // An old in-flight lease increments the same sink after publication.
    first
        .authorize(token().as_bytes(), &context(Action::QueryExecute), NOW_MS)
        .unwrap();
    assert_eq!(controller.metrics().signature_verifications, 3);
}

#[test]
fn poisoned_cache_fails_closed() {
    let provider = Arc::new(
        SignedTokenProvider::new(snapshot(7), options(16)).expect("signed token provider"),
    );
    let compact = token();
    let digest = *blake3::hash(compact.as_bytes()).as_bytes();
    let (shard, _) = provider.cache.position(&digest).expect("cache position");
    let poison = provider.clone();
    let _ = thread::spawn(move || {
        let _guard = poison.cache.shards[shard].slots.lock().expect("cache lock");
        panic!("poison test cache shard");
    })
    .join();
    assert_eq!(
        provider
            .authorize(compact.as_bytes(), &context(Action::QueryExecute), NOW_MS)
            .expect_err("poisoned cache must fail closed")
            .reason,
        DenialReason::ProviderUnavailable
    );
}

#[derive(Debug)]
struct BlockingAlgorithm {
    state: Arc<BlockingState>,
}

impl SignatureAlgorithm for BlockingAlgorithm {
    fn name(&self) -> &'static str {
        "Test1"
    }

    fn parse_jwk(
        &self,
        _value: &Map<String, Value>,
    ) -> Result<Arc<dyn VerificationKey>, TokenError> {
        Ok(Arc::new(BlockingKey {
            state: self.state.clone(),
        }))
    }
}

#[derive(Debug)]
struct BlockingKey {
    state: Arc<BlockingState>,
}

impl VerificationKey for BlockingKey {
    fn verify(&self, _message: &[u8], _signature: &[u8]) -> bool {
        let mut state = self.state.value.lock().expect("blocking state");
        state.entered = true;
        self.state.changed.notify_all();
        while !state.release {
            state = self.state.changed.wait(state).expect("blocking wait");
        }
        true
    }
}

#[derive(Debug, Default)]
struct BlockingState {
    value: Mutex<BlockingValue>,
    changed: Condvar,
}

#[derive(Debug, Default)]
struct BlockingValue {
    entered: bool,
    release: bool,
}

impl BlockingState {
    fn wait_until_entered(&self) -> MutexGuard<'_, BlockingValue> {
        let mut value = self.value.lock().expect("blocking state");
        while !value.entered {
            value = self.changed.wait(value).expect("blocking wait");
        }
        value
    }
}

#[test]
fn exhausted_verification_permit_rejects_without_queueing() {
    let state = Arc::new(BlockingState::default());
    let mut algorithms = SignatureAlgorithmRegistry::new();
    algorithms
        .register(Arc::new(BlockingAlgorithm {
            state: state.clone(),
        }))
        .expect("blocking algorithm");
    let snapshot = TrustSnapshot::from_json(
        &trust_source(7, json!(["query.execute", "memory.read"])),
        &algorithms,
    )
    .expect("blocking snapshot");
    let provider =
        Arc::new(SignedTokenProvider::new(snapshot, options(0)).expect("blocking provider"));
    let compact = token();
    let worker_provider = provider.clone();
    let worker_token = compact.clone();
    let worker = thread::spawn(move || {
        worker_provider.authorize(
            worker_token.as_bytes(),
            &context(Action::QueryExecute),
            NOW_MS,
        )
    });

    let mut blocking = state.wait_until_entered();
    assert_eq!(
        provider
            .authorize(compact.as_bytes(), &context(Action::QueryExecute), NOW_MS)
            .expect_err("second verification cannot queue")
            .reason,
        DenialReason::ProviderUnavailable
    );
    blocking.release = true;
    state.changed.notify_all();
    drop(blocking);
    worker
        .join()
        .expect("verification worker")
        .expect("first verification succeeds");
    assert_eq!(provider.metrics().signature_verification_overloads, 1);
    assert_eq!(provider.metrics().signature_verifications, 1);
}

#[test]
fn cache_geometry_and_concurrency_are_strictly_bounded() {
    for invalid_options in [
        SignedTokenOptions {
            cache_entries: 15,
            ..options(16)
        },
        SignedTokenOptions {
            cache_entries: 16,
            cache_shards: 3,
            maximum_concurrent_verifications: 1,
        },
        SignedTokenOptions {
            maximum_concurrent_verifications: 0,
            ..options(16)
        },
        SignedTokenOptions {
            cache_entries: 0,
            cache_shards: 2,
            maximum_concurrent_verifications: 1,
        },
    ] {
        assert!(SignedTokenProvider::new(snapshot(7), invalid_options).is_err());
    }
    let resources = Action::ALL
        .into_iter()
        .map(Action::resource_domain)
        .collect::<BTreeSet<_>>();
    assert!(resources.contains("query"));
}

#[test]
fn cache_population_is_fixed_and_hits_do_not_consume_verification_permits() {
    let provider = SignedTokenProvider::new(snapshot(7), options(16)).unwrap();
    let compact = token();
    provider
        .authorize(compact.as_bytes(), &context(Action::QueryExecute), NOW_MS)
        .unwrap();
    let permit = provider.try_acquire_verification_permit().unwrap();
    provider
        .authorize(compact.as_bytes(), &context(Action::QueryExecute), NOW_MS)
        .unwrap();
    assert_eq!(
        provider
            .authorize(
                b"malformed.token.data",
                &context(Action::QueryExecute),
                NOW_MS
            )
            .unwrap_err()
            .reason,
        DenialReason::ProviderUnavailable
    );
    drop(permit);
    for id in 0..256 {
        let mut value = claims(json!(["query", "memory"]));
        value["jti"] = json!(format!("token-{id}"));
        provider
            .authorize(
                token_with_claims(&value).as_bytes(),
                &context(Action::QueryExecute),
                NOW_MS,
            )
            .unwrap();
    }
    let populated: usize = provider
        .cache
        .shards
        .iter()
        .map(|shard| {
            shard
                .slots
                .lock()
                .unwrap()
                .iter()
                .filter(|slot| slot.is_some())
                .count()
        })
        .sum();
    assert!(populated <= 16);
    let before = provider.metrics().signature_verifications;
    for invalid in [vec![b'x'; 16_385], vec![b'\n'; 16], vec![0xff; 16]] {
        assert_eq!(
            provider
                .authorize(&invalid, &context(Action::QueryExecute), NOW_MS)
                .unwrap_err()
                .reason,
            DenialReason::InvalidCredential
        );
    }
    assert_eq!(provider.metrics().signature_verifications, before);
}

#[test]
fn production_eddsa_registry_reaches_api_principal_and_cache() {
    use ring::signature::KeyPair;
    let key = ring::signature::Ed25519KeyPair::from_seed_unchecked(&[37; 32]).unwrap();
    let mut source: Value =
        serde_json::from_slice(&trust_source(7, json!(["query.execute", "memory.read"]))).unwrap();
    source["issuers"][0]["algorithms"] = json!(["EdDSA"]);
    source["issuers"][0]["jwks"]["keys"] = json!([{
        "alg":"EdDSA", "kid":"current-key", "kty":"OKP", "crv":"Ed25519",
        "x":URL_SAFE_NO_PAD.encode(key.public_key().as_ref())
    }]);
    let snapshot = TrustSnapshot::from_json(
        &serde_json::to_vec(&source).unwrap(),
        &SignatureAlgorithmRegistry::production().unwrap(),
    )
    .unwrap();
    let provider = SignedTokenProvider::new(snapshot, options(16)).unwrap();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA","kid":"current-key","typ":"at+jwt"}"#);
    let payload =
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims(json!(["query", "memory"]))).unwrap());
    let input = format!("{header}.{payload}");
    let compact = format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(key.sign(input.as_bytes()).as_ref())
    );
    for _ in 0..2 {
        let principal = provider
            .authorize(compact.as_bytes(), &context(Action::QueryExecute), NOW_MS)
            .unwrap();
        assert_eq!(principal.tenant(), "tenant-a");
        assert_eq!(principal.subject(), "agent-7");
    }
    assert_eq!(provider.metrics().signature_verifications, 1);
    assert_eq!(provider.metrics().signature_cache_hits, 1);
    let debug = format!("{provider:?}");
    assert!(!debug.contains(&compact));
    assert!(!debug.contains("workspace-a"));
}
