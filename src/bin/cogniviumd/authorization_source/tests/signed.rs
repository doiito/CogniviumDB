use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use cogniviumdb::api::DenialReason;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};

use super::*;

const NOW_MS: u64 = 1_000_000;

fn key(seed: u8) -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap()
}

fn trust(generation: u64, keys: &[u8]) -> String {
    let keys: Vec<Value> = keys.iter().map(|seed| json!({
        "alg":"EdDSA", "kid":format!("key-{seed}"), "kty":"OKP", "crv":"Ed25519",
        "x":URL_SAFE_NO_PAD.encode(key(*seed).public_key().as_ref()), "use":"sig", "key_ops":["verify"]
    })).collect();
    serde_json::to_string_pretty(&json!({
        "format":"cognivium.authorization-trust.v1", "policy_generation":generation,
        "issuers":[{
            "issuer":"https://issuer.example/auth", "audiences":["cogniviumdb"],
            "algorithms":["EdDSA"], "maximum_lifetime_seconds":300, "clock_skew_seconds":0,
            "capability_ceiling":["knowledge.read"], "workspace_required":false, "purpose_required":false,
            "jwks":{"keys":keys}
        }]
    })).unwrap()
}

fn token(seed: u8) -> String {
    token_at(seed, 900)
}

fn token_at(seed: u8, issued_at: u64) -> String {
    let header = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&json!({"alg":"EdDSA","kid":format!("key-{seed}"),"typ":"at+jwt"}))
            .unwrap(),
    );
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json!({
        "iss":"https://issuer.example/auth", "aud":"cogniviumdb", "sub":"agent-a", "jti":format!("test-{seed}"),
        "iat":issued_at, "exp":issued_at+200, "cognivium":{"tenant":"tenant-a","capabilities":["knowledge.read"],"resources":["knowledge"]}
    })).unwrap());
    let input = format!("{header}.{payload}");
    format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(key(seed).sign(input.as_bytes()).as_ref())
    )
}

fn publish(path: &std::path::Path, text: &str) {
    let replacement = path.with_extension("next");
    write_private(&replacement, text);
    fs::rename(&replacement, path).unwrap();
}

async fn wait_for(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("bounded observation of the production polling task");
}

#[test]
fn signed_initial_source_loads_production_keys_and_refuses_incomplete_trust() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("trust.json");
    write_private(&path, &trust(7, &[1]));
    let prepared =
        PreparedAuthorization::prepare(None, None, Some(path.clone()), Duration::from_secs(1))
            .unwrap();
    assert!(prepared.reload_enabled());
    assert_eq!(prepared.legacy_owner_entries(), 0);
    assert_eq!(prepared.policy_generation(), 7);
    assert_eq!(
        prepared
            .authorizer()
            .authorize(token(1).as_bytes(), &context(), NOW_MS)
            .unwrap()
            .tenant(),
        "tenant-a"
    );
    for invalid in [
        "{}".to_owned(),
        trust(0, &[1]),
        trust(8, &[]),
        trust(8, &[1, 1]),
    ] {
        write_private(&path, &invalid);
        assert!(
            PreparedAuthorization::prepare(None, None, Some(path.clone()), Duration::from_secs(1))
                .is_err()
        );
    }
    let mut invalid: Value = serde_json::from_str(&trust(8, &[1])).unwrap();
    invalid["issuers"][0]["jwks"]["keys"][0]["d"] = json!("private-signing-key-rejected");
    write_private(&path, &invalid.to_string());
    let error =
        PreparedAuthorization::prepare(None, None, Some(path.clone()), Duration::from_secs(1))
            .err()
            .unwrap();
    assert!(!error.to_string().contains("private-signing-key-rejected"));
    write_private_bytes(&path, &vec![b' '; 1024 * 1024 + 1]);
    assert!(
        PreparedAuthorization::prepare(None, None, Some(path), Duration::from_secs(1)).is_err()
    );
}

#[tokio::test]
async fn production_polling_rotates_fails_closed_recovers_and_keeps_shared_metrics() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("trust.json");
    let first = trust(7, &[1]);
    write_private(&path, &first);
    let mut prepared =
        PreparedAuthorization::prepare(None, None, Some(path.clone()), Duration::from_millis(250))
            .unwrap();
    let authorizer = prepared.authorizer();
    let handle = prepared.spawn_reload().unwrap();
    assert!(prepared.spawn_reload().is_none());
    let old = token(1);
    let new = token(2);
    authorizer
        .authorize(old.as_bytes(), &context(), NOW_MS)
        .unwrap();
    authorizer
        .authorize(old.as_bytes(), &context(), NOW_MS)
        .unwrap();
    assert_eq!(authorizer.metrics().signature_verifications, 1);
    assert_eq!(authorizer.metrics().signature_cache_hits, 1);

    // Retain both keys during an explicit overlap, then delete the old key.
    publish(&path, &trust(8, &[1, 2]));
    wait_for(|| authorizer.policy_generation() == 8).await;
    authorizer
        .authorize(old.as_bytes(), &context(), NOW_MS)
        .unwrap();
    authorizer
        .authorize(new.as_bytes(), &context(), NOW_MS)
        .unwrap();
    let current = trust(9, &[2]);
    publish(&path, &current);
    wait_for(|| authorizer.policy_generation() == 9).await;
    assert_eq!(
        authorizer
            .authorize(old.as_bytes(), &context(), NOW_MS)
            .unwrap_err()
            .reason,
        DenialReason::InvalidCredential
    );
    authorizer
        .authorize(new.as_bytes(), &context(), NOW_MS)
        .unwrap();
    let work = authorizer.metrics().signature_verifications;
    assert!(work >= 5);

    // Same generation with different content is rejected, not partially merged.
    publish(&path, &trust(9, &[1]));
    wait_for(|| !authorizer.is_available()).await;
    assert_eq!(
        authorizer
            .authorize(new.as_bytes(), &context(), NOW_MS)
            .unwrap_err()
            .reason,
        DenialReason::ProviderUnavailable
    );
    publish(&path, &current);
    wait_for(|| authorizer.is_available()).await;
    assert_eq!(authorizer.policy_generation(), 9);
    assert_eq!(authorizer.metrics().signature_verifications, work);
    authorizer
        .authorize(new.as_bytes(), &context(), NOW_MS)
        .unwrap();
    assert!(authorizer.metrics().signature_cache_hits >= 2);

    publish(&path, "{malformed-private-marker}");
    wait_for(|| !authorizer.is_available()).await;
    publish(&path, &trust(10, &[2]));
    wait_for(|| authorizer.is_available() && authorizer.policy_generation() == 10).await;
    authorizer
        .authorize(new.as_bytes(), &context(), NOW_MS)
        .unwrap();
    assert!(authorizer.metrics().signature_verifications > work);
    let mut revoked: Value = serde_json::from_str(&trust(11, &[2])).unwrap();
    revoked["issuers"][0]["minimum_issued_at"] = json!(901);
    let revoked = revoked.to_string();
    publish(&path, &revoked);
    wait_for(|| authorizer.policy_generation() == 11).await;
    assert_eq!(
        authorizer
            .authorize(new.as_bytes(), &context(), NOW_MS)
            .unwrap_err()
            .reason,
        DenialReason::InvalidCredential
    );
    authorizer
        .authorize(token_at(2, 950).as_bytes(), &context(), NOW_MS)
        .unwrap();
    fs::remove_file(&path).unwrap();
    wait_for(|| !authorizer.is_available()).await;
    publish(&path, &revoked);
    wait_for(|| authorizer.is_available()).await;
    assert_eq!(authorizer.policy_generation(), 11);
    assert!(authorizer.metrics().configuration_reload_failures >= 3);
    handle.abort();
    assert!(handle.await.unwrap_err().is_cancelled());
}

#[test]
fn unchanged_metadata_skips_reads_and_same_bytes_skip_decode() {
    use crate::secret_file::PrivateTextSnapshot;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Default)]
    struct CountedCodec {
        reads: AtomicUsize,
        decodes: AtomicUsize,
    }
    impl AuthorizationCodec for CountedCodec {
        fn label(&self) -> &'static str {
            "counted source"
        }
        fn maximum_bytes(&self) -> u64 {
            1024
        }
        fn text_policy(&self) -> crate::authorization_codec::ConfigurationText {
            crate::authorization_codec::ConfigurationText::SingleRecord
        }
        fn decode(&self, text: &str) -> Result<PreparedProvider, Box<dyn std::error::Error>> {
            self.decodes.fetch_add(1, Ordering::Relaxed);
            StaticKeyCodec.decode(text)
        }
        fn read_private_source(
            &self,
            path: &std::path::Path,
        ) -> Result<PrivateTextSnapshot, Box<dyn std::error::Error>> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            Ok(read_private_configuration(
                path,
                self.label(),
                self.maximum_bytes(),
            )?)
        }
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("keys");
    write_private(&path, "test-key=tenant");
    let codec = Arc::new(CountedCodec::default());
    let initial = codec.read_private_source(&path).unwrap();
    let state = SourceState {
        path,
        identity: initial.identity,
        content_digest: *blake3::hash(initial.text.as_bytes()).as_bytes(),
        codec: codec.clone(),
    };
    assert!(matches!(
        poll_source(&state, false),
        Ok(PollResult::Unchanged)
    ));
    assert_eq!(codec.reads.load(Ordering::Relaxed), 1);
    assert!(matches!(
        poll_source(&state, true),
        Ok(PollResult::Equivalent { .. })
    ));
    assert_eq!(codec.reads.load(Ordering::Relaxed), 2);
    assert_eq!(codec.decodes.load(Ordering::Relaxed), 0);
}
