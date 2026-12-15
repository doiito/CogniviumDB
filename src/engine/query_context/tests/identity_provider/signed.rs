use super::*;
use crate::api::{SignedTokenOptions, SignedTokenProvider};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use cognivium_auth_token::{SignatureAlgorithmRegistry, TrustSnapshot};
use ring::signature::{Ed25519KeyPair, KeyPair};

#[test]
fn actual_eddsa_token_and_cache_are_revalidated_before_owned_data_access() {
    let f = fixture();
    let now_ms = u64::try_from(now_millis()).unwrap();
    let now_seconds = now_ms / 1_000;
    let expiry_seconds = now_seconds + 100;
    let signing = Ed25519KeyPair::from_seed_unchecked(&[71; 32]).unwrap();
    let trust = serde_json::json!({
        "format":"cognivium.authorization-trust.v1", "policy_generation":7,
        "issuers":[{"issuer":"https://identity.example", "audiences":["cogniviumdb"],
            "algorithms":["EdDSA"], "maximum_lifetime_seconds":300, "clock_skew_seconds":0,
            "capability_ceiling":["resource.read"], "workspace_required":true, "purpose_required":true,
            "minimum_issued_at":now_seconds - 200,
            "jwks":{"keys":[{"kty":"OKP", "crv":"Ed25519", "alg":"EdDSA", "kid":"reader",
                "x":URL_SAFE_NO_PAD.encode(signing.public_key().as_ref())}]}}]
    });
    let snapshot = TrustSnapshot::from_json(
        &serde_json::to_vec(&trust).unwrap(),
        &SignatureAlgorithmRegistry::production().unwrap(),
    )
    .unwrap();
    let actual =
        Arc::new(SignedTokenProvider::new(snapshot, SignedTokenOptions::default()).unwrap());
    let provider = Arc::new(ProviderClock {
        inner: actual.clone(),
        now: AtomicU64::new(now_ms),
    });
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA","kid":"reader","typ":"at+jwt"}"#);
    let claims = serde_json::json!({
        "iss":"https://identity.example", "sub":"reader", "aud":"cogniviumdb", "iat":now_seconds-100, "nbf":now_seconds-100, "exp":expiry_seconds, "jti":"read-token",
        "cognivium":{"tenant":"tenant-a", "capabilities":["resource.read"], "resources":["resource"], "workspaces":["space-a"], "purposes":["research"]}
    });
    let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
    let input = format!("{header}.{body}");
    let token = format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(signing.sign(input.as_bytes()).as_ref())
    );
    let options = options();
    let principal = authorize_data_query(
        &f.db,
        provider.clone(),
        token.as_bytes(),
        request(),
        options.deadline,
    )
    .unwrap();
    let mut context =
        f.db.security_query_context(principal, authority(), f.source.clone(), options)
            .unwrap();
    let result =
        f.db.resource_with_security_context(&mut context, &target("labeled"))
            .unwrap();
    assert_eq!(result.value(&f.db).unwrap().id, "labeled");
    let metrics = actual.metrics();
    assert_eq!(metrics.signature_verifications, 1);
    assert!(metrics.signature_cache_hits > 0);
    provider
        .now
        .store(expiry_seconds * 1_000, Ordering::Release);
    assert!(matches!(result.value(&f.db), Err(Error::Forbidden)));
    provider.now.store(now_ms, Ordering::Release);
    assert!(result.value(&f.db).is_err());
    let mut forged = token.into_bytes();
    let last = forged.len() - 3;
    forged[last] = if forged[last] == b'A' { b'B' } else { b'A' };
    assert!(authorize_data_query(&f.db, provider, &forged, request(), options.deadline).is_err());
}
