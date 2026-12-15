//! Authenticated bounded transport for the unique durable Hook trust transition.

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;

use super::{ApiError, AppState, SecurityPolicyManage, idempotency_key};
use crate::model::{HookTrustTransitionRequest, ManagedWriteResponse};

pub(super) async fn rotate(
    State(state): State<AppState>,
    authorization: SecurityPolicyManage,
    headers: HeaderMap,
    Json(request): Json<HookTrustTransitionRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let idempotency_key = idempotency_key(&headers)?;
    let principal = authorization.object_policy_principal()?;
    Ok(Json(state.db.rotate_hook_trust(
        &principal,
        idempotency_key,
        &request,
    )?))
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};

    use axum::body::{Body, Bytes, to_bytes};
    use axum::http::{Request, StatusCode};
    use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
    use cognivium_hook_ir::{
        HOOK_TRUST_STAGES, HookTrustSnapshotV2, TrustHead, TrustLineage, TrustTransitionDocument,
        TrustedKey, TrustedKeys, hook_catalog_digest,
    };
    use futures_core::Stream;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use tower::ServiceExt;

    use super::*;
    use crate::api::{Action, ApiKeys, RequestSecurityContext, router};
    use crate::engine::{DatabaseConfig, ObjectPolicyPrincipal, ObjectPolicyRequestScope};
    use crate::model::{HookTrustTransitionChange, ObjectPolicyPublishRequest};

    struct Fixture {
        _root: tempfile::TempDir,
        database: Arc<crate::engine::Database>,
        router: axum::Router,
        transition: HookTrustTransitionRequest,
        catalog_drift: HookTrustTransitionRequest,
    }

    struct UnreadBody;

    impl Stream for UnreadBody {
        type Item = Result<Bytes, Infallible>;

        fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            panic!("authorization denial polled the request body")
        }
    }

    fn signed_transition(
        roots: &TrustedKeys,
        old: &Ed25519KeyPair,
        next: &Ed25519KeyPair,
        catalog_digest: [u8; 32],
    ) -> (HookTrustTransitionRequest, TrustHead) {
        let document = TrustTransitionDocument {
            format: "cognivium.hook-trust-transition.v1".into(),
            tenant: "tenant-a".into(),
            generation: 1,
            expected_previous_generation: 0,
            expected_previous_digest: None,
            previous_key_id: "key-old".into(),
            next_key_id: "key-next".into(),
            next_public_key_digest: roots.public_key_digest("tenant-a", "key-next").unwrap(),
            catalog_digest,
        };
        let exact = serde_json::to_string(&document).unwrap();
        let mut signed = b"cognivium-hook-trust-transition-v1\0".to_vec();
        signed.extend_from_slice(exact.as_bytes());
        let previous_signature = old.sign(&signed);
        let next_signature = next.sign(&signed);
        let next_head = roots
            .verify_trust_transition(
                exact.as_bytes(),
                previous_signature.as_ref(),
                next_signature.as_ref(),
                "tenant-a",
                &TrustHead::genesis("key-old"),
                catalog_digest,
            )
            .unwrap()
            .next_head();
        (
            HookTrustTransitionRequest {
                change: HookTrustTransitionChange {
                    document: exact,
                    previous_signature_base64: STANDARD_NO_PAD.encode(previous_signature.as_ref()),
                    next_signature_base64: STANDARD_NO_PAD.encode(next_signature.as_ref()),
                },
                deadline_ms: 30_000,
            },
            next_head,
        )
    }

    fn fixture() -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let old = Ed25519KeyPair::from_seed_unchecked(&[117; 32]).unwrap();
        let next = Ed25519KeyPair::from_seed_unchecked(&[118; 32]).unwrap();
        let roots = TrustedKeys::from_operator_roots([
            TrustedKey {
                tenant: "tenant-a".into(),
                key_id: "key-old".into(),
                public_key: old.public_key().as_ref().try_into().unwrap(),
            },
            TrustedKey {
                tenant: "tenant-a".into(),
                key_id: "key-next".into(),
                public_key: next.public_key().as_ref().try_into().unwrap(),
            },
        ])
        .unwrap();
        let catalog_digest =
            hook_catalog_digest("tenant-a", HOOK_TRUST_STAGES.map(|_| None)).unwrap();
        let (transition, next_head) = signed_transition(&roots, &old, &next, catalog_digest);
        let (catalog_drift, _) = signed_transition(&roots, &old, &next, [3; 32]);
        let lineage = TrustLineage::new(
            "tenant-a",
            "key-old",
            vec![TrustHead::genesis("key-old"), next_head],
            &roots,
        )
        .unwrap();
        let mut config = DatabaseConfig::new(root.path());
        config.hook_trust_snapshot = Some(HookTrustSnapshotV2::new(roots, [lineage]).unwrap());
        let database = Arc::new(crate::engine::Database::open(config).unwrap());

        let keys = ApiKeys::parse(concat!(
            "admin-key=tenant-a|subject=admin-a|allow=security.policy.manage|policy_generation=7,",
            "denied-key=tenant-a|subject=viewer-a|allow=metrics.read|policy_generation=7"
        ))
        .unwrap();
        let context =
            RequestSecurityContext::for_action(Action::SecurityPolicyManage, None, None).unwrap();
        let authorized = keys
            .authorizer()
            .authorize(b"admin-key", &context, crate::engine::now_millis() as u64)
            .unwrap();
        let bootstrap = ObjectPolicyPrincipal::bootstrap(
            authorized.tenant(),
            authorized.subject(),
            authorized.policy_generation(),
            *authorized.context_digest(),
            ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
        )
        .unwrap();
        let document = serde_json::json!({
            "format":"cognivium.object-policy.v1",
            "tenant":"tenant-a",
            "generation":1,
            "rules":[{
                "id":"hook-trust-manage",
                "effect":"allow",
                "actions":["security.policy.manage"],
                "selector":{"subjects":["admin-a"],"kinds":["security_policy"]},
                "fields":{"all":true,"names":[]}
            }]
        })
        .to_string();
        database
            .publish_object_policy(
                &bootstrap,
                "bootstrap-hook-trust-policy",
                &ObjectPolicyPublishRequest {
                    document,
                    expected_generation: None,
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
        let router = router(database.clone(), keys, 128 * 1024);
        Fixture {
            _root: root,
            database,
            router,
            transition,
            catalog_drift,
        }
    }

    fn request(credential: &str, idempotency_key: &str, body: Body) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("/v1/security/hook-trust/rotate")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {credential}"))
            .header("idempotency-key", idempotency_key)
            .body(body)
            .unwrap()
    }

    #[tokio::test]
    async fn forbidden_hook_trust_rotation_rejects_before_body_poll() {
        let fixture = fixture();
        let before = fixture.database.metrics().unwrap().commit_seq;
        let response = fixture
            .router
            .oneshot(request(
                "denied-key",
                "forbidden-hook-trust",
                Body::from_stream(UnreadBody),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(fixture.database.metrics().unwrap().commit_seq, before);
    }

    #[tokio::test]
    async fn authenticated_rotation_is_unique_idempotent_and_fail_closed() {
        let fixture = fixture();
        let before = fixture.database.metrics().unwrap().commit_seq;
        let mut bad_signature = fixture.transition.clone();
        bad_signature.change.next_signature_base64 = STANDARD_NO_PAD.encode([0_u8; 64]);
        let response = fixture
            .router
            .clone()
            .oneshot(request(
                "admin-key",
                "bad-hook-trust-signature",
                Body::from(serde_json::to_vec(&bad_signature).unwrap()),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(fixture.database.metrics().unwrap().commit_seq, before);

        let response = fixture
            .router
            .clone()
            .oneshot(request(
                "admin-key",
                "drifted-hook-trust-catalog",
                Body::from(serde_json::to_vec(&fixture.catalog_drift).unwrap()),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(fixture.database.metrics().unwrap().commit_seq, before);

        let body = serde_json::to_vec(&fixture.transition).unwrap();
        let committed = fixture
            .router
            .clone()
            .oneshot(request(
                "admin-key",
                "rotate-hook-trust",
                Body::from(body.clone()),
            ))
            .await
            .unwrap();
        assert_eq!(committed.status(), StatusCode::OK);
        let committed: serde_json::Value =
            serde_json::from_slice(&to_bytes(committed.into_body(), 128 * 1024).await.unwrap())
                .unwrap();
        let sequence = committed["commit_seq"].as_u64().unwrap();
        assert_eq!(sequence, before + 1);
        assert_eq!(
            fixture
                .database
                .test_integration_record(sequence)
                .unwrap()
                .format_version,
            14
        );

        let replay = fixture
            .router
            .oneshot(request("admin-key", "rotate-hook-trust", Body::from(body)))
            .await
            .unwrap();
        assert_eq!(replay.status(), StatusCode::OK);
        let replay: serde_json::Value =
            serde_json::from_slice(&to_bytes(replay.into_body(), 128 * 1024).await.unwrap())
                .unwrap();
        assert_eq!(replay["commit_seq"], sequence);
        assert_eq!(replay["idempotent_replay"], true);
        assert_eq!(fixture.database.metrics().unwrap().commit_seq, sequence);
    }
}
