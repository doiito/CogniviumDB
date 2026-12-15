use super::*;
use crate::{
    engine::ObjectPolicyPrincipal,
    model::{HookRuleChange, HookRulePublishRequest},
};
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, Rule, RuleStamp, Stage, TrustedKey, TrustedKeys,
};
use ring::{
    digest,
    signature::{Ed25519KeyPair, KeyPair},
};
use tower::ServiceExt;

fn signed_rule(
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    subject: &str,
) -> (HookRulePublishRequest, RuleStamp) {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-http".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::ResourceWrite,
        expires_at_unix_ms: u64::try_from(crate::engine::now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses: vec![Clause {
            field: Field::Subject,
            equals: subject.into(),
        }],
        action: Action::Reject,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    let signature_base64 = STANDARD_NO_PAD.encode(key.sign(&signed).as_ref());
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    (
        HookRulePublishRequest {
            change: HookRuleChange {
                document,
                signature_base64,
                key_id: "key-http".into(),
                stage: Stage::ResourceWrite,
            },
            deadline_ms: 30_000,
        },
        RuleStamp {
            generation,
            digest: hash,
        },
    )
}

pub(super) fn app(f: &Fixture) -> axum::Router {
    let writer = ApiKeys::parse(
        "hook-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    ).unwrap();
    router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    )
}

pub(super) fn create(id: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("authorization", "Bearer hook-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", format!("hook-{id}"))
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(
            serde_json::json!({
                "id":id,
                "payload":{"kind":"resource","iri":format!("urn:hook:{id}"),"scope":"test"}
            })
            .to_string(),
        ))
        .unwrap()
}

pub(super) fn update(id: &str, expected_version: u64) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("authorization", "Bearer hook-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", format!("hook-update-{id}-{expected_version}"))
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(serde_json::json!({
            "id":id,
            "expected_version":expected_version,
            "payload":{"kind":"resource","iri":format!("urn:hook:{id}:v{}", expected_version + 1),"scope":"test"}
        }).to_string()))
        .unwrap()
}

pub(super) fn delete(id: &str, expected_version: u64) -> Request<Body> {
    Request::builder()
        .method("DELETE")
        .uri(format!("/v1/resources/{id}"))
        .header("authorization", "Bearer hook-writer")
        .header("content-type", "application/json")
        .header(
            "idempotency-key",
            format!("hook-delete-{id}-{expected_version}"),
        )
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(
            serde_json::json!({
                "expected_version":expected_version,
                "reason":"hook-gate-test"
            })
            .to_string(),
        ))
        .unwrap()
}

#[tokio::test]
async fn authenticated_http_resource_gate_binds_stamp_and_rejects_before_wal() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[71; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-http".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let configured_roots = roots.clone();
    let f = fixture_with_config(move |config| config.hook_trust_roots = configured_roots);
    creation::activate_creation_policy(&f);
    let admin = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [37; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    let (allow, first_stamp) = signed_rule(&key, 1, None, "blocked");
    f.db.publish_hook_rule(&admin, "http-hook-1", &allow)
        .unwrap();
    let response = app(&f).oneshot(create("hook-allowed")).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let bytes = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
    let receipt: ManagedWriteResponse = serde_json::from_slice(&bytes).unwrap();
    let durable = f.db.test_integration_record(receipt.commit_seq).unwrap();
    assert_eq!(durable.hook_stamp, Some(first_stamp));
    let response = app(&f).oneshot(update("hook-allowed", 1)).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let bytes = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
    let updated: ManagedWriteResponse = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(updated.version, 2);
    let durable = f.db.test_integration_record(updated.commit_seq).unwrap();
    assert_eq!(durable.format_version, 2);
    assert_eq!(durable.hook_stamp, Some(first_stamp));
    assert_eq!(
        app(&f)
            .oneshot(create("hook-deleted"))
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );
    let response = app(&f).oneshot(delete("hook-deleted", 1)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
    let deleted: ManagedWriteResponse = serde_json::from_slice(&bytes).unwrap();
    let durable = f.db.test_integration_record(deleted.commit_seq).unwrap();
    assert_eq!(durable.format_version, 2);
    assert_eq!(durable.hook_stamp, Some(first_stamp));
    let (reject, _) = signed_rule(&key, 2, Some(first_stamp), "creator");
    f.db.publish_hook_rule(&admin, "http-hook-2", &reject)
        .unwrap();
    let before = f.db.metrics().unwrap().commit_seq;
    let audit_count = f.db.audit("tenant-a", 0, 100).unwrap().len();
    let outbox_count = f.db.outbox("tenant-a", 0, 100).unwrap().len();
    let response = app(&f).oneshot(create("hook-rejected")).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = app(&f).oneshot(update("hook-allowed", 2)).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = app(&f).oneshot(delete("hook-allowed", 2)).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
    assert_eq!(f.db.audit("tenant-a", 0, 100).unwrap().len(), audit_count);
    assert_eq!(f.db.outbox("tenant-a", 0, 100).unwrap().len(), outbox_count);
    assert!(matches!(
        f.db.resource("tenant-a", "hook-rejected", None),
        Err(crate::Error::NotFound)
    ));
    f.db.verify().unwrap();
    let backup = f.root.path().join("hook-backup");
    f.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(recovered.verify().unwrap().commit_seq, before);
    assert_eq!(
        recovered
            .resource("tenant-a", "hook-allowed", None)
            .unwrap()
            .version,
        2
    );
    assert!(matches!(
        recovered.upsert_resource(
            "tenant-a",
            "backup-native-denied",
            &serde_json::from_value(serde_json::json!({
                "id":"backup-native-denied",
                "payload":{"kind":"resource","iri":"urn:hook:backup","scope":"test"}
            }))
            .unwrap(),
        ),
        Err(crate::Error::Forbidden)
    ));
}
