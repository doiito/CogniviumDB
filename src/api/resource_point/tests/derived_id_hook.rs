use super::*;
use crate::{
    engine::ObjectPolicyPrincipal,
    model::{HookRuleChange, HookRulePublishRequest, IntegrationOperation, ManagedWriteResponse},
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
    action: Action,
) -> (HookRulePublishRequest, RuleStamp) {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-derived-id".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::ResourceWrite,
        expires_at_unix_ms: u64::try_from(crate::engine::now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses: vec![Clause {
            field: Field::Subject,
            equals: "creator".into(),
        }],
        action,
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
                key_id: "key-derived-id".into(),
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

fn create_request(
    idempotency_key: &str,
    id: Option<&str>,
    payload: serde_json::Value,
) -> Request<Body> {
    let mut body = serde_json::json!({"payload": payload});
    if let Some(id) = id {
        body["id"] = serde_json::Value::String(id.into());
    }
    Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("authorization", "Bearer hook-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", idempotency_key)
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(body.to_string()))
        .unwrap()
}

fn expected_id(tenant: &str, payload: &ResourcePayload, prefix: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-hook-derived-resource-id-v1\0");
    for field in [tenant.as_bytes(), payload.type_name().as_bytes()] {
        hasher.update(&u64::try_from(field.len()).unwrap().to_le_bytes());
        hasher.update(field);
    }
    let fields: Vec<&[u8]> = match payload {
        ResourcePayload::Resource { iri, .. } => vec![iri.as_bytes()],
        ResourcePayload::Entity { canonical_id, .. } => vec![canonical_id.as_bytes()],
        ResourcePayload::Artifact { uri, .. } => vec![uri.as_bytes()],
        ResourcePayload::Chunk {
            artifact_id,
            locator,
            ..
        } => vec![artifact_id.as_bytes(), locator.as_bytes()],
    };
    for field in fields {
        hasher.update(&u64::try_from(field.len()).unwrap().to_le_bytes());
        hasher.update(field);
    }
    format!("{prefix}{}", hasher.finalize().to_hex())
}

async fn created(app: &axum::Router, request: Request<Body>) -> ManagedWriteResponse {
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap()
}

#[tokio::test]
async fn signed_resource_hook_derives_ids_and_replays_them_across_backup() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[83; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-derived-id".into(),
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
    let (derive, first_stamp) = signed_rule(
        &key,
        1,
        None,
        Action::DeriveResourceId {
            prefix: "hook-".into(),
        },
    );
    f.db.publish_hook_rule(&admin, "derive-id-rule", &derive)
        .unwrap();
    let app = hook_gate::app(&f);

    let resource_payload: ResourcePayload = serde_json::from_value(serde_json::json!({
        "kind":"resource","iri":"urn:derived:resource","types":["knowledge"],"scope":"test"
    }))
    .unwrap();
    let resource_body = serde_json::to_value(&resource_payload).unwrap();
    let resource = created(
        &app,
        create_request("derive-resource", None, resource_body.clone()),
    )
    .await;
    assert_eq!(
        resource.id,
        expected_id("tenant-a", &resource_payload, "hook-")
    );
    let original = f.db.test_integration_record(resource.commit_seq).unwrap();
    assert_eq!(original.hook_stamp, Some(first_stamp));
    f.db.test_validate_resource_hook_record(&original).unwrap();
    let mut wrong_id = original.clone();
    let IntegrationOperation::CreateLabeledResource { object, .. } = &mut wrong_id.operation else {
        panic!("derived creation must use the atomic create envelope");
    };
    object.id.push('x');
    assert!(f.db.test_validate_resource_hook_record(&wrong_id).is_err());
    let mut explicit_marker = original.clone();
    let IntegrationOperation::CreateLabeledResource { application, .. } =
        &mut explicit_marker.operation
    else {
        unreachable!();
    };
    application.request_id_implicit = false;
    assert!(
        f.db.test_validate_resource_hook_record(&explicit_marker)
            .is_err()
    );

    let updated = created(&app, hook_gate::update(&resource.id, 1)).await;
    assert_eq!(updated.id, resource.id);
    assert_eq!(updated.version, 2);
    let duplicate = app
        .clone()
        .oneshot(create_request(
            "derive-resource-duplicate",
            None,
            resource_body,
        ))
        .await
        .unwrap();
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    let before_explicit = f.db.metrics().unwrap().commit_seq;
    let explicit = app
        .clone()
        .oneshot(create_request(
            "derive-explicit",
            Some("client-selected-id"),
            serde_json::json!({"kind":"resource","iri":"urn:derived:explicit","scope":"test"}),
        ))
        .await
        .unwrap();
    assert_eq!(explicit.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before_explicit);

    let delete_payload: ResourcePayload = serde_json::from_value(serde_json::json!({
        "kind":"resource","iri":"urn:derived:delete","scope":"test"
    }))
    .unwrap();
    let delete_candidate = created(
        &app,
        create_request(
            "derive-delete-candidate",
            None,
            serde_json::to_value(delete_payload).unwrap(),
        ),
    )
    .await;
    let deleted_response = app
        .clone()
        .oneshot(hook_gate::delete(&delete_candidate.id, 1))
        .await
        .unwrap();
    assert_eq!(deleted_response.status(), StatusCode::OK);
    let deleted: ManagedWriteResponse = serde_json::from_slice(
        &to_bytes(deleted_response.into_body(), 16 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(deleted.id, delete_candidate.id);
    assert_eq!(deleted.version, 2);
    f.db.test_validate_resource_hook_record(
        &f.db.test_integration_record(deleted.commit_seq).unwrap(),
    )
    .unwrap();

    let entity_payload: ResourcePayload = serde_json::from_value(serde_json::json!({
        "kind":"entity","canonical_id":"urn:derived:entity","entity_type":"agent","state":"active"
    }))
    .unwrap();
    let entity = created(
        &app,
        create_request(
            "derive-entity",
            None,
            serde_json::to_value(&entity_payload).unwrap(),
        ),
    )
    .await;
    assert_eq!(entity.id, expected_id("tenant-a", &entity_payload, "hook-"));

    let artifact_payload: ResourcePayload = serde_json::from_value(serde_json::json!({
        "kind":"artifact","uri":"urn:derived:artifact","content_digest":"sha256:12345678","mime_type":"text/plain"
    }))
    .unwrap();
    let artifact = created(
        &app,
        create_request(
            "derive-artifact",
            None,
            serde_json::to_value(&artifact_payload).unwrap(),
        ),
    )
    .await;
    assert_eq!(
        artifact.id,
        expected_id("tenant-a", &artifact_payload, "hook-")
    );

    let chunk_payload: ResourcePayload = serde_json::from_value(serde_json::json!({
        "kind":"chunk","artifact_id":artifact.id,"locator":"line:1","text":"derived chunk"
    }))
    .unwrap();
    let chunk = created(
        &app,
        create_request(
            "derive-chunk",
            None,
            serde_json::to_value(&chunk_payload).unwrap(),
        ),
    )
    .await;
    assert_eq!(chunk.id, expected_id("tenant-a", &chunk_payload, "hook-"));
    assert_ne!(resource.id, entity.id);
    assert_ne!(entity.id, artifact.id);

    let (reject, _) = signed_rule(&key, 2, Some(first_stamp), Action::Reject);
    f.db.publish_hook_rule(&admin, "derive-id-reject", &reject)
        .unwrap();
    let replay = created(
        &app,
        create_request(
            "derive-resource",
            None,
            serde_json::to_value(&resource_payload).unwrap(),
        ),
    )
    .await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.id, resource.id);

    f.db.verify().unwrap();
    let backup = f.root.path().join("derived-id-backup");
    f.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        f.db.metrics().unwrap().commit_seq
    );
    assert_eq!(
        recovered
            .resource("tenant-a", &resource.id, None)
            .unwrap()
            .version,
        2
    );
    for id in [&entity.id, &artifact.id, &chunk.id] {
        assert_eq!(recovered.resource("tenant-a", id, None).unwrap().id, *id);
    }
}
