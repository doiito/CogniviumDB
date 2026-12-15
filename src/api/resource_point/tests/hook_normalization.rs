use super::*;
use crate::{
    engine::ObjectPolicyPrincipal,
    model::{HookRuleChange, HookRulePublishRequest, IntegrationOperation, ManagedWriteResponse},
};
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, ResourceListField, Rule, RuleStamp, Stage, TrustedKey,
    TrustedKeys,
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
        key_id: "key-normalization".into(),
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
                key_id: "key-normalization".into(),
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

fn write_request(
    idempotency_key: &str,
    id: &str,
    expected_version: Option<u64>,
    payload: serde_json::Value,
) -> Request<Body> {
    let mut body = serde_json::json!({"id": id, "payload": payload});
    if let Some(version) = expected_version {
        body["expected_version"] = version.into();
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

fn implicit_write_request(idempotency_key: &str, payload: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("authorization", "Bearer hook-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", idempotency_key)
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(
            serde_json::json!({"payload": payload}).to_string(),
        ))
        .unwrap()
}

async fn created(app: &axum::Router, request: Request<Body>) -> ManagedWriteResponse {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn signed_hook_canonicalizes_resource_lists_with_durable_raw_proof() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[89; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-normalization".into(),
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
    let (types_rule, types_stamp) = signed_rule(
        &key,
        1,
        None,
        Action::CanonicalizeResourceList {
            field: ResourceListField::Types,
        },
    );
    f.db.publish_hook_rule(&admin, "normalize-types", &types_rule)
        .unwrap();
    let app = hook_gate::app(&f);
    let raw_types = serde_json::json!({
        "kind":"resource",
        "iri":"urn:normalized:resource",
        "types":["z"," A","z","a"],
        "scope":"test"
    });
    let created_resource = created(
        &app,
        write_request(
            "normalize-resource",
            "normalized-resource",
            None,
            raw_types.clone(),
        ),
    )
    .await;
    let stored =
        f.db.resource("tenant-a", "normalized-resource", None)
            .unwrap();
    let ResourcePayload::Resource { types, .. } = stored.payload else {
        panic!("resource payload")
    };
    assert_eq!(types, [" A", "a", "z"]);
    let original =
        f.db.test_integration_record(created_resource.commit_seq)
            .unwrap();
    assert_eq!(original.format_version, 6);
    assert_eq!(original.hook_stamp, Some(types_stamp));
    let IntegrationOperation::CreateLabeledResource {
        object,
        application,
        ..
    } = &original.operation
    else {
        panic!("authenticated creation envelope")
    };
    assert_eq!(
        application
            .resource_list_transformation
            .as_ref()
            .unwrap()
            .original_values,
        ["z", " A", "z", "a"]
    );
    f.db.test_validate_resource_hook_record(&original).unwrap();

    for fault in 0..3 {
        let mut bad = original.clone();
        let IntegrationOperation::CreateLabeledResource {
            object,
            application,
            ..
        } = &mut bad.operation
        else {
            unreachable!()
        };
        match fault {
            0 => application
                .resource_list_transformation
                .as_mut()
                .unwrap()
                .original_values
                .push("tampered".into()),
            1 => {
                let ResourcePayload::Resource { types, .. } = &mut object.payload else {
                    unreachable!()
                };
                types.push("tampered".into());
            }
            2 => {
                application
                    .resource_list_transformation
                    .as_mut()
                    .unwrap()
                    .field = ResourceListField::Aliases;
            }
            _ => unreachable!(),
        }
        assert!(
            f.db.test_validate_resource_hook_record(&bad).is_err(),
            "fault {fault}"
        );
    }
    let ResourcePayload::Resource { types, .. } = &object.payload else {
        unreachable!()
    };
    assert_eq!(types, &[" A", "a", "z"]);

    let raw_update = serde_json::json!({
        "kind":"resource",
        "iri":"urn:normalized:resource:v2",
        "types":["m","a","m"],
        "scope":"test"
    });
    let updated = created(
        &app,
        write_request(
            "normalize-resource-update",
            "normalized-resource",
            Some(1),
            raw_update,
        ),
    )
    .await;
    let updated_record = f.db.test_integration_record(updated.commit_seq).unwrap();
    assert_eq!(updated_record.format_version, 6);
    let IntegrationOperation::WriteAuthorizedResource { authorization, .. } =
        &updated_record.operation
    else {
        panic!("authenticated update envelope")
    };
    assert_eq!(
        authorization
            .resource_list_transformation
            .as_ref()
            .unwrap()
            .original_values,
        ["m", "a", "m"]
    );
    let canonical_update = created(
        &app,
        write_request(
            "normalize-resource-canonical-update",
            "normalized-resource",
            Some(2),
            serde_json::json!({
                "kind":"resource","iri":"urn:normalized:resource:v3",
                "types":["a","m"],"scope":"test"
            }),
        ),
    )
    .await;
    let canonical_record =
        f.db.test_integration_record(canonical_update.commit_seq)
            .unwrap();
    assert_eq!(canonical_record.format_version, 6);
    let IntegrationOperation::WriteAuthorizedResource { authorization, .. } =
        &canonical_record.operation
    else {
        unreachable!()
    };
    assert!(authorization.resource_list_transformation.is_some());

    let (reject, reject_stamp) = signed_rule(&key, 2, Some(types_stamp), Action::Reject);
    f.db.publish_hook_rule(&admin, "normalize-reject", &reject)
        .unwrap();
    let replay = created(
        &app,
        write_request(
            "normalize-resource",
            "normalized-resource",
            None,
            raw_types.clone(),
        ),
    )
    .await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, created_resource.commit_seq);
    let reordered = app
        .clone()
        .oneshot(write_request(
            "normalize-resource",
            "normalized-resource",
            None,
            serde_json::json!({
                "kind":"resource","iri":"urn:normalized:resource",
                "types":["a","z"," A","z"],"scope":"test"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(reordered.status(), StatusCode::CONFLICT);

    let (aliases_rule, aliases_stamp) = signed_rule(
        &key,
        3,
        Some(reject_stamp),
        Action::CanonicalizeResourceList {
            field: ResourceListField::Aliases,
        },
    );
    f.db.publish_hook_rule(&admin, "normalize-aliases", &aliases_rule)
        .unwrap();
    let entity = created(
        &app,
        implicit_write_request(
            "normalize-entity",
            serde_json::json!({
                "kind":"entity","canonical_id":"urn:normalized:entity",
                "entity_type":"agent","state":"active","aliases":["beta","alpha","beta"]
            }),
        ),
    )
    .await;
    let stored = f.db.resource("tenant-a", &entity.id, None).unwrap();
    let ResourcePayload::Entity { aliases, .. } = stored.payload else {
        panic!("entity payload")
    };
    assert_eq!(aliases, ["alpha", "beta"]);
    let entity_record = f.db.test_integration_record(entity.commit_seq).unwrap();
    assert_eq!(entity_record.format_version, 6);
    assert_eq!(entity_record.hook_stamp, Some(aliases_stamp));
    f.db.test_validate_resource_hook_record(&entity_record)
        .unwrap();

    let before_wrong_kind = f.db.metrics().unwrap().commit_seq;
    let wrong_kind = app
        .clone()
        .oneshot(write_request(
            "normalize-artifact",
            "normalized-artifact",
            None,
            serde_json::json!({
                "kind":"artifact","uri":"urn:normalized:artifact",
                "content_digest":"sha256:12345678","mime_type":"text/plain"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(wrong_kind.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before_wrong_kind);

    let too_many = (0..=crate::model::MAX_HOOK_RESOURCE_LIST_VALUES)
        .map(|value| format!("alias-{value}"))
        .collect::<Vec<_>>();
    let before_excessive = f.db.metrics().unwrap().commit_seq;
    let excessive = app
        .clone()
        .oneshot(write_request(
            "normalize-excessive",
            "normalized-excessive",
            None,
            serde_json::json!({
                "kind":"entity","canonical_id":"urn:normalized:excessive",
                "entity_type":"agent","state":"active","aliases":too_many
            }),
        ))
        .await
        .unwrap();
    assert_eq!(excessive.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before_excessive);

    let delete_response = app
        .clone()
        .oneshot(hook_gate::delete("normalized-resource", 3))
        .await
        .unwrap();
    assert_eq!(delete_response.status(), StatusCode::OK);
    let deleted: ManagedWriteResponse = serde_json::from_slice(
        &to_bytes(delete_response.into_body(), 16 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let deleted_record = f.db.test_integration_record(deleted.commit_seq).unwrap();
    assert_eq!(deleted_record.format_version, 2);
    let IntegrationOperation::WriteAuthorizedResource { authorization, .. } =
        &deleted_record.operation
    else {
        unreachable!()
    };
    assert!(authorization.resource_list_transformation.is_none());

    f.db.verify().unwrap();
    let backup = f.root.path().join("normalization-backup");
    f.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        f.db.metrics().unwrap().commit_seq
    );
    let recovered_entity = recovered.resource("tenant-a", &entity.id, None).unwrap();
    let ResourcePayload::Entity { aliases, .. } = recovered_entity.payload else {
        unreachable!()
    };
    assert_eq!(aliases, ["alpha", "beta"]);
}
