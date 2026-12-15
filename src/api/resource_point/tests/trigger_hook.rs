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
    action: Action,
) -> (HookRulePublishRequest, RuleStamp) {
    let clauses = if matches!(action, Action::Revoke) {
        Vec::new()
    } else {
        vec![Clause {
            field: Field::ResourceKind,
            equals: "resource".into(),
        }]
    };
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "trigger-key".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::ResourceTrigger,
        expires_at_unix_ms: u64::try_from(crate::engine::now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses,
        action,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    (
        HookRulePublishRequest {
            change: HookRuleChange {
                document,
                signature_base64: STANDARD_NO_PAD.encode(key.sign(&signed).as_ref()),
                key_id: "trigger-key".into(),
                stage: Stage::ResourceTrigger,
            },
            deadline_ms: 30_000,
        },
        RuleStamp {
            generation,
            digest: hash,
        },
    )
}

async fn receipt(
    app: &axum::Router,
    request: Request<Body>,
    expected: StatusCode,
) -> ManagedWriteResponse {
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), expected);
    serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap()
}

#[tokio::test]
async fn signed_resource_trigger_tags_existing_audit_and_replays_durably() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[113; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "trigger-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let configured_roots = roots.clone();
    let f = fixture_with_config(move |config| config.hook_trust_roots = configured_roots);
    creation::activate_creation_policy(&f);
    let app = hook_gate::app(&f);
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
    let legacy = receipt(
        &app,
        hook_gate::create("trigger-legacy"),
        StatusCode::CREATED,
    )
    .await;
    let legacy_record = f.db.test_integration_record(legacy.commit_seq).unwrap();
    assert!(legacy_record.audit.hook.is_none());
    assert!(
        serde_json::to_value(&legacy_record.audit)
            .unwrap()
            .get("hook")
            .is_none()
    );

    let (first, stamp1) = signed_rule(
        &key,
        1,
        None,
        Action::TagAudit {
            tag: "reviewed".into(),
        },
    );
    let published =
        f.db.publish_hook_rule(&admin, "trigger-rule-1", &first)
            .unwrap();
    let legacy_write: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
        "id":"trigger-native",
        "payload":{"kind":"resource","iri":"urn:trigger:native","scope":"test"}
    }))
    .unwrap();
    assert!(matches!(
        f.db.upsert_resource("tenant-a", "trigger-native", &legacy_write),
        Err(crate::Error::Forbidden)
    ));
    assert_eq!(f.db.metrics().unwrap().commit_seq, published.commit_seq);

    let created = receipt(&app, hook_gate::create("trigger-a"), StatusCode::CREATED).await;
    let record = f.db.test_integration_record(created.commit_seq).unwrap();
    assert_eq!(record.audit.hook.as_ref().unwrap().stamp, stamp1);
    assert_eq!(
        record.audit.hook.as_ref().unwrap().tag.as_deref(),
        Some("reviewed")
    );
    assert_eq!(record.audit.subject, "creator");
    assert!(record.outbox.as_ref().unwrap().hook.is_none());
    f.db.test_validate_trigger_audit_record(&record).unwrap();
    let mut tampered = record.clone();
    tampered.audit.hook.as_mut().unwrap().tag = Some("forged".into());
    assert!(f.db.test_validate_trigger_audit_record(&tampered).is_err());
    tampered.audit.hook.as_mut().unwrap().tag = Some("reviewed".into());
    tampered.audit.hook.as_mut().unwrap().stamp.generation = 99;
    assert!(f.db.test_validate_trigger_audit_record(&tampered).is_err());
    tampered.audit.hook = None;
    assert!(f.db.test_validate_trigger_audit_record(&tampered).is_err());

    let updated = receipt(&app, hook_gate::update("trigger-a", 1), StatusCode::CREATED).await;
    let update_record = f.db.test_integration_record(updated.commit_seq).unwrap();
    assert_eq!(update_record.audit.hook.as_ref().unwrap().stamp, stamp1);
    let deleted = receipt(&app, hook_gate::delete("trigger-a", 2), StatusCode::OK).await;
    let delete_record = f.db.test_integration_record(deleted.commit_seq).unwrap();
    assert_eq!(delete_record.audit.hook.as_ref().unwrap().stamp, stamp1);

    let (second, stamp2) = signed_rule(
        &key,
        2,
        Some(stamp1),
        Action::TagAudit {
            tag: "archived".into(),
        },
    );
    f.db.publish_hook_rule(&admin, "trigger-rule-2", &second)
        .unwrap();
    let replay = receipt(&app, hook_gate::create("trigger-a"), StatusCode::CREATED).await;
    assert_eq!(replay.commit_seq, created.commit_seq);
    let next = receipt(&app, hook_gate::create("trigger-b"), StatusCode::CREATED).await;
    let next_record = f.db.test_integration_record(next.commit_seq).unwrap();
    assert_eq!(next_record.audit.hook.as_ref().unwrap().stamp, stamp2);
    assert_eq!(
        next_record.audit.hook.as_ref().unwrap().tag.as_deref(),
        Some("archived")
    );
    f.db.verify().unwrap();
    let backup = f.root.path().join("trigger-hook-backup");
    f.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = roots;
    let recovered = Database::open(backup_config).unwrap();
    recovered.verify().unwrap();
    drop(recovered);

    let (unmatched, stamp3) = signed_rule(
        &key,
        3,
        Some(stamp2),
        Action::TagAudit {
            tag: "not-applied".into(),
        },
    );
    let mut unmatched: HookRulePublishRequest = unmatched;
    let mut rule: Rule = serde_json::from_str(&unmatched.change.document).unwrap();
    rule.clauses[0] = Clause {
        field: Field::Subject,
        equals: "nobody".into(),
    };
    // Re-sign the changed predicate and use its digest as the next predecessor.
    unmatched.change.document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(unmatched.change.document.as_bytes());
    unmatched.change.signature_base64 = STANDARD_NO_PAD.encode(key.sign(&signed).as_ref());
    let mut digest_bytes = [0; 32];
    digest_bytes.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    let unmatched_stamp = RuleStamp {
        generation: stamp3.generation,
        digest: digest_bytes,
    };
    f.db.publish_hook_rule(&admin, "trigger-rule-unmatched", &unmatched)
        .unwrap();
    let no_match = receipt(
        &app,
        hook_gate::create("trigger-unmatched"),
        StatusCode::CREATED,
    )
    .await;
    let no_match_record = f.db.test_integration_record(no_match.commit_seq).unwrap();
    assert_eq!(
        no_match_record.audit.hook.as_ref().unwrap().stamp,
        unmatched_stamp
    );
    assert!(no_match_record.audit.hook.as_ref().unwrap().tag.is_none());
    f.db.test_validate_trigger_audit_record(&no_match_record)
        .unwrap();

    let (revoke, _) = signed_rule(&key, 4, Some(unmatched_stamp), Action::Revoke);
    f.db.publish_hook_rule(&admin, "trigger-rule-revoke", &revoke)
        .unwrap();
    let before = f.db.metrics().unwrap().commit_seq;
    assert_eq!(
        receipt(&app, hook_gate::create("trigger-b"), StatusCode::CREATED)
            .await
            .commit_seq,
        next.commit_seq
    );
    assert_eq!(
        app.oneshot(hook_gate::create("trigger-revoked"))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
    f.db.verify().unwrap();
}
