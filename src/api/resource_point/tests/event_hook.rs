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
            field: Field::EventType,
            equals: "resource.changed".into(),
        }]
    };
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "event-key".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::Event,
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
                key_id: "event-key".into(),
                stage: Stage::Event,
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
    let bytes = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn signed_event_hook_routes_existing_business_outbox_without_extra_event() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[109; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "event-key".into(),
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
    let (first, stamp1) = signed_rule(
        &key,
        1,
        None,
        Action::RouteOutbox {
            route: "search-index".into(),
        },
    );
    let published =
        f.db.publish_hook_rule(&admin, "event-rule-1", &first)
            .unwrap();
    let legacy: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
        "id":"event-legacy",
        "payload":{"kind":"resource","iri":"urn:event:legacy","scope":"test"}
    }))
    .unwrap();
    assert!(matches!(
        f.db.upsert_resource("tenant-a", "event-legacy", &legacy),
        Err(crate::Error::Forbidden)
    ));
    assert_eq!(f.db.metrics().unwrap().commit_seq, published.commit_seq);
    let created = receipt(&app, hook_gate::create("event-a"), StatusCode::CREATED).await;
    let record = f.db.test_integration_record(created.commit_seq).unwrap();
    f.db.test_validate_event_hook_record(&record).unwrap();
    let mut tampered = record.clone();
    tampered
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .route = Some("other-route".into());
    assert!(f.db.test_validate_event_hook_record(&tampered).is_err());
    tampered.outbox.as_mut().unwrap().hook = None;
    assert!(f.db.test_validate_event_hook_record(&tampered).is_err());
    let business = record.outbox.as_ref().unwrap();
    assert_eq!(business.hook.as_ref().unwrap().stamp, stamp1);
    assert_eq!(
        business.hook.as_ref().unwrap().route.as_deref(),
        Some("search-index")
    );
    let page =
        f.db.outbox_for_consumer("tenant-a", "event-reader", Some(published.commit_seq), 1)
            .unwrap();
    let group: Vec<_> = page
        .iter()
        .filter(|event| event.commit_seq == created.commit_seq)
        .collect();
    assert_eq!(group.len(), 2);
    assert_eq!(group.iter().filter(|event| event.hook.is_some()).count(), 1);
    assert_eq!(group.iter().filter(|event| event.hook.is_none()).count(), 1);

    let updated = receipt(&app, hook_gate::update("event-a", 1), StatusCode::CREATED).await;
    let update_record = f.db.test_integration_record(updated.commit_seq).unwrap();
    assert_eq!(
        update_record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .as_ref()
            .unwrap()
            .route
            .as_deref(),
        Some("search-index")
    );
    let deleted = receipt(&app, hook_gate::delete("event-a", 2), StatusCode::OK).await;
    let delete_record = f.db.test_integration_record(deleted.commit_seq).unwrap();
    assert_eq!(
        delete_record.outbox.as_ref().unwrap().event_type,
        "resource.deleted"
    );
    assert_eq!(
        delete_record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .as_ref()
            .unwrap()
            .stamp,
        stamp1
    );
    assert!(
        delete_record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .as_ref()
            .unwrap()
            .route
            .is_none()
    );

    let (second, stamp2) = signed_rule(
        &key,
        2,
        Some(stamp1),
        Action::RouteOutbox {
            route: "warehouse".into(),
        },
    );
    f.db.publish_hook_rule(&admin, "event-rule-2", &second)
        .unwrap();
    let replay = receipt(&app, hook_gate::create("event-a"), StatusCode::CREATED).await;
    assert_eq!(replay.commit_seq, created.commit_seq);
    let next = receipt(&app, hook_gate::create("event-b"), StatusCode::CREATED).await;
    let new_record = f.db.test_integration_record(next.commit_seq).unwrap();
    assert_eq!(
        new_record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .as_ref()
            .unwrap()
            .stamp,
        stamp2
    );
    assert_eq!(
        new_record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .as_ref()
            .unwrap()
            .route
            .as_deref(),
        Some("warehouse")
    );
    assert_eq!(
        record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .as_ref()
            .unwrap()
            .route
            .as_deref(),
        Some("search-index")
    );
    f.db.verify().unwrap();
    let backup = f.root.path().join("event-hook-backup");
    f.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = roots;
    let recovered = Database::open(backup_config).unwrap();
    recovered.verify().unwrap();
    let recovered_events = recovered
        .outbox_for_consumer("tenant-a", "event-reader", Some(published.commit_seq), 10)
        .unwrap();
    assert!(recovered_events.iter().any(|event| {
        event.commit_seq == created.commit_seq
            && event.hook.as_ref().and_then(|hook| hook.route.as_deref()) == Some("search-index")
    }));
    drop(recovered);

    let (revoke, _) = signed_rule(&key, 3, Some(stamp2), Action::Revoke);
    f.db.publish_hook_rule(&admin, "event-rule-revoke", &revoke)
        .unwrap();
    let before = f.db.metrics().unwrap().commit_seq;
    let replay_after_revoke =
        receipt(&app, hook_gate::create("event-b"), StatusCode::CREATED).await;
    assert_eq!(replay_after_revoke.commit_seq, next.commit_seq);
    assert_eq!(
        app.oneshot(hook_gate::create("event-revoked"))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
    f.db.verify().unwrap();
}
