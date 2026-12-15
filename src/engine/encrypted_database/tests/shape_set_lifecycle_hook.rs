use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, Rule, RuleStamp, Stage, TrustedKey, TrustedKeys,
};
use ring::{
    digest,
    signature::{Ed25519KeyPair, KeyPair},
};

use super::claim_transition_hook_tests::{
    DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN, hook_record,
};
use super::*;
use crate::model::{HookRuleChange, ShapeSetActivationRequest, ShapeSetRegistrationRequest};

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_800_000;

pub(super) fn encrypted_config(path: &std::path::Path, roots: TrustedKeys) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config
}

fn registration() -> ShapeSetRegistrationRequest {
    ShapeSetRegistrationRequest {
        shape_set_id: "service-contract".into(),
        document: serde_json::json!({
            "shapes": [{
                "shape_id": "service-entity",
                "target": "entity",
                "properties": [{
                    "path": "state",
                    "min_count": 1,
                    "max_count": 1,
                    "datatype": "string"
                }]
            }]
        }),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 30_000,
    }
}

fn activation(generation: u64, expected: Option<u64>) -> ShapeSetActivationRequest {
    ShapeSetActivationRequest {
        generation,
        expected_active_generation: expected,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 30_000,
    }
}

pub(super) fn signed_event_change(
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    event_type: &str,
    route: &str,
) -> (HookRuleChange, RuleStamp) {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::Event,
        expires_at_unix_ms: u64::try_from(now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses: vec![Clause {
            field: Field::EventType,
            equals: event_type.into(),
        }],
        action: Action::RouteOutbox {
            route: route.into(),
        },
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    (
        HookRuleChange {
            document,
            signature_base64: STANDARD_NO_PAD.encode(key.sign(&signed).as_ref()),
            key_id: "claim-event-key".into(),
            stage: Stage::Event,
        },
        RuleStamp {
            generation,
            digest: hash,
        },
    )
}

pub(super) fn commit_rule(
    database: &EncryptedDatabase,
    change: HookRuleChange,
    sequence: u64,
    idempotency_key: &str,
) {
    let mut record = hook_record(change, now_millis());
    record.idempotency_key = idempotency_key.into();
    record.commit_seq = sequence;
    record.audit.commit_seq = sequence;
    record.outbox.as_mut().unwrap().commit_seq = sequence;
    database.runtime.test_commit_hook_rule(record).unwrap();
}

#[test]
fn encrypted_shape_set_lifecycle_is_atomic_concurrent_restartable_and_restorable() {
    let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let root = tempfile::tempdir().unwrap();
    let database_path = root.path().join("database");
    let backup_path = root.path().join("backup");
    let restored_path = root.path().join("restored");
    let key = Ed25519KeyPair::from_seed_unchecked(&[99; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let config = encrypted_config(&database_path, roots.clone());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap());
    let registration = registration();

    let legacy_registration = database
        .runtime
        .register_shape_set(
            "tenant-a",
            "encrypted-shape-event-register-1",
            &registration,
        )
        .unwrap();
    let legacy_registration_record = database
        .runtime
        .test_management_record(legacy_registration.commit_seq)
        .unwrap();
    assert_eq!(legacy_registration_record.format_version, 1);
    assert!(legacy_registration_record.outbox.hook.is_none());
    let legacy_activation = database
        .runtime
        .activate_shape_set(
            "tenant-a",
            "service-contract",
            "encrypted-shape-event-activate-1",
            &activation(1, None),
        )
        .unwrap();
    let legacy_activation_record = database
        .runtime
        .test_management_record(legacy_activation.commit_seq)
        .unwrap();
    assert_eq!(legacy_activation_record.format_version, 1);
    assert!(legacy_activation_record.outbox.hook.is_none());

    let (registration_change, registration_stamp) = signed_event_change(
        &key,
        1,
        None,
        "shape_set.registered",
        "encrypted-shape-catalog-index",
    );
    commit_rule(
        &database,
        registration_change,
        legacy_activation.commit_seq + 1,
        "encrypted-shape-event-register-rule",
    );

    let barrier = Arc::new(Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let barrier = barrier.clone();
            let registration = registration.clone();
            std::thread::spawn(move || {
                let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
                barrier.wait();
                database
                    .runtime
                    .register_shape_set(
                        "tenant-a",
                        "encrypted-shape-event-register-2",
                        &registration,
                    )
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    let responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        responses
            .iter()
            .filter(|response| response.idempotent_replay)
            .count(),
        1
    );
    assert_eq!(responses[0].commit_seq, responses[1].commit_seq);
    let routed_registration = responses
        .into_iter()
        .find(|response| !response.idempotent_replay)
        .unwrap();
    let registration_record = database
        .runtime
        .test_management_record(routed_registration.commit_seq)
        .unwrap();
    assert_eq!(registration_record.format_version, 7);
    assert_eq!(
        registration_record.outbox.event_type,
        "shape_set.registered"
    );
    assert_eq!(
        registration_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: registration_stamp,
            route: Some("encrypted-shape-catalog-index".into()),
        })
    );
    assert!(registration_record.supported_format_pair());

    let (activation_change, activation_stamp) = signed_event_change(
        &key,
        2,
        Some(registration_stamp),
        "shape_set.activated",
        "encrypted-shape-active-index",
    );
    commit_rule(
        &database,
        activation_change,
        routed_registration.commit_seq + 1,
        "encrypted-shape-event-activate-rule",
    );

    let barrier = Arc::new(Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
                barrier.wait();
                database
                    .runtime
                    .activate_shape_set(
                        "tenant-a",
                        "service-contract",
                        "encrypted-shape-event-activate-2",
                        &activation(2, Some(1)),
                    )
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    let responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        responses
            .iter()
            .filter(|response| response.idempotent_replay)
            .count(),
        1
    );
    assert_eq!(responses[0].commit_seq, responses[1].commit_seq);
    let routed_activation = responses
        .into_iter()
        .find(|response| !response.idempotent_replay)
        .unwrap();
    let activation_record = database
        .runtime
        .test_management_record(routed_activation.commit_seq)
        .unwrap();
    assert_eq!(activation_record.format_version, 7);
    assert_eq!(activation_record.outbox.event_type, "shape_set.activated");
    assert_eq!(
        activation_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: activation_stamp,
            route: Some("encrypted-shape-active-index".into()),
        })
    );
    assert!(activation_record.supported_format_pair());
    assert_eq!(
        database
            .runtime
            .active_shape_set_generation("tenant-a", "service-contract")
            .unwrap(),
        Some(2)
    );

    let head = database.commit_seq().unwrap();
    assert_eq!(database.backup(&backup_path).unwrap().commit_seq, head);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime.clone()).unwrap();
    let registration_replay = reopened
        .runtime
        .register_shape_set(
            "tenant-a",
            "encrypted-shape-event-register-2",
            &registration,
        )
        .unwrap();
    let activation_replay = reopened
        .runtime
        .activate_shape_set(
            "tenant-a",
            "service-contract",
            "encrypted-shape-event-activate-2",
            &activation(2, Some(1)),
        )
        .unwrap();
    assert!(registration_replay.idempotent_replay);
    assert!(activation_replay.idempotent_replay);
    assert_eq!(
        registration_replay.commit_seq,
        routed_registration.commit_seq
    );
    assert_eq!(activation_replay.commit_seq, routed_activation.commit_seq);
    assert_eq!(reopened.commit_seq().unwrap(), head);
    drop(reopened);

    let restored_config = encrypted_config(&restored_path, roots);
    let restored_manifest =
        EncryptedDatabase::restore(&backup_path, restored_config.clone(), runtime.clone()).unwrap();
    assert_eq!(restored_manifest.commit_seq, head);
    let restored = EncryptedDatabase::open(restored_config, runtime).unwrap();
    let restored_registration_replay = restored
        .runtime
        .register_shape_set(
            "tenant-a",
            "encrypted-shape-event-register-2",
            &registration,
        )
        .unwrap();
    let restored_activation_replay = restored
        .runtime
        .activate_shape_set(
            "tenant-a",
            "service-contract",
            "encrypted-shape-event-activate-2",
            &activation(2, Some(1)),
        )
        .unwrap();
    assert!(restored_registration_replay.idempotent_replay);
    assert!(restored_activation_replay.idempotent_replay);
    assert_eq!(restored.commit_seq().unwrap(), head);
    assert_eq!(
        restored
            .runtime
            .active_shape_set_generation("tenant-a", "service-contract")
            .unwrap(),
        Some(2)
    );
}
