use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};

use cognivium_hook_ir::{TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::claim_transition_hook_tests::Provider;
use super::shape_set_lifecycle_hook_tests::{commit_rule, encrypted_config, signed_event_change};
use super::*;
use crate::model::{
    ProjectionSetActivationRequest, ProjectionSetBuildRequest, ProjectionSetRegistrationRequest,
};

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_001_000_000;

fn registration() -> ProjectionSetRegistrationRequest {
    ProjectionSetRegistrationRequest {
        projection_set_id: "people-view".into(),
        document: serde_json::json!({"rules": [{
            "rule_id": "person-v1",
            "target_type": "urn:type:Person",
            "target_kind": "entity",
            "fields": [{
                "source": "@id",
                "target": "id",
                "datatype": "iri",
                "cardinality": "one",
                "required": true
            }]
        }]}),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 30_000,
    }
}

fn build(generation: u64) -> ProjectionSetBuildRequest {
    ProjectionSetBuildRequest {
        generation,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 30_000,
    }
}

fn activation(generation: u64, expected: Option<u64>) -> ProjectionSetActivationRequest {
    ProjectionSetActivationRequest {
        generation,
        expected_active_generation: expected,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 30_000,
    }
}

#[test]
fn encrypted_projection_set_lifecycle_is_atomic_concurrent_restartable_and_restorable() {
    let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let root = tempfile::tempdir().unwrap();
    let database_path = root.path().join("database");
    let backup_path = root.path().join("backup");
    let restored_path = root.path().join("restored");
    let key = Ed25519KeyPair::from_seed_unchecked(&[103; 32]).unwrap();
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
        .register_projection_set(
            "tenant-a",
            "encrypted-projection-event-register-1",
            &registration,
        )
        .unwrap();
    let legacy_registration_record = database
        .runtime
        .test_management_record(legacy_registration.commit_seq)
        .unwrap();
    assert_eq!(legacy_registration_record.format_version, 1);
    assert!(legacy_registration_record.outbox.hook.is_none());
    let legacy_build = database
        .runtime
        .build_projection_set(
            "tenant-a",
            "people-view",
            "encrypted-projection-event-build-1",
            &build(1),
        )
        .unwrap();
    let legacy_build_record = database
        .runtime
        .test_management_record(legacy_build.commit_seq)
        .unwrap();
    assert_eq!(legacy_build_record.format_version, 1);
    assert!(legacy_build_record.outbox.hook.is_none());
    let legacy_activation = database
        .runtime
        .activate_projection_set(
            "tenant-a",
            "people-view",
            "encrypted-projection-event-activate-1",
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
        "projection_set.registered",
        "encrypted-projection-catalog-index",
    );
    commit_rule(
        &database,
        registration_change,
        legacy_activation.commit_seq + 1,
        "encrypted-projection-register-rule",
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
                    .register_projection_set(
                        "tenant-a",
                        "encrypted-projection-event-register-2",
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
    assert_eq!(registration_record.format_version, 9);
    assert_eq!(
        registration_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: registration_stamp,
            route: Some("encrypted-projection-catalog-index".into()),
        })
    );

    let (build_change, build_stamp) = signed_event_change(
        &key,
        2,
        Some(registration_stamp),
        "projection_set.built",
        "encrypted-projection-build-index",
    );
    commit_rule(
        &database,
        build_change,
        routed_registration.commit_seq + 1,
        "encrypted-projection-build-rule",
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
                    .build_projection_set(
                        "tenant-a",
                        "people-view",
                        "encrypted-projection-event-build-2",
                        &build(2),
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
    let routed_build = responses
        .into_iter()
        .find(|response| !response.idempotent_replay)
        .unwrap();
    let build_record = database
        .runtime
        .test_management_record(routed_build.commit_seq)
        .unwrap();
    assert_eq!(build_record.format_version, 9);
    assert_eq!(
        build_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: build_stamp,
            route: Some("encrypted-projection-build-index".into()),
        })
    );

    let (activation_change, activation_stamp) = signed_event_change(
        &key,
        3,
        Some(build_stamp),
        "projection_set.activated",
        "encrypted-projection-active-index",
    );
    commit_rule(
        &database,
        activation_change,
        routed_build.commit_seq + 1,
        "encrypted-projection-activate-rule",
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
                    .activate_projection_set(
                        "tenant-a",
                        "people-view",
                        "encrypted-projection-event-activate-2",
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
    assert_eq!(activation_record.format_version, 9);
    assert_eq!(
        activation_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: activation_stamp,
            route: Some("encrypted-projection-active-index".into()),
        })
    );
    assert_eq!(
        database
            .runtime
            .projection_set_snapshot("tenant-a", "people-view", 2)
            .unwrap()
            .status,
        ProjectionGenerationStatus::Active
    );

    let head = database.commit_seq().unwrap();
    assert_eq!(database.backup(&backup_path).unwrap().commit_seq, head);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime.clone()).unwrap();
    let registration_replay = reopened
        .runtime
        .register_projection_set(
            "tenant-a",
            "encrypted-projection-event-register-2",
            &registration,
        )
        .unwrap();
    let build_replay = reopened
        .runtime
        .build_projection_set(
            "tenant-a",
            "people-view",
            "encrypted-projection-event-build-2",
            &build(2),
        )
        .unwrap();
    let activation_replay = reopened
        .runtime
        .activate_projection_set(
            "tenant-a",
            "people-view",
            "encrypted-projection-event-activate-2",
            &activation(2, Some(1)),
        )
        .unwrap();
    assert!(registration_replay.idempotent_replay);
    assert!(build_replay.idempotent_replay);
    assert!(activation_replay.idempotent_replay);
    assert_eq!(reopened.commit_seq().unwrap(), head);
    drop(reopened);

    let restored_config = encrypted_config(&restored_path, roots);
    let manifest =
        EncryptedDatabase::restore(&backup_path, restored_config.clone(), runtime.clone()).unwrap();
    assert_eq!(manifest.commit_seq, head);
    let restored = EncryptedDatabase::open(restored_config, runtime).unwrap();
    assert!(
        restored
            .runtime
            .register_projection_set(
                "tenant-a",
                "encrypted-projection-event-register-2",
                &registration,
            )
            .unwrap()
            .idempotent_replay
    );
    assert!(
        restored
            .runtime
            .build_projection_set(
                "tenant-a",
                "people-view",
                "encrypted-projection-event-build-2",
                &build(2),
            )
            .unwrap()
            .idempotent_replay
    );
    assert!(
        restored
            .runtime
            .activate_projection_set(
                "tenant-a",
                "people-view",
                "encrypted-projection-event-activate-2",
                &activation(2, Some(1)),
            )
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(restored.commit_seq().unwrap(), head);
    assert_eq!(
        restored
            .runtime
            .projection_set_snapshot("tenant-a", "people-view", 2)
            .unwrap()
            .status,
        ProjectionGenerationStatus::Active
    );
}
