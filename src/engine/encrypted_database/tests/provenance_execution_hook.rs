use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};

use cognivium_hook_ir::{TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::claim_transition_hook_tests::{
    DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN, hook_record, signed_event_change_with_clauses,
};
use super::*;
use crate::model::{ExecutionReceiptWriteRequest, ProvenanceWriteRequest};

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_500_000;

fn encrypted_config(path: &std::path::Path, roots: TrustedKeys) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config
}

fn provenance(id: &str) -> ProvenanceWriteRequest {
    ProvenanceWriteRequest {
        id: Some(id.into()),
        kind: "tool".into(),
        external_id: format!("encrypted-external-{id}"),
        version: "1".into(),
        digest: "sha256:12345678".into(),
        uri: Some(format!("urn:encrypted-provenance-event:{id}")),
        producer_system: "encrypted-provenance-event-runtime".into(),
    }
}

fn receipt(id: &str, provenance_id: &str, snapshot: u64) -> ExecutionReceiptWriteRequest {
    ExecutionReceiptWriteRequest {
        id: Some(id.into()),
        invocation_id: format!("encrypted-invocation-{id}"),
        producer_system: "encrypted-provenance-event-runtime".into(),
        started_at: 10,
        finished_at: 20,
        input_digest: "sha256:11111111".into(),
        output_digest: "sha256:22222222".into(),
        external_provenance_ids: vec![provenance_id.into()],
        knowledge_snapshot: Some(snapshot),
        status: "succeeded".into(),
        signature: Some(format!("encrypted-signature-{id}")),
    }
}

#[test]
fn encrypted_provenance_execution_route_is_atomic_concurrent_restartable_and_restorable() {
    let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let root = tempfile::tempdir().unwrap();
    let database_path = root.path().join("database");
    let backup_path = root.path().join("backup");
    let restored_path = root.path().join("restored");
    let key = Ed25519KeyPair::from_seed_unchecked(&[93; 32]).unwrap();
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

    let legacy_provenance_request = provenance("encrypted-legacy-provenance");
    let legacy_provenance = database
        .register_provenance(
            "tenant-a",
            "encrypted-legacy-provenance-create",
            &legacy_provenance_request,
        )
        .unwrap();
    let legacy_provenance_record = database
        .runtime
        .test_integration_record(legacy_provenance.commit_seq)
        .unwrap();
    assert_eq!(legacy_provenance_record.format_version, 1);
    assert!(legacy_provenance_record.request_digest.is_some());
    assert!(
        legacy_provenance_record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .is_none()
    );
    let legacy_receipt_request = receipt(
        "encrypted-legacy-receipt",
        &legacy_provenance.id,
        legacy_provenance.commit_seq,
    );
    let legacy_receipt = database
        .record_execution(
            "tenant-a",
            "encrypted-legacy-receipt-create",
            &legacy_receipt_request,
        )
        .unwrap();
    let legacy_receipt_record = database
        .runtime
        .test_integration_record(legacy_receipt.commit_seq)
        .unwrap();
    assert_eq!(legacy_receipt_record.format_version, 1);
    assert!(legacy_receipt_record.request_digest.is_some());
    assert!(
        legacy_receipt_record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .is_none()
    );

    let mut rule_record = hook_record(
        signed_event_change_with_clauses(&key, Vec::new(), "encrypted-agent-runtime-events"),
        now_millis(),
    );
    let rule_sequence = legacy_receipt.commit_seq + 1;
    rule_record.commit_seq = rule_sequence;
    rule_record.audit.commit_seq = rule_sequence;
    rule_record.outbox.as_mut().unwrap().commit_seq = rule_sequence;
    database.runtime.test_commit_hook_rule(rule_record).unwrap();

    let routed_provenance_request = provenance("encrypted-routed-provenance");
    let routed_provenance = database
        .register_provenance(
            "tenant-a",
            "encrypted-routed-provenance-create",
            &routed_provenance_request,
        )
        .unwrap();
    let provenance_record = database
        .runtime
        .test_integration_record(routed_provenance.commit_seq)
        .unwrap();
    assert_eq!(provenance_record.format_version, 12);
    assert_eq!(
        provenance_record.outbox.as_ref().unwrap().event_type,
        "provenance.registered"
    );
    assert_eq!(
        provenance_record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-agent-runtime-events")
    );

    let request = receipt(
        "encrypted-routed-receipt",
        &routed_provenance.id,
        routed_provenance.commit_seq,
    );
    let barrier = Arc::new(Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let barrier = barrier.clone();
            let request = request.clone();
            std::thread::spawn(move || {
                let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
                barrier.wait();
                database
                    .record_execution("tenant-a", "encrypted-routed-receipt-create", &request)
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
    let committed = responses
        .into_iter()
        .find(|response| !response.idempotent_replay)
        .unwrap();
    let execution_record = database
        .runtime
        .test_integration_record(committed.commit_seq)
        .unwrap();
    assert_eq!(execution_record.format_version, 12);
    assert_eq!(
        execution_record.outbox.as_ref().unwrap().event_type,
        "execution.recorded"
    );
    assert_eq!(
        execution_record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-agent-runtime-events")
    );
    let head = database.commit_seq().unwrap();
    assert_eq!(database.backup(&backup_path).unwrap().commit_seq, head);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime.clone()).unwrap();
    let replay = reopened
        .record_execution("tenant-a", "encrypted-routed-receipt-create", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, committed.commit_seq);
    assert_eq!(reopened.commit_seq().unwrap(), head);
    drop(reopened);

    let restored_config = encrypted_config(&restored_path, roots);
    let restored_manifest =
        EncryptedDatabase::restore(&backup_path, restored_config.clone(), runtime.clone()).unwrap();
    assert_eq!(restored_manifest.commit_seq, head);
    let restored = EncryptedDatabase::open(restored_config, runtime).unwrap();
    let restored_replay = restored
        .record_execution("tenant-a", "encrypted-routed-receipt-create", &request)
        .unwrap();
    assert!(restored_replay.idempotent_replay);
    assert_eq!(restored_replay.commit_seq, committed.commit_seq);
    assert_eq!(restored.commit_seq().unwrap(), head);
}
