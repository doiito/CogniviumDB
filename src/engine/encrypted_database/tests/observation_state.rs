//! Real persistence counterexamples for retiring resident Observation payloads.
use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::rotation_test_support::RetainedFailureRoot;
use super::*;
use crate::engine::test_tempdir as tempfile;
use std::fmt::{self, Write};

pub(in crate::engine) fn debug_bytes(value: &impl fmt::Debug) -> usize {
    struct Counter(usize);
    impl Write for Counter {
        fn write_str(&mut self, text: &str) -> fmt::Result {
            self.0 = self.0.checked_add(text.len()).ok_or(fmt::Error)?;
            Ok(())
        }
    }
    let mut count = Counter(0);
    write!(&mut count, "{value:?}").unwrap();
    count.0
}

fn payload() -> ObservationInput {
    let mut input = crate::engine::tests::input();
    input.confidence = 0.1;
    input.text = "知识".repeat(24 * 1024);
    input.attributes.insert(
        "large-attribute".into(),
        serde_json::Value::String("attribute".repeat(8 * 1024)),
    );
    input.embedding = vec![0.25; 256];
    input
}

fn request(commit_seq: u64) -> PromotionRequest {
    PromotionRequest {
        expected_commit_seq: commit_seq,
        reviewer: "reviewer".into(),
        reason: "metadata isolation test".into(),
    }
}

#[test]
fn plain_original_metadata_budget_refusal_leaves_wal_and_state_unchanged_and_retries_exact_key() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    // Isolate metadata admission after record construction. Public ingest now
    // pays planning memory first; its earlier refusal has its own API test.
    let durable = {
        let state = db.state.read().unwrap();
        DurableRecord::Knowledge(Box::new(
            crate::engine::knowledge::prepare_knowledge_ingest(
                &config,
                &db.storage,
                &state,
                "tenant-a",
                "same-request",
                payload(),
            )
            .unwrap(),
        ))
    };
    let memory = db.resource_governor.retained_memory();
    let usage = memory.usage();
    let blocker = memory.reserve(usage.limit - usage.used).unwrap();
    let before = crate::engine::claim_lifecycle_tests::wal_bytes(root.path());
    let outcome = db.prepare_storage_record(&durable);
    assert!(
        matches!(outcome, Err(Error::Backpressure { ref code, .. }) if code == "OBSERVATION_DIRECTORY_MEMORY"),
        "metadata admission error: {:?}",
        outcome.err()
    );
    drop(outcome);
    assert_eq!(
        crate::engine::claim_lifecycle_tests::wal_bytes(root.path()),
        before
    );
    {
        let state = db.state.read().unwrap();
        assert_eq!(state.commit_seq, 0);
        assert_eq!(state.knowledge.observations.len(), 0);
        assert!(state.knowledge.idempotency.is_empty());
    }
    drop(blocker);
    drop(durable);
    assert_eq!(memory.usage().used, usage.used);
    assert_eq!(db.metrics().unwrap().commit_seq, 0);
    let committed = db.ingest("tenant-a", "same-request", payload()).unwrap();
    assert_eq!(committed.commit_seq, 1);
    assert_eq!(committed.status, ObservationStatus::ReviewRequired);
    drop(db);
    let reopened = Database::open(config).unwrap();
    let replay = reopened
        .ingest("tenant-a", "same-request", payload())
        .unwrap();
    assert_eq!(replay.commit_seq, 1);
    assert!(replay.idempotent_replay);
}

#[test]
fn plain_persisted_review_observation_keeps_payload_out_of_resident_state() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let input = payload();
    let result = db
        .ingest("tenant-a", "large-review", input.clone())
        .unwrap();
    assert_eq!(result.status, ObservationStatus::ReviewRequired);
    assert!(matches!(
        db.promote(
            "tenant-b",
            &result.external_observation_id,
            "cross-tenant",
            &request(result.commit_seq)
        ),
        Err(Error::NotFound)
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, result.commit_seq);
    let durable = db.test_knowledge_record(result.commit_seq).unwrap();
    assert_eq!(durable.observation.input, input);
    let bytes = debug_bytes(&db.state.read().unwrap().knowledge.observations);
    assert!(
        bytes <= 16 * 1024,
        "resident Observation metadata contains {bytes} Debug bytes"
    );
    drop(db);
    let reopened = Database::open(DatabaseConfig::new(root.path())).unwrap();
    assert_eq!(
        reopened
            .test_knowledge_record(result.commit_seq)
            .unwrap()
            .observation
            .input,
        input
    );
    assert!(debug_bytes(&reopened.state.read().unwrap().knowledge.observations) <= 16 * 1024);
}

#[test]
fn encrypted_persisted_review_observation_keeps_payload_out_of_resident_state() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(Provider::default());
    let runtime = || {
        DatabaseRuntime::default()
            .with_encryption_key_provider(provider.clone())
            .unwrap()
    };
    let db = EncryptedDatabase::open(config.clone(), runtime()).unwrap();
    let input = payload();
    let result = db
        .ingest("tenant-a", "large-review", input.clone())
        .unwrap();
    assert_eq!(result.status, ObservationStatus::ReviewRequired);
    assert!(matches!(
        db.promote(
            "tenant-b",
            &result.external_observation_id,
            "cross-tenant",
            &request(result.commit_seq)
        ),
        Err(Error::NotFound)
    ));
    assert_eq!(db.commit_seq().unwrap(), result.commit_seq);
    let bytes = db.runtime.observation_state_debug_bytes_for_test().unwrap();
    assert!(
        bytes <= 16 * 1024,
        "resident encrypted Observation metadata contains {bytes} Debug bytes"
    );
    assert_eq!(
        db.runtime
            .observation_snapshot("tenant-a", &result.external_observation_id)
            .unwrap()
            .input,
        input
    );
    drop(db);
    let reopened = EncryptedDatabase::open(config, runtime()).unwrap();
    assert_eq!(
        reopened
            .runtime
            .observation_snapshot("tenant-a", &result.external_observation_id)
            .unwrap()
            .input,
        input
    );
    assert!(
        reopened
            .runtime
            .observation_state_debug_bytes_for_test()
            .unwrap()
            <= 16 * 1024
    );
}
