use super::*;

#[test]
fn plain_evidence_admission_refuses_before_wal_and_retries_the_original_key() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let record = {
        let state = db.state.read().unwrap();
        knowledge::prepare_knowledge_ingest(
            &config,
            &db.storage,
            &state,
            "tenant-a",
            "same-evidence",
            tests::input(),
        )
        .unwrap()
    };
    assert!(record.evidence.is_some());
    let parent = db.resource_governor.retained_memory();
    let before = parent.usage().used;
    let state = db.state.read().unwrap();
    let observation = state
        .knowledge
        .observations
        .prepare(0, &record, None)
        .unwrap();
    let evidence = state
        .knowledge
        .evidence
        .prepare(0, &record, None)
        .unwrap()
        .unwrap();
    let fee = parent.usage().used - before;
    drop((observation, evidence, state));
    assert_eq!(parent.usage().used, before);
    let competition = parent.reserve(parent.available_bytes() - fee + 1).unwrap();
    let wal = claim_lifecycle_tests::wal_bytes(root.path());
    let outcome = db.prepare_storage_record(&DurableRecord::Knowledge(Box::new(record)));
    assert!(
        matches!(outcome, Err(Error::Backpressure { ref code, .. }) if code == "EVIDENCE_DIRECTORY_MEMORY")
    );
    drop(outcome);
    assert_eq!(claim_lifecycle_tests::wal_bytes(root.path()), wal);
    assert_eq!(db.storage.head().unwrap().0, 0);
    assert_eq!(db.state.read().unwrap().commit_seq, 0);
    assert!(db.state.read().unwrap().knowledge.evidence.is_empty());
    assert!(db.state.read().unwrap().knowledge.idempotency.is_empty());
    drop(competition);
    assert_eq!(parent.usage().used, before);
    assert!(db.is_ready());
    let committed = db
        .ingest("tenant-a", "same-evidence", tests::input())
        .unwrap();
    assert_eq!(committed.commit_seq, 1);
    drop(db);
    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.state.read().unwrap().knowledge.evidence.len(), 1);
    assert!(
        reopened
            .ingest("tenant-a", "same-evidence", tests::input())
            .unwrap()
            .idempotent_replay
    );
}

#[test]
fn plain_large_evidence_body_stays_on_disk_across_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let mut input = tests::input();
    input.evidence.locator = "位置".repeat(64 * 1024);
    let committed = db
        .ingest("tenant-a", "large-evidence", input.clone())
        .unwrap();
    let record = db.test_knowledge_record(committed.commit_seq).unwrap();
    let evidence = record.evidence.unwrap();
    assert_eq!(evidence.locator, input.evidence.locator);
    assert!(
        encrypted_database::observation_state_tests::debug_bytes(
            &db.state.read().unwrap().knowledge.evidence
        ) < 16 * 1024
    );
    drop(db);
    let reopened = Database::open(config).unwrap();
    assert!(
        encrypted_database::observation_state_tests::debug_bytes(
            &reopened.state.read().unwrap().knowledge.evidence
        ) < 16 * 1024
    );
    assert_durable_bundle(
        &reopened,
        root.path(),
        committed.commit_seq,
        &committed.claim_ids[0],
        &evidence,
        "metadata-reopen",
    );
}
