use super::*;

#[test]
fn knowledge_replay_rejects_duplicate_key_before_changing_confirmed_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let committed = db.ingest("tenant-a", "same-key", tests::input()).unwrap();
    let observation = db
        .test_current_observation(&committed.external_observation_id)
        .unwrap();
    let mut state = db.state.write().unwrap();
    let key = ("tenant-a".to_owned(), "same-key".to_owned());
    let audit = state.delivery.audits.last().unwrap().clone();
    let record = TransactionRecord {
        format_version: 1,
        commit_seq: committed.commit_seq + 1,
        committed_at: audit.timestamp,
        knowledge_promotion_hook: None,
        observation,
        evidence: None,
        claim: None,
        audit,
        outbox: None,
    };
    let prior_audits = state.delivery.audits.len();
    let error = apply_record(&mut state, record).unwrap_err();
    assert!(matches!(error, Error::Corruption { reason, .. }
        if reason.contains("knowledge record repeats a durable idempotency key")));
    assert_eq!(state.commit_seq, committed.commit_seq);
    assert_eq!(
        state.knowledge.idempotency.get(&key).unwrap().commit_seq,
        committed.commit_seq
    );
    assert_eq!(state.delivery.audits.len(), prior_audits);
}
