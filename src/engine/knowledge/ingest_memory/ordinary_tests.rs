//! Actual ordinary API consumers of the existing owned ingest planner.
use super::*;
use crate::engine::test_tempdir as tempfile;

const MIB: usize = 1024 * 1024;
const AVAILABLE_WORKING_BYTES: usize = 8 * MIB;
const TEXT_CAPACITY: usize = 64 * MIB;
const EMBEDDING_CAPACITY: usize = 8 * MIB;

fn spare_input() -> ObservationInput {
    let mut input = crate::engine::tests::input();
    let mut text = String::with_capacity(TEXT_CAPACITY);
    text.push_str("原始调用方缓冲");
    let mut embedding = Vec::with_capacity(EMBEDDING_CAPACITY);
    embedding.extend_from_slice(&[1.0, 0.0]);
    input.text = text;
    input.embedding = embedding;
    input.confidence = 0.1;
    input
}

#[test]
fn ordinary_ingest_spare_capacity_is_admitted_before_wal_and_exact_key_retries_after_release() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let memory = db.resource_governor.retained_memory();
    let before = memory.usage();
    assert!(before.limit - before.used > AVAILABLE_WORKING_BYTES);
    let competition = memory
        .reserve(before.limit - before.used - AVAILABLE_WORKING_BYTES)
        .unwrap();
    let input = spare_input();
    let capacity_bytes =
        input.text.capacity() + input.embedding.capacity() * std::mem::size_of::<f32>();
    assert!(capacity_bytes >= TEXT_CAPACITY + EMBEDDING_CAPACITY * 4);
    assert!(input.text.len() < 128 && input.embedding.len() == 2);
    let wal_before = crate::engine::claim_lifecycle_tests::wal_bytes(root.path());
    let outcome = db.ingest("tenant-a", "same-capacity-request", input);
    let head = db.state.read().unwrap().commit_seq;
    eprintln!(
        "ordinary_ingest_working_case available_bytes={AVAILABLE_WORKING_BYTES} original_input_capacity_bytes={capacity_bytes} state_head={head}"
    );
    assert!(
        matches!(outcome, Err(Error::Backpressure { ref code, .. }) if code == "KNOWLEDGE_PLANNING_MEMORY"),
        "actual ordinary ingest outcome: {outcome:?}; state_head={head}"
    );
    assert_eq!(
        crate::engine::claim_lifecycle_tests::wal_bytes(root.path()),
        wal_before
    );
    {
        let state = db.state.read().unwrap();
        assert_eq!(state.commit_seq, 0);
        assert_eq!(state.knowledge.observations.len(), 0);
        assert!(state.knowledge.idempotency.is_empty());
    }
    drop(competition);
    assert_eq!(memory.usage().used, before.used);
    let committed = db
        .ingest("tenant-a", "same-capacity-request", spare_input())
        .unwrap();
    assert_eq!(committed.commit_seq, 1);
    assert_eq!(committed.status, ObservationStatus::ReviewRequired);
    drop(db);
    let reopened = Database::open(config).unwrap();
    let replay = reopened
        .ingest(
            "tenant-a",
            "same-capacity-request",
            crate::engine::tests::input(),
        )
        .unwrap();
    assert_eq!(replay.commit_seq, 1);
    assert!(replay.idempotent_replay);
}

#[test]
fn ordinary_durable_replay_precedes_new_working_reservation_under_full_parent_pressure() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let committed = db
        .ingest(
            "tenant-a",
            "already-committed",
            crate::engine::tests::input(),
        )
        .unwrap();
    let memory = db.resource_governor.retained_memory();
    let before = memory.usage();
    let competition = memory.reserve(before.limit - before.used).unwrap();
    let wal_before = crate::engine::claim_lifecycle_tests::wal_bytes(root.path());
    let replay = db
        .ingest("tenant-a", "already-committed", spare_input())
        .unwrap();
    assert_eq!(replay.commit_seq, committed.commit_seq);
    assert_eq!(replay.trace_id, committed.trace_id);
    assert!(replay.idempotent_replay);
    assert_eq!(db.state.read().unwrap().commit_seq, committed.commit_seq);
    assert_eq!(
        crate::engine::claim_lifecycle_tests::wal_bytes(root.path()),
        wal_before
    );
    drop(competition);
    assert_eq!(memory.usage().used, before.used);
}
