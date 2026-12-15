use super::*;
use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget, SharedResourceBudget};
use cognivium_storage_api::TypeScanOptions;

#[test]
fn durable_evidence_batch_keeps_fixed_snapshot_after_new_commit_and_reopen() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let (seq, _, first) = durable_fixture(&db);
    let authority = {
        let state = db.state.read().unwrap();
        authority::AuthorityRepository::capture_authority(&db.storage, state.commit_seq, seq)
            .unwrap()
    };
    let mut later = tests::input();
    later.subject = "entity:later".into();
    let committed = db.ingest("tenant-a", "later-source", later).unwrap();
    let later = db
        .test_knowledge_record(committed.commit_seq)
        .unwrap()
        .evidence
        .unwrap();
    let input = vec![
        first.id.clone(),
        later.id.clone(),
        first.id.clone(),
        "missing".into(),
    ];
    assert_batch(authority.as_ref(), &db, &input, &first);
    drop(authority);
    drop(db);
    let db = Database::open(config).unwrap();
    let authority = {
        let state = db.state.read().unwrap();
        authority::AuthorityRepository::capture_authority(&db.storage, state.commit_seq, seq)
            .unwrap()
    };
    assert_batch(authority.as_ref(), &db, &input, &first);
}

fn assert_batch(
    authority: &dyn authority::AuthorityReadSnapshot,
    db: &Database,
    ids: &[String],
    expected: &Evidence,
) {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(1));
    let options = TypeScanOptions {
        deadline,
        work: SharedResourceBudget::new(ResourceBudget::new(4, 1024 * 1024, deadline), &memory)
            .unwrap(),
    };
    let base = memory.usage().used;
    let mut slots = Vec::new();
    authority
        .visit_evidence_batch_bounded(
            "tenant-a",
            ids,
            4096,
            &options,
            &memory,
            &mut |slot, evidence| {
                // No State guard may escape the caller's snapshot capture.
                assert!(db.state.try_write().is_ok());
                slots.push((slot, evidence.is_some()));
                if let Some(value) = evidence {
                    assert_eq!(value.id, expected.id);
                    assert_eq!(value.artifact_uri, expected.artifact_uri);
                    assert_eq!(value.locator, expected.locator);
                    assert_eq!(value.trust, expected.trust);
                    assert_eq!(value.commit_seq, expected.commit_seq);
                }
                Ok(true)
            },
        )
        .unwrap();
    assert_eq!(slots, [(0, true), (1, false), (2, true), (3, false)]);
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 0);
    assert_eq!(memory.usage().used, base);
    drop(options);
    assert_eq!(memory.usage().used, 0);
}
