//! Actual post-WAL namespace debt, not a synthetic Catalog fixture.
use super::{fault_fixture::*, *};
use cognivium_testkit::fault::FaultAction;
use std::panic::{AssertUnwindSafe, catch_unwind};

#[test]
fn missing_source_with_failed_parent_barrier_keeps_entire_index_debt_pending() {
    let directory = tempfile::tempdir().unwrap();
    let db = persistent_retired_indexes(directory.path());
    let id = IndexId::parse("claim-fulltext").unwrap();
    let head = db.metrics().unwrap().commit_seq;
    let original = inventory(directory.path(), id.as_str()).0;
    let faults = db.artifact_store.reclamation_faults();
    faults.arm(Point::Renamed, 1, FaultAction::Panic).unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.reclaim_index_generations("system", id.as_str(), REQUEST_KEY, &index_policy())
    }));
    assert!(result.is_err());
    assert!(faults.was_triggered());
    assert_eq!(db.wal.lock().unwrap().snapshot().head, head + 1);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(head + 1));
    for generation in [2, 3] {
        let record = db
            .state
            .read()
            .unwrap()
            .catalog
            .index_catalog
            .get(&id, Generation(generation))
            .unwrap()
            .unwrap();
        assert_eq!(record.state, LifecycleState::Reclaimed);
        assert_eq!(record.reclaimed_at, Some(CommitSeq(head + 1)));
    }
    assert_eq!(
        inventory(directory.path(), id.as_str()).1,
        BTreeSet::from([2])
    );
    quiet(&db);
    let logical = snapshot(&db);
    faults
        .arm(Point::BeforeGenerationsSync, 1, FaultAction::Error)
        .unwrap();
    let report = indexes::reconcile_reclaimed_artifacts(
        &db.state.read().unwrap(),
        &db.artifact_store,
        Some(&id),
        indexes::IndexStartupMode::WritableRecovery,
        Deadline::after(Duration::from_millis(
            db.resource_governor.config().io.default_wait_millis,
        )),
    )
    .unwrap();
    assert!(faults.was_triggered());
    assert_eq!(report.physical_pending, 2);
    assert_eq!(report.quarantined, 0);
    assert_eq!(report.quarantined_bytes, 0);
    assert_eq!(snapshot(&db), logical);
    assert_eq!(inventory(directory.path(), id.as_str()).0, original);
    assert_eq!(
        inventory(directory.path(), id.as_str()).1,
        BTreeSet::from([2])
    );
    quiet(&db);

    let report = indexes::reconcile_reclaimed_artifacts(
        &db.state.read().unwrap(),
        &db.artifact_store,
        Some(&id),
        indexes::IndexStartupMode::WritableRecovery,
        Deadline::after(Duration::from_millis(
            db.resource_governor.config().io.default_wait_millis,
        )),
    )
    .unwrap();
    assert_eq!(report.physical_pending, 0);
    assert_eq!(report.quarantined, 1);
    assert_eq!(report.quarantined_bytes, bytes_for(&original, 3));
    assert_eq!(snapshot(&db), logical);
    assert_eq!(inventory(directory.path(), id.as_str()).0, original);
    assert_eq!(
        inventory(directory.path(), id.as_str()).1,
        BTreeSet::from([2, 3])
    );
    quiet(&db);
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    let response = reopened
        .reclaim_index_generations("system", id.as_str(), REQUEST_KEY, &index_policy())
        .unwrap();
    assert!(response.transaction.idempotent_replay);
    assert_eq!(response.transaction.commit_seq, head + 1);
    assert_eq!(response.physical_pending, 0);
    assert_eq!(response.quarantined_bytes, 0);
    assert_eq!(inventory(directory.path(), id.as_str()).0, original);
}
