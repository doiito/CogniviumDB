//! Actual post-WAL namespace debt, not a synthetic Catalog fixture.
use super::{fault_fixture::*, *};
use cognivium_testkit::fault::FaultAction;
use std::panic::{AssertUnwindSafe, catch_unwind};

fn recovery(
    db: &Database,
    mode: indexes::IndexStartupMode,
    deadline: Deadline,
) -> cognivium_common::Result<ArtifactReconcileReport> {
    indexes::reconcile_reclaimed_artifacts(
        &db.state.read().unwrap(),
        &db.artifact_store,
        Some(&IndexId::parse("claim-fulltext").unwrap()),
        mode,
        deadline,
    )
}

fn window(db: &Database) -> Deadline {
    Deadline::after(Duration::from_millis(
        db.resource_governor.config().io.default_wait_millis,
    ))
}

fn committed_unmoved_indexes(root: &Path) -> Database {
    let db = persistent_retired_indexes(root);
    let head = db.metrics().unwrap().commit_seq;
    let faults = db.artifact_store.reclamation_faults();
    faults
        .arm(Point::BeforeRename, 1, FaultAction::Panic)
        .unwrap();
    assert!(
        catch_unwind(AssertUnwindSafe(|| db.reclaim_index_generations(
            "system",
            "claim-fulltext",
            REQUEST_KEY,
            &index_policy(),
        )))
        .is_err()
    );
    assert!(faults.was_triggered());
    assert_eq!(db.wal.lock().unwrap().snapshot().head, head + 1);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(head + 1));
    assert!(inventory(root, "claim-fulltext").1.is_empty());
    for generation in [2, 3] {
        assert_eq!(
            db.state
                .read()
                .unwrap()
                .catalog
                .index_catalog
                .get(
                    &IndexId::parse("claim-fulltext").unwrap(),
                    Generation(generation)
                )
                .unwrap()
                .unwrap()
                .state,
            LifecycleState::Reclaimed
        );
    }
    quiet(&db);
    db
}

#[test]
fn empty_selection_has_no_barrier_and_expired_debt_has_no_io_or_mutation() {
    let directory = tempfile::tempdir().unwrap();
    let db = persistent_retired_indexes(directory.path());
    let faults = db.artifact_store.reclamation_faults();
    faults
        .arm(Point::BeforeGenerationsSync, 1, FaultAction::Error)
        .unwrap();
    let io = db.resource_governor.device_io().snapshot().unwrap();
    let report = recovery(
        &db,
        indexes::IndexStartupMode::WritableRecovery,
        Deadline::after(Duration::ZERO),
    )
    .unwrap();
    assert_eq!(report.physical_pending, 0);
    assert_eq!(report.quarantined, 0);
    assert!(!faults.was_triggered());
    assert_eq!(
        db.resource_governor.device_io().snapshot().unwrap().classes,
        io.classes
    );
    drop(db);

    let debt_root = tempfile::tempdir().unwrap();
    let db = committed_unmoved_indexes(debt_root.path());
    let before = snapshot(&db);
    let disk =
        super::super::super::retention_catalog_tests::reclamation::disk_files(debt_root.path());
    let io = db.resource_governor.device_io().snapshot().unwrap();
    let report = recovery(
        &db,
        indexes::IndexStartupMode::WritableRecovery,
        Deadline::after(Duration::ZERO),
    )
    .unwrap();
    assert_eq!(report.physical_pending, 2);
    assert_eq!(report.quarantined, 0);
    assert_eq!(report.quarantined_bytes, 0);
    assert_eq!(snapshot(&db), before);
    assert_eq!(
        super::super::super::retention_catalog_tests::reclamation::disk_files(debt_root.path()),
        disk
    );
    assert_eq!(
        db.resource_governor.device_io().snapshot().unwrap().classes,
        io.classes
    );
    quiet(&db);
}

#[test]
fn immutable_debt_refuses_original_artifacts_without_write_session() {
    let directory = tempfile::tempdir().unwrap();
    let db = committed_unmoved_indexes(directory.path());
    let original = inventory(directory.path(), "claim-fulltext").0;
    let logical = snapshot(&db);
    let faults = db.artifact_store.reclamation_faults();
    faults
        .arm(Point::BeforeGenerationsSync, 1, FaultAction::Error)
        .unwrap();
    let error = recovery(
        &db,
        indexes::IndexStartupMode::ImmutableReplica,
        window(&db),
    )
    .unwrap_err();
    assert_eq!(error.code, "INDEX_RECLAIMED_ARTIFACT_PRESENT");
    assert!(!faults.was_triggered());
    assert_eq!(snapshot(&db), logical);
    assert_eq!(
        inventory(directory.path(), "claim-fulltext"),
        (original, BTreeSet::new())
    );
    quiet(&db);
}

#[test]
fn independent_reader_debt_retries_only_after_escaping_source_drops() {
    let directory = tempfile::tempdir().unwrap();
    let db = committed_unmoved_indexes(directory.path());
    let original = inventory(directory.path(), "claim-fulltext").0;
    let logical = snapshot(&db);
    let id = IndexId::parse("claim-fulltext").unwrap();
    let record = db
        .state
        .read()
        .unwrap()
        .catalog
        .index_catalog
        .get(&id, Generation(2))
        .unwrap()
        .unwrap();
    let independent = LocalArtifactStore::open(directory.path().join("index-artifacts")).unwrap();
    let opened = independent
        .open_range(
            &ArtifactKey {
                index_id: id,
                generation: Generation(2),
            },
            &record.artifact.unwrap().manifest_digest,
        )
        .unwrap();
    let source = opened.files.values().next().unwrap().source.clone();
    drop(opened);
    drop(independent);
    let report = recovery(
        &db,
        indexes::IndexStartupMode::WritableRecovery,
        window(&db),
    )
    .unwrap();
    assert_eq!((report.physical_pending, report.quarantined), (1, 1));
    assert_eq!(report.quarantined_bytes, bytes_for(&original, 3));
    assert_eq!(
        inventory(directory.path(), "claim-fulltext"),
        (original.clone(), BTreeSet::from([3]))
    );
    assert_eq!(snapshot(&db), logical);
    quiet(&db);
    drop(source);
    let report = recovery(
        &db,
        indexes::IndexStartupMode::WritableRecovery,
        window(&db),
    )
    .unwrap();
    assert_eq!((report.physical_pending, report.quarantined), (0, 1));
    assert_eq!(report.quarantined_bytes, bytes_for(&original, 2));
    assert_eq!(snapshot(&db), logical);
    assert_eq!(
        inventory(directory.path(), "claim-fulltext"),
        (original, BTreeSet::from([2, 3]))
    );
    quiet(&db);
}

#[test]
fn valid_but_catalog_mismatched_manifest_remains_in_place_until_repaired() {
    let directory = tempfile::tempdir().unwrap();
    let db = committed_unmoved_indexes(directory.path());
    let original = inventory(directory.path(), "claim-fulltext").0;
    let logical = snapshot(&db);
    let path = directory
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            Digest::blake3(b"claim-fulltext").value,
            2
        ))
        .join("MANIFEST.json");
    let original_manifest = fs::read(&path).unwrap();
    let mut manifest: cognivium_index_api::ArtifactManifest =
        serde_json::from_slice(&original_manifest).unwrap();
    manifest.body.seed.config_digest = Digest::blake3(b"different but internally valid");
    manifest.manifest_digest = Digest::blake3(&serde_json::to_vec(&manifest.body).unwrap());
    let altered = serde_json::to_vec(&manifest).unwrap();
    fs::write(&path, &altered).unwrap();
    let report = recovery(
        &db,
        indexes::IndexStartupMode::WritableRecovery,
        window(&db),
    )
    .unwrap();
    assert_eq!((report.physical_pending, report.quarantined), (1, 1));
    assert_eq!(report.quarantined_bytes, bytes_for(&original, 3));
    assert_eq!(fs::read(&path).unwrap(), altered);
    assert_eq!(
        inventory(directory.path(), "claim-fulltext").1,
        BTreeSet::from([3])
    );
    assert_eq!(snapshot(&db), logical);
    quiet(&db);
    fs::write(&path, original_manifest).unwrap();
    let report = recovery(
        &db,
        indexes::IndexStartupMode::WritableRecovery,
        window(&db),
    )
    .unwrap();
    assert_eq!((report.physical_pending, report.quarantined), (0, 1));
    assert_eq!(report.quarantined_bytes, bytes_for(&original, 2));
    assert_eq!(
        inventory(directory.path(), "claim-fulltext"),
        (original, BTreeSet::from([2, 3]))
    );
    assert_eq!(snapshot(&db), logical);
    quiet(&db);
}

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
