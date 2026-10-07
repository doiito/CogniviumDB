//! Catalog inventory coverage, not a substitute for paged runtime acceptance.

use super::*;

#[test]
fn failed_bound_retention_generation_is_copied_and_recovered() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("failed-bound-retention-backup");
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    let mut expected = ready_with_artifact(&db, 1, 1, 1);
    commit(
        &db,
        "ready-bound",
        IntegrationOperation::PublishRetentionGeneration {
            generation: expected.clone(),
        },
    );
    commit(
        &db,
        "fail-bound",
        IntegrationOperation::FailRetentionGeneration {
            generation: 1,
            failure_code: "OPEN_FAILED".into(),
        },
    );
    expected.state = RetentionLifecycleState::Failed;
    expected.failure_code = Some("OPEN_FAILED".into());
    let manifest = db.backup(&backup).unwrap();
    assert_eq!(manifest.commit_seq, 3);
    drop(db);

    let restored = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    assert_eq!(
        restored
            .state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .get(Generation(1))
            .unwrap(),
        Some(expected.clone())
    );
    let artifact = restored
        .artifact_store
        .open(
            &ArtifactKey {
                index_id: IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID).unwrap(),
                generation: Generation(1),
            },
            &expected.artifact.unwrap().manifest_digest,
        )
        .unwrap();
    assert_eq!(artifact.files["fixture.bin"].as_slice(), b"generation-1");
    assert!(restored.metrics().unwrap().ready);
    assert_eq!(
        restored.metrics().unwrap().retention_runtime.phase,
        RetentionRuntimePhase::Unavailable
    );
}

#[test]
fn failed_catalog_binding_does_not_hide_a_missing_artifact_from_backup() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("missing-failed-retention-backup");
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    commit(
        &db,
        "ready-missing",
        IntegrationOperation::PublishRetentionGeneration {
            generation: ready(1, 1, 1),
        },
    );
    commit(
        &db,
        "fail-missing",
        IntegrationOperation::FailRetentionGeneration {
            generation: 1,
            failure_code: "OPEN_FAILED".into(),
        },
    );
    assert!(db.backup(&backup).is_err());
    assert!(!backup.exists());
    assert_eq!(db.state.read().unwrap().commit_seq, 3);
}
