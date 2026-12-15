//! Actual generic write preflight, no public control or physical lease claim.
use super::*;

fn terminal_write(db: &Database, operation: IntegrationOperation) -> Result<ManagedWriteResponse> {
    let _guard = db.lock_commit()?;
    db.commit_integration(
        "system",
        "terminal-retry",
        operation,
        "retention.terminal",
        "retention.terminal",
        "retention-terminal",
        1,
    )
}

pub(in crate::engine) fn disk_files(
    root: &std::path::Path,
) -> BTreeMap<std::path::PathBuf, Digest> {
    fn walk(
        root: &std::path::Path,
        path: &std::path::Path,
        out: &mut BTreeMap<std::path::PathBuf, Digest>,
    ) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                walk(root, &path, out);
            } else if kind.is_file() {
                out.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    Digest::blake3(&std::fs::read(path).unwrap()),
                );
            } else {
                panic!("unexpected fixture file kind");
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

#[test]
fn terminal_invalid_writes_reject_before_wal_storage_delivery_and_idempotency() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config::bounded_database_fixture(directory.path());
    let db = Database::open(config.clone()).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    commit(
        &db,
        "ready-first",
        IntegrationOperation::PublishRetentionGeneration {
            generation: ready_with_artifact(&db, 1, 1, 1),
        },
    );
    commit(
        &db,
        "activate-first",
        IntegrationOperation::ActivateRetentionGeneration {
            activation: RetentionActivation {
                previous: None,
                current: Generation(1),
                commit_seq: CommitSeq(3),
                verified_through: CommitSeq(3),
            },
        },
    );
    // These are real Catalog/WAL fixture artifacts, not a valid paged runtime.
    // Preserve the post-activation fence; recover before the next catalog write.
    assert!(!db.metrics().unwrap().ready);
    drop(db);
    let db = Database::open(config.clone()).unwrap();
    commit(
        &db,
        "ready-next",
        IntegrationOperation::PublishRetentionGeneration {
            generation: ready_with_artifact(&db, 2, 1, 1),
        },
    );
    commit(
        &db,
        "activate-next",
        IntegrationOperation::ActivateRetentionGeneration {
            activation: RetentionActivation {
                previous: Some(Generation(1)),
                current: Generation(2),
                commit_seq: CommitSeq(5),
                verified_through: CommitSeq(5),
            },
        },
    );
    assert!(!db.metrics().unwrap().ready);
    drop(db);
    let db = Database::open(config).unwrap();
    let records = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .records()
        .unwrap();
    let summary = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .summary()
        .unwrap();
    let delivery = || {
        let state = db.state.read().unwrap();
        let receipts: BTreeMap<_, _> = state.resource.integration_idempotency.iter().collect();
        let receipts: Vec<_> = receipts.into_iter().collect();
        serde_json::to_value((&state.delivery.audits, &state.delivery.outbox, receipts)).unwrap()
    };
    let original_delivery = delivery();
    let original_disk = disk_files(directory.path());
    for (generations, commit_seq) in [
        (vec![], 6),
        (vec![Generation(1)], 5),
        (vec![Generation(0)], 6),
        (vec![Generation(1), Generation(1)], 6),
        (vec![Generation(2), Generation(1)], 6),
        (vec![Generation(1), Generation(2)], 6),
        (vec![Generation(1), Generation(3)], 6),
        ((1..=257).map(Generation).collect(), 6),
    ] {
        let reclamation = RetentionReclamation {
            generations,
            commit_seq: CommitSeq(commit_seq),
        };
        assert!(
            terminal_write(
                &db,
                IntegrationOperation::ReclaimRetentionGenerations { reclamation }
            )
            .is_err()
        );
        assert_eq!(db.wal.lock().unwrap().snapshot().head, 5);
        assert_eq!(db.storage.head().unwrap(), CommitSeq(5));
        assert_eq!(
            db.state
                .read()
                .unwrap()
                .catalog
                .retention_catalog
                .records()
                .unwrap(),
            records
        );
        assert_eq!(
            db.state
                .read()
                .unwrap()
                .catalog
                .retention_catalog
                .summary()
                .unwrap(),
            summary
        );
        assert_eq!(delivery(), original_delivery);
        assert_eq!(disk_files(directory.path()), original_disk);
    }
    // The other terminal operation must also be guarded by the actual write path.
    assert!(
        terminal_write(
            &db,
            IntegrationOperation::DiscardFailedRetentionGenerations {
                discard: RetentionFailedDiscard {
                    generations: vec![Generation(1)],
                    commit_seq: CommitSeq(6)
                }
            }
        )
        .is_err()
    );
    assert_eq!(delivery(), original_delivery);
    assert_eq!(disk_files(directory.path()), original_disk);
    let response = terminal_write(
        &db,
        IntegrationOperation::ReclaimRetentionGenerations {
            reclamation: RetentionReclamation {
                generations: vec![Generation(1)],
                commit_seq: CommitSeq(6),
            },
        },
    )
    .unwrap();
    assert_eq!(response.commit_seq, 6);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 6);
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    assert_eq!(
        reopened
            .state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .get(Generation(1))
            .unwrap()
            .unwrap()
            .state,
        RetentionLifecycleState::Reclaimed
    );
}

#[test]
fn replay_rejects_order_and_commit_drift_before_catalog_mutation() {
    let catalog = cognivium_retention_catalog::RetentionCatalog::default();
    for generation in 1..=3 {
        catalog.publish_ready(ready(generation, 10, 10)).unwrap();
        let seq = CommitSeq(10 + generation);
        catalog
            .activate(
                Generation(generation),
                (generation > 1).then(|| Generation(generation - 1)),
                seq,
                seq,
            )
            .unwrap();
    }
    let records = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    for (generations, seq) in [
        (vec![Generation(2), Generation(1)], 14),
        (vec![Generation(1), Generation(2)], 13),
    ] {
        let request = RetentionReclamation {
            generations,
            commit_seq: CommitSeq(seq),
        };
        assert!(retention_catalog::reclaim(&catalog, &request, 14).is_err());
        assert_eq!(catalog.records().unwrap(), records);
        assert_eq!(catalog.summary().unwrap(), summary);
    }
    let request = RetentionReclamation {
        generations: vec![Generation(1), Generation(2)],
        commit_seq: CommitSeq(14),
    };
    assert_eq!(
        retention_catalog::reclaim(&catalog, &request, 14).unwrap(),
        ("retention-reclamation".into(), 2)
    );
}
