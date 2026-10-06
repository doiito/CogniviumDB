use super::*;

const ID: &str = "claim-graph-analytics";

fn health(db: &Database) -> IndexHealthRecord {
    db.index_health("system")
        .unwrap()
        .into_iter()
        .find(|item| item.index_id == ID)
        .unwrap()
}

fn build(db: &Database, key: &str, paged: bool) -> ManagedWriteResponse {
    db.build_index_generation(
        "system",
        key,
        &IndexBuildRequest {
            index_id: ID.into(),
            provider: if paged {
                "builtin.graph.analytics.paged"
            } else {
                "builtin.graph.analytics"
            }
            .into(),
            config: if paged {
                paged_config()
            } else {
                serde_json::json!({})
            },
        },
    )
    .unwrap()
}

fn activate(
    db: &Database,
    key: &str,
    generation: u64,
    previous: Option<u64>,
) -> ManagedWriteResponse {
    db.activate_index_generation(
        "system",
        ID,
        key,
        &IndexActivationRequest {
            generation,
            expected_active_generation: previous,
        },
    )
    .unwrap()
}

fn replacement(paged: bool) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let path = root.path().join("live");
    let db = Database::open(test_config::bounded_database_fixture(&path)).unwrap();
    db.ingest("tenant-a", "first", input("entity:a", "entity:b"))
        .unwrap();
    assert_eq!(build(&db, "build-2", paged).version, 2);
    activate(&db, "activate-2", 2, None);
    assert_eq!(health(&db).status, IndexHealthStatus::Healthy);
    db.ingest("tenant-a", "second", input("entity:b", "entity:c"))
        .unwrap();
    assert_eq!(health(&db).trigger_seq, Some(4));
    assert_eq!(build(&db, "build-3", paged).version, 3);
    let old = health(&db);
    assert!(
        db.activate_index_generation(
            "system",
            ID,
            "wrong-cas",
            &IndexActivationRequest {
                generation: 3,
                expected_active_generation: Some(1),
            }
        )
        .is_err()
    );
    assert_eq!(health(&db).trigger_seq, old.trigger_seq);
    assert_eq!(health(&db).status, IndexHealthStatus::RebuildPending);
    assert_eq!(db.metrics().unwrap().commit_seq, 5);
    let activated = activate(&db, "activate-3", 3, Some(2));
    assert_eq!(activated.commit_seq, 6);
    let fresh = health(&db);
    assert_eq!(fresh.status, IndexHealthStatus::Healthy);
    assert_eq!(fresh.runtime_generation, 3);
    assert_eq!(fresh.catalog_generation, Some(3));
    assert_eq!(fresh.runtime_watermark, 6);
    assert_eq!(fresh.catalog_watermark, Some(6));
    assert_eq!(fresh.trigger_seq, None);
    assert_eq!(fresh.reason_code, None);
    let result = db
        .graph_analytics("tenant-a", &read("pagerank", Some(4)))
        .unwrap();
    assert_eq!(result.result_generation, Generation(3));
    assert_eq!(result.rows.len(), 3);
    assert!(activate(&db, "activate-3", 3, Some(2)).idempotent_replay);
    assert_eq!(db.metrics().unwrap().commit_seq, 6);
    let backup = root.path().join("fresh-backup");
    db.backup(&backup).unwrap();
    drop(db);
    for candidate in [&path, &backup] {
        let reopened = Database::open(test_config::bounded_database_fixture(candidate)).unwrap();
        assert_eq!(health(&reopened).status, IndexHealthStatus::Healthy);
        assert_eq!(
            reopened
                .graph_analytics("tenant-a", &read("pagerank", Some(4)))
                .unwrap(),
            result
        );
        assert!(reopened.verify().unwrap().valid);
    }
    let db = Database::open(test_config::bounded_database_fixture(&path)).unwrap();
    db.ingest("tenant-a", "third", input("entity:c", "entity:d"))
        .unwrap();
    assert_eq!(health(&db).trigger_seq, Some(7));
    assert!(activate(&db, "activate-3", 3, Some(2)).idempotent_replay);
    assert_eq!(health(&db).status, IndexHealthStatus::RebuildPending);
    assert_eq!(health(&db).trigger_seq, Some(7));
    db.rollback_index_generation(
        "system",
        ID,
        "rollback-2",
        &IndexRollbackRequest {
            target_generation: 2,
            expected_active_generation: 3,
        },
    )
    .unwrap();
    let rolled_back = health(&db);
    assert_eq!(rolled_back.runtime_generation, 2);
    assert_eq!(rolled_back.status, IndexHealthStatus::RebuildPending);
    assert_eq!(rolled_back.trigger_seq, Some(4));
    assert!(
        db.graph_analytics("tenant-a", &read("pagerank", None))
            .is_err()
    );
    let repaired = db.run_index_maintenance("system").unwrap();
    assert!(repaired.attempted && repaired.success);
    assert_eq!(health(&db).status, IndexHealthStatus::Healthy);
    assert!(!db.run_index_maintenance("system").unwrap().attempted);
    assert!(db.verify().unwrap().valid);
}

#[test]
fn explicit_resident_activation_reconciles_generation_health() {
    replacement(false);
}

#[test]
fn explicit_paged_activation_reconciles_generation_health() {
    replacement(true);
}

#[test]
fn activating_invalidated_ready_generation_keeps_real_stale_trigger() {
    for paged in [false, true] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        db.ingest("tenant-a", "first", input("entity:a", "entity:b"))
            .unwrap();
        build(&db, "ready-2", paged);
        db.ingest("tenant-a", "second", input("entity:b", "entity:c"))
            .unwrap();
        assert_eq!(activate(&db, "stale-ready", 2, None).commit_seq, 4);
        let stale = health(&db);
        assert_eq!(stale.runtime_generation, 2);
        assert_eq!(stale.status, IndexHealthStatus::RebuildPending);
        assert_eq!(stale.trigger_seq, Some(3));
        assert!(
            db.graph_analytics("tenant-a", &read("pagerank", None))
                .is_err()
        );
    }
}
