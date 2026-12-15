use cognivium_common::{Deadline, ResourceBudget};
use cognivium_retention_api::RetentionCatalogContinuation;
use cognivium_retention_catalog::RetentionCatalogPageRequest;

use super::*;

#[test]
fn transported_catalog_cursor_survives_unrelated_commit_but_not_database_restart() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config::bounded_database_fixture(directory.path());
    let db = Database::open(config.clone()).unwrap();
    db.ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    for generation in 1..=3 {
        commit(
            &db,
            &format!("building-{generation}"),
            IntegrationOperation::RegisterRetentionGeneration {
                generation: building(generation, 1),
            },
        );
    }
    let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
    let memory = db.resource_governor.memory_pool(64 * 1024).unwrap();
    let page = catalog
        .page(
            RetentionCatalogPageRequest {
                limit: 1,
                ..Default::default()
            },
            &memory,
            &mut ResourceBudget::new(1, 0, Deadline::unbounded()),
        )
        .unwrap();
    let position = catalog.export_cursor(page.continuation().unwrap()).unwrap();
    let wire = serde_json::to_vec(&position).unwrap();
    drop(page);
    assert_eq!(memory.usage().used, 0);
    let before = catalog.read_status().unwrap();

    db.ingest("tenant-a", "unrelated", super::super::tests::input())
        .unwrap();
    db.checkpoint().unwrap();
    assert_eq!(catalog.read_status().unwrap(), before);
    let decoded: RetentionCatalogContinuation = serde_json::from_slice(&wire).unwrap();
    let cursor = catalog.resume_cursor(&decoded).unwrap();
    let page = catalog
        .page(
            RetentionCatalogPageRequest {
                after: Some(&cursor),
                limit: 2,
                ..Default::default()
            },
            &memory,
            &mut ResourceBudget::new(2, 0, Deadline::unbounded()),
        )
        .unwrap();
    assert_eq!(
        page.rows()
            .iter()
            .map(|row| row.generation)
            .collect::<Vec<_>>(),
        [2, 3]
    );
    drop(page);
    assert_eq!(memory.usage().used, 0);
    drop(catalog);
    drop(db);

    let reopened = Database::open(config).unwrap();
    let state = reopened.state.read().unwrap();
    let catalog = &state.catalog.retention_catalog;
    assert_eq!(catalog.read_status().unwrap(), before);
    assert_eq!(
        catalog.resume_cursor(&decoded).unwrap_err().code,
        "RETENTION_CATALOG_CURSOR"
    );
    assert_eq!(
        catalog.metadata(Generation(2)).unwrap().unwrap().state,
        RetentionLifecycleState::Building
    );
}

#[test]
fn actual_durable_lifecycle_change_invalidates_transport_without_metadata_config_leak() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    db.ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    for generation in 1..=2 {
        commit(
            &db,
            &format!("building-{generation}"),
            IntegrationOperation::RegisterRetentionGeneration {
                generation: building(generation, 1),
            },
        );
    }
    let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
    let memory = db.resource_governor.memory_pool(64 * 1024).unwrap();
    let page = catalog
        .page(
            RetentionCatalogPageRequest {
                limit: 1,
                ..Default::default()
            },
            &memory,
            &mut ResourceBudget::new(1, 0, Deadline::unbounded()),
        )
        .unwrap();
    let position = catalog.export_cursor(page.continuation().unwrap()).unwrap();
    drop(page);
    let before = catalog.read_status().unwrap();
    let receipt = commit(
        &db,
        "fail-2",
        IntegrationOperation::FailRetentionGeneration {
            generation: 2,
            failure_code: "PRIVATE_BUILD_FAILURE".into(),
        },
    );
    assert_eq!(receipt.commit_seq, 4);
    assert_eq!(
        catalog.resume_cursor(&position).unwrap_err().code,
        "RETENTION_CATALOG_CURSOR"
    );
    let status = catalog.read_status().unwrap();
    assert_eq!(status.summary.revision, before.summary.revision + 1);
    assert_eq!(status.summary.counts.building, 1);
    assert_eq!(status.summary.counts.failed, 1);
    assert_eq!(status.active_generation, None);
    let metadata = catalog.metadata(Generation(2)).unwrap().unwrap();
    assert_eq!(metadata.state, RetentionLifecycleState::Failed);
    assert!(metadata.has_failure);
    let wire = serde_json::to_string(&metadata).unwrap();
    for private in [
        "PRIVATE_BUILD_FAILURE",
        "provider_config",
        "page_bytes",
        "manifest_digest",
    ] {
        assert!(!wire.contains(private));
    }
    assert_eq!(memory.usage().used, 0);
    assert!(db.is_ready());
}
