//! Actual durable admission/recovery consumers of the common catalog policy.
use cognivium_common::SharedMemoryBudget;
use cognivium_retention_catalog::{RetentionCatalogLimits, RetentionFailedDiscard};

use super::*;

mod process;

fn attempt(
    db: &Database,
    key: &str,
    operation: IntegrationOperation,
) -> Result<ManagedWriteResponse> {
    let _guard = db.lock_commit()?;
    db.commit_integration(
        "system",
        key,
        operation,
        "retention.limits.test",
        "",
        "retention-catalog",
        1,
    )
}

fn assert_quota(error: Error) {
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "RETENTION_CATALOG_LIMIT_EXCEEDED"),
        "{error:?}"
    );
}

fn seed(db: &Database) {
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
}

fn register(db: &Database, generation: u64) {
    commit(
        db,
        &format!("limits-register-{generation}"),
        IntegrationOperation::RegisterRetentionGeneration {
            generation: building(generation, 1),
        },
    );
}

#[test]
fn all_native_quota_rejections_precede_wal_storage_audit_receipt_and_parent_allocation() {
    let config_bytes = building(1, 1).provider_config.len() as u64;
    for (limits, fail_first) in [
        (
            RetentionCatalogLimits {
                maximum_history_generations: 1,
                maximum_live_generations: 1,
                maximum_building_generations: 1,
                ..Default::default()
            },
            false,
        ),
        (
            RetentionCatalogLimits {
                maximum_live_generations: 1,
                maximum_building_generations: 1,
                ..Default::default()
            },
            true,
        ),
        (
            RetentionCatalogLimits {
                maximum_building_generations: 1,
                ..Default::default()
            },
            false,
        ),
        (
            RetentionCatalogLimits {
                maximum_provider_config_bytes: config_bytes,
                ..Default::default()
            },
            false,
        ),
    ] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let mut config = test_config::bounded_database_fixture(root.path());
        config.retention_catalog_limits = limits;
        let db = Database::open(config).unwrap();
        seed(&db);
        register(&db, 1);
        if fail_first {
            commit(
                &db,
                "limits-fail-1",
                IntegrationOperation::FailRetentionGeneration {
                    generation: 1,
                    failure_code: "BUILD_FAILED".into(),
                },
            );
        }
        let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
        let summary = catalog.summary().unwrap();
        let head = db.state.read().unwrap().commit_seq;
        let memory = catalog.memory_usage();
        let disk = reclamation::disk_files(root.path());
        assert_quota(
            attempt(
                &db,
                "quota-denied",
                IntegrationOperation::RegisterRetentionGeneration {
                    generation: building(2, 1),
                },
            )
            .unwrap_err(),
        );
        assert!(db.is_ready());
        assert_eq!(db.state.read().unwrap().commit_seq, head);
        assert_eq!(db.wal.lock().unwrap().snapshot().head, head);
        assert_eq!(db.storage.head().unwrap(), CommitSeq(head));
        assert_eq!(catalog.summary().unwrap(), summary);
        assert_eq!(catalog.memory_usage(), memory);
        assert_eq!(reclamation::disk_files(root.path()), disk);
        let metrics = db.metrics().unwrap();
        assert_eq!(metrics.retention_catalog_limits, limits);
        assert_eq!(metrics.retention_catalog, summary);
    }
}

#[test]
fn native_direct_ready_insert_has_no_quota_bypass() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.retention_catalog_limits = RetentionCatalogLimits {
        maximum_history_generations: 1,
        maximum_live_generations: 1,
        maximum_building_generations: 1,
        ..Default::default()
    };
    let db = Database::open(config).unwrap();
    seed(&db);
    register(&db, 1);
    let before = reclamation::disk_files(root.path());
    assert_quota(
        attempt(
            &db,
            "ready-denied",
            IntegrationOperation::PublishRetentionGeneration {
                generation: ready(2, 1, 1),
            },
        )
        .unwrap_err(),
    );
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 2);
    assert_eq!(reclamation::disk_files(root.path()), before);
}

#[test]
fn final_recovery_quota_denial_preserves_consistent_durable_prefix() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    seed(&db);
    register(&db, 1);
    register(&db, 2);
    drop(db);
    let before = reclamation::disk_files(root.path());
    let bytes = building(1, 1).provider_config.len() as u64;
    for limits in [
        RetentionCatalogLimits {
            maximum_history_generations: 1,
            maximum_live_generations: 1,
            maximum_building_generations: 1,
            ..Default::default()
        },
        RetentionCatalogLimits {
            maximum_live_generations: 1,
            maximum_building_generations: 1,
            ..Default::default()
        },
        RetentionCatalogLimits {
            maximum_building_generations: 1,
            ..Default::default()
        },
        RetentionCatalogLimits {
            maximum_provider_config_bytes: bytes * 2 - 1,
            ..Default::default()
        },
    ] {
        let mut limited = config.clone();
        limited.retention_catalog_limits = limits;
        assert_quota(Database::open(limited).unwrap_err());
        assert_eq!(reclamation::disk_files(root.path()), before);
    }
    let db = Database::open(config).unwrap();
    assert_eq!(db.state.read().unwrap().commit_seq, 3);
    db.verify().unwrap();
}

#[test]
fn replay_old_transient_peak_then_seal_current_policy_for_verify_restart_and_backup() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("bounded-retention-backup");
    let mut config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    seed(&db);
    for generation in 1..=2 {
        register(&db, generation);
    }
    for generation in 1..=2 {
        commit(
            &db,
            &format!("limits-fail-{generation}"),
            IntegrationOperation::FailRetentionGeneration {
                generation,
                failure_code: "BUILD_FAILED".into(),
            },
        );
    }
    commit(
        &db,
        "limits-discard",
        IntegrationOperation::DiscardFailedRetentionGenerations {
            discard: RetentionFailedDiscard {
                generations: vec![Generation(1), Generation(2)],
                commit_seq: CommitSeq(6),
            },
        },
    );
    db.checkpoint().unwrap();
    drop(db);
    config.retention_catalog_limits = RetentionCatalogLimits {
        maximum_history_generations: 3,
        maximum_live_generations: 1,
        maximum_building_generations: 1,
        maximum_provider_config_bytes: building(1, 1).provider_config.len() as u64 * 3,
    };
    let db = Database::open(config.clone()).unwrap();
    assert_eq!(
        db.state.read().unwrap().catalog.retention_catalog.limits(),
        config.retention_catalog_limits
    );
    db.verify().unwrap();
    register(&db, 3);
    assert_quota(
        attempt(
            &db,
            "sealed-quota-denied",
            IntegrationOperation::RegisterRetentionGeneration {
                generation: building(4, 1),
            },
        )
        .unwrap_err(),
    );
    let manifest = db.backup(&backup).unwrap();
    assert_eq!(manifest.commit_seq, 7);
    drop(db);
    let db = Database::open(config.clone()).unwrap();
    db.verify().unwrap();
    assert_eq!(db.metrics().unwrap().retention_catalog.total, 3);
    assert_eq!(db.metrics().unwrap().retention_catalog.counts.reclaimed, 2);
    config.data_dir = backup;
    let restored = Database::open(config).unwrap();
    restored.verify().unwrap();
    assert_eq!(
        restored
            .metrics()
            .unwrap()
            .retention_catalog
            .counts
            .building,
        1
    );
}

#[test]
fn invalid_embedded_policy_never_creates_database_directory() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let path = parent.path().join("must-not-be-created");
    let mut config = test_config::bounded_database_fixture(&path);
    config
        .retention_catalog_limits
        .maximum_provider_config_bytes = 0;
    let error = Database::open(config).unwrap_err();
    assert!(
        matches!(error, Error::InvalidInput(ref message) if message.contains("INVALID_RETENTION_CATALOG_LIMITS")),
        "{error:?}"
    );
    assert!(!path.exists());
}

#[test]
fn actual_verify_stream_refuses_over_limit_final_head_without_mutating_live_catalog() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    seed(&db);
    register(&db, 1);
    register(&db, 2);
    let (expected, memory) = {
        let wal = db.wal.lock().unwrap();
        (wal.snapshot(), wal.recovery_memory().clone())
    };
    config.retention_catalog_limits.maximum_building_generations = 1;
    let before = db.metrics().unwrap().retention_catalog;
    assert_quota(
        recovery::verify_stream(
            &config,
            &expected,
            recovery::VerifyResources {
                storage: &db.storage,
                catalog_memory: db.resource_governor.retained_memory(),
                device_io: db.resource_governor.device_io(),
                recovery_memory: &memory,
                page_codecs: &db.page_codecs,
                namespace_counters: Some(&db.recovery_pack_namespace),
                consolidation_replay_memory: &db.memory_consolidation_replay_memory,
            },
            None,
        )
        .unwrap_err(),
    );
    assert_eq!(db.metrics().unwrap().retention_catalog, before);
    assert!(db.is_ready());
    db.verify().unwrap();
}

#[test]
fn actual_ready_wal_replaces_building_at_exact_historical_capacity() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.retention_catalog_limits = RetentionCatalogLimits {
        maximum_history_generations: 1,
        maximum_live_generations: 1,
        maximum_building_generations: 1,
        maximum_provider_config_bytes: building(1, 1).provider_config.len() as u64,
    };
    let db = Database::open(config).unwrap();
    seed(&db);
    register(&db, 1);
    commit(
        &db,
        "limits-ready",
        IntegrationOperation::PublishRetentionGeneration {
            generation: ready(1, 1, 1),
        },
    );
    let summary = db.metrics().unwrap().retention_catalog;
    assert_eq!(summary.total, 1);
    assert_eq!(summary.counts.building, 0);
    assert_eq!(summary.counts.ready, 1);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 3);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(3));
}

#[test]
fn replay_catalog_cannot_escape_before_final_policy_admission() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let limits = RetentionCatalogLimits::default();
    let mut state = State::for_retention_recovery(
        &parent,
        limits,
        parent.usage().limit,
        cognivium_hook_ir::TrustedKeys::default(),
        None,
    )
    .unwrap();
    let escaped = state.catalog.retention_catalog.clone();
    assert!(state.finish_retention_recovery(limits).is_err());
    drop(escaped);
    state.finish_retention_recovery(limits).unwrap();
    assert_eq!(state.catalog.retention_catalog.limits(), limits);
}
