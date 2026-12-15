use std::collections::{BTreeMap, BTreeSet};

use cognivium_index_api::IndexWatermark;
use cognivium_retention_api::{
    RetentionAuthorityBinding, RetentionCapability, RetentionCapabilitySet, RetentionDescriptor,
    RetentionFormatVersion, RetentionVerificationReport, RetentionWatermark,
};

use super::*;

mod backup_inventory;
pub(in crate::engine) mod failed_discard;
mod limits;
mod public_read_foundation;
pub(in crate::engine) mod reclamation;
mod record_format;
mod resident_memory;
mod switch_admission;

fn descriptor(generation: u64, config: &[u8]) -> RetentionDescriptor {
    RetentionDescriptor {
        provider: ProviderId::parse("builtin.retention.paged").unwrap(),
        format: RetentionFormatVersion { major: 1, minor: 0 },
        generation: Generation(generation),
        capabilities: RetentionCapabilitySet {
            capabilities: BTreeSet::from([
                RetentionCapability::DueSchedule,
                RetentionCapability::ArtifactChunkReverseLookup,
                RetentionCapability::ArtifactEvidenceReverseLookup,
                RetentionCapability::EvidenceClaimReverseLookup,
                RetentionCapability::PersistentGeneration,
                RetentionCapability::FullArtifactScrub,
            ]),
        },
        config_digest: Digest::blake3(config),
    }
}

pub(in crate::engine) fn building(generation: u64, target: u64) -> RetentionGenerationRecord {
    let provider_config = br#"{"page_bytes":65536}"#.to_vec();
    RetentionGenerationRecord {
        descriptor: descriptor(generation, &provider_config),
        provider_config,
        state: RetentionLifecycleState::Building,
        target_seq: CommitSeq(target),
        watermark: RetentionWatermark {
            base_seq: CommitSeq(0),
            delta_seq: CommitSeq(0),
        },
        artifact: None,
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    }
}

pub(in crate::engine) fn ready(
    generation: u64,
    target: u64,
    delta: u64,
) -> RetentionGenerationRecord {
    let mut record = building(generation, target);
    record.state = RetentionLifecycleState::Ready;
    record.watermark = RetentionWatermark {
        base_seq: CommitSeq(target),
        delta_seq: CommitSeq(delta),
    };
    record.artifact = Some(RetentionArtifactBinding {
        encryption: None,
        manifest_digest: Digest::blake3(format!("manifest-{generation}").as_bytes()),
        total_bytes: 32_768,
        verification: RetentionVerificationReport {
            checked_artifacts: 2,
            checked_dependencies: 3,
            checked_pages: 8,
            checked_bytes: 32_768,
            full_artifact: true,
        },
        authority: RetentionAuthorityBinding {
            head: target,
            source_digest: Digest::blake3(format!("authority-{target}").as_bytes()),
        },
        publication_digest: Digest::blake3(format!("publication-{generation}").as_bytes()),
    });
    record
}

pub(in crate::engine) fn ready_with_artifact(
    db: &Database,
    generation: u64,
    target: u64,
    delta: u64,
) -> RetentionGenerationRecord {
    let mut record = ready(generation, target, delta);
    let seed = ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 0 },
        key: ArtifactKey {
            index_id: IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID).unwrap(),
            generation: Generation(generation),
        },
        provider: record.descriptor.provider.clone(),
        descriptor_digest: record.descriptor.canonical_digest(),
        config_digest: record.descriptor.config_digest.clone(),
        watermark: IndexWatermark {
            base_seq: CommitSeq(target),
            delta_seq: CommitSeq(delta),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    };
    let manifest = db
        .artifact_store
        .publish(
            seed,
            BTreeMap::from([(
                "fixture.bin".into(),
                format!("generation-{generation}").into_bytes(),
            )]),
        )
        .unwrap();
    let binding = record.artifact.as_mut().unwrap();
    binding.manifest_digest = manifest.manifest_digest;
    binding.total_bytes = manifest.body.total_bytes;
    record
}

pub(in crate::engine) fn commit(
    db: &Database,
    key: &str,
    operation: IntegrationOperation,
) -> ManagedWriteResponse {
    let _guard = db.lock_commit().unwrap();
    db.commit_integration(
        "system",
        key,
        operation,
        "retention.catalog.test",
        "",
        "retention-catalog",
        1,
    )
    .unwrap()
}

fn assert_recovered_catalog(db: &Database) {
    let state = db.state.read().unwrap();
    let catalog = &state.catalog.retention_catalog;
    let active = catalog.active().unwrap().unwrap();
    assert_eq!(active.descriptor.generation, Generation(1));
    assert_eq!(active.watermark.delta_seq, CommitSeq(8));
    let reclaimed = catalog.get(Generation(2)).unwrap().unwrap();
    assert_eq!(reclaimed.state, RetentionLifecycleState::Reclaimed);
    assert_eq!(reclaimed.reclaimed_at, Some(CommitSeq(9)));
    let failed = catalog.get(Generation(3)).unwrap().unwrap();
    assert_eq!(failed.state, RetentionLifecycleState::Failed);
    assert_eq!(failed.failure_code.as_deref(), Some("BUILD_IO"));
    let summary = catalog.summary().unwrap();
    assert_eq!(summary.revision, 9);
    assert_eq!(summary.total, 3);
    assert_eq!(
        summary.counts,
        cognivium_retention_catalog::RetentionLifecycleCounts {
            active: 1,
            reclaimed: 1,
            failed: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        summary.referenced_artifact_bytes,
        active.artifact.as_ref().unwrap().total_bytes
    );
    assert_eq!(state.commit_seq, 11);
}

#[test]
fn durable_catalog_events_survive_checkpoint_tail_restart_and_backup() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("retention-catalog-backup");
    let config = test_config::bounded_database_fixture(directory.path());
    let db = Database::open(config.clone()).unwrap();
    db.ingest("tenant-a", "base", super::tests::input())
        .unwrap();

    commit(
        &db,
        "ready-1",
        IntegrationOperation::PublishRetentionGeneration {
            generation: ready_with_artifact(&db, 1, 1, 1),
        },
    );
    commit(
        &db,
        "activate-1",
        IntegrationOperation::ActivateRetentionGeneration {
            activation: RetentionActivation {
                previous: None,
                current: Generation(1),
                commit_seq: CommitSeq(3),
                verified_through: CommitSeq(3),
            },
        },
    );
    let runtime_failure = db.metrics().unwrap();
    assert_eq!(
        runtime_failure.retention_runtime.phase,
        RetentionRuntimePhase::Fenced
    );
    assert_eq!(
        runtime_failure.retention_runtime.last_error_code.as_deref(),
        Some("RETENTION_RUNTIME_CORRUPTION")
    );
    assert!(!runtime_failure.ready);
    drop(db);
    let db = Database::open(config.clone()).unwrap();
    db.ingest("tenant-a", "unrelated", super::tests::input())
        .unwrap();
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .active()
            .unwrap()
            .unwrap()
            .watermark
            .delta_seq,
        CommitSeq(3)
    );
    db.checkpoint().unwrap();

    commit(
        &db,
        "building-2",
        IntegrationOperation::RegisterRetentionGeneration {
            generation: building(2, 4),
        },
    );
    commit(
        &db,
        "ready-2",
        IntegrationOperation::PublishRetentionGeneration {
            generation: ready_with_artifact(&db, 2, 4, 4),
        },
    );
    commit(
        &db,
        "activate-2",
        IntegrationOperation::ActivateRetentionGeneration {
            activation: RetentionActivation {
                previous: Some(Generation(1)),
                current: Generation(2),
                commit_seq: CommitSeq(7),
                verified_through: CommitSeq(7),
            },
        },
    );
    drop(db);
    let db = Database::open(config.clone()).unwrap();
    commit(
        &db,
        "rollback-1",
        IntegrationOperation::RollbackRetentionGeneration {
            activation: RetentionActivation {
                previous: Some(Generation(2)),
                current: Generation(1),
                commit_seq: CommitSeq(8),
                verified_through: CommitSeq(8),
            },
        },
    );
    drop(db);
    let db = Database::open(config.clone()).unwrap();
    commit(
        &db,
        "reclaim-2",
        IntegrationOperation::ReclaimRetentionGenerations {
            reclamation: RetentionReclamation {
                generations: vec![Generation(2)],
                commit_seq: CommitSeq(9),
            },
        },
    );
    commit(
        &db,
        "building-3",
        IntegrationOperation::RegisterRetentionGeneration {
            generation: building(3, 9),
        },
    );
    commit(
        &db,
        "failed-3",
        IntegrationOperation::FailRetentionGeneration {
            generation: 3,
            failure_code: "BUILD_IO".into(),
        },
    );
    assert_recovered_catalog(&db);
    let manifest = db.backup(&backup).unwrap();
    assert_eq!(manifest.commit_seq, 11);
    drop(db);

    let reopened = Database::open(config).unwrap();
    assert_recovered_catalog(&reopened);
    drop(reopened);
    let restored = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    assert_recovered_catalog(&restored);
}

#[test]
fn backup_rejects_a_catalog_bound_missing_retention_artifact() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent
        .path()
        .join("missing-retention-artifact-backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "base", super::tests::input())
        .unwrap();
    commit(
        &db,
        "ready-missing",
        IntegrationOperation::PublishRetentionGeneration {
            generation: ready(1, 1, 1),
        },
    );

    assert!(db.backup(&backup).is_err());
    assert!(!backup.exists());
}

#[test]
fn retention_event_validation_is_atomic_and_commit_bound() {
    let catalog = cognivium_retention_catalog::RetentionCatalog::default();
    let building = building(1, 1);
    retention_catalog::register(&catalog, &building, 2).unwrap();
    let mut changed = ready(1, 1, 1);
    changed.provider_config = b"{}".to_vec();
    changed.descriptor.config_digest = Digest::blake3(&changed.provider_config);
    assert!(retention_catalog::publish_ready(&catalog, &changed, 3).is_err());
    assert_eq!(catalog.get(Generation(1)).unwrap().unwrap(), building);

    let valid = ready(2, 1, 1);
    retention_catalog::publish_ready(&catalog, &valid, 3).unwrap();
    let wrong_commit = RetentionActivation {
        previous: None,
        current: Generation(2),
        commit_seq: CommitSeq(5),
        verified_through: CommitSeq(5),
    };
    assert!(retention_catalog::activate(&catalog, &wrong_commit, 4).is_err());
    assert!(catalog.active().unwrap().is_none());
    assert_eq!(
        catalog.get(Generation(2)).unwrap().unwrap().state,
        RetentionLifecycleState::Ready
    );
}
