//! Actual healthy paged runtime, not a forged Manifest/Catalog-only fixture.
use super::*;
use crate::engine::ArtifactReconcileReport;
use crate::model::ManagedWriteResponse;
use cognivium_index_api::ArtifactStore;

fn key(generation: u64) -> ArtifactKey {
    ArtifactKey {
        index_id: IndexId::parse("retention").unwrap(),
        generation: Generation(generation),
    }
}

fn reclaim(
    db: &Database,
    idempotency_key: &str,
) -> crate::Result<(ManagedWriteResponse, ArtifactReconcileReport)> {
    let _guard = db.lock_commit()?;
    let generations = [Generation(7), Generation(8)];
    let request =
        Digest::blake3(&serde_json::to_vec(&("retired-claim-test", generations)).unwrap()).value;
    if let Some(replay) = db.integration_replay_for_request("system", idempotency_key, &request)? {
        return Ok((replay, ArtifactReconcileReport::default()));
    }
    let state = db.state.read().unwrap();
    let seq = CommitSeq(state.commit_seq + 1);
    let reclamation = state
        .catalog
        .retention_catalog
        .prepare_reclamation(&generations, seq)
        .map_err(crate::engine::integration_corruption)?;
    drop(state);
    db.commit_integration_with_reclamation_receipt(
        "system",
        idempotency_key,
        request,
        IntegrationOperation::ReclaimRetentionGenerations { reclamation },
        "retention.reclaim",
        "retention.reclaimed",
        "retention-reclamation",
        2,
    )
}

fn assert_active(db: &Database, head: u64) {
    assert!(db.is_ready());
    let runtime = db.retention_runtime.snapshot().unwrap();
    assert_eq!(runtime.phase, crate::engine::RetentionRuntimePhase::Active);
    assert_eq!(runtime.generation, Some(9));
    assert_eq!(runtime.durable_head, Some(head));
    let active = db.retention_runtime.active_provider().unwrap().unwrap();
    assert_eq!(active.watermark().delta_seq, CommitSeq(head));
    let mut budget = ResourceBudget::new(
        100,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    assert_eq!(
        active
            .due_artifacts(
                &TenantId::parse("tenant").unwrap(),
                5000,
                None,
                10,
                &mut budget
            )
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn real_retired_batch_preserves_active_and_roundtrips_checkpoint_backup_replay() {
    let root = persistent_directory();
    let backups = persistent_directory();
    let backup = backups.path().join("after-reclaim");
    let mut config = DatabaseConfig::new(root.path());
    config.index_artifact_emergency_reserve_bytes = 0;
    let db = Database::open(config.clone()).unwrap();
    db.upsert_resource(
        "tenant",
        "retired-artifact",
        &artifact_request("artifact", 5000),
    )
    .unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let registry = registry(&db, &memory);
    for generation in 7..=9 {
        let record = build_ready(&db, &registry, generation);
        commit_catalog(
            &db,
            &format!("ready-{generation}"),
            IntegrationOperation::PublishRetentionGeneration { generation: record },
        );
        let seq = db.metrics().unwrap().commit_seq + 1;
        commit_catalog(
            &db,
            &format!("activate-{generation}"),
            IntegrationOperation::ActivateRetentionGeneration {
                activation: RetentionActivation {
                    previous: (generation > 7).then_some(Generation(generation - 1)),
                    current: Generation(generation),
                    commit_seq: CommitSeq(seq),
                    verified_through: CommitSeq(seq),
                },
            },
        );
    }
    assert_active(&db, 7);
    let retired = catalog_record(&db, 8);
    let digest = retired.artifact.unwrap().manifest_digest;
    let independent = LocalArtifactStore::open_with_governor(
        root.path().join("index-artifacts"),
        cognivium_resource_governor::DeviceIoGovernor::new(Default::default()).unwrap(),
    )
    .unwrap();
    let range = independent.open_range(&key(8), &digest).unwrap();
    let source = range.files.values().next().unwrap().source.clone();
    drop(range);
    drop(independent);
    let records = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .records()
        .unwrap();
    let disk = crate::engine::retention_catalog_tests::reclamation::disk_files(root.path());
    let error = reclaim(&db, "retired-retry").unwrap_err();
    assert!(
        matches!(error, crate::Error::Backpressure { code, .. } if code == "ARTIFACT_GENERATION_BUSY")
    );
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 7);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(7));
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
        crate::engine::retention_catalog_tests::reclamation::disk_files(root.path()),
        disk
    );
    assert_active(&db, 7);
    drop(
        db.artifact_store
            .open_range(
                &key(7),
                &catalog_record(&db, 7).artifact.unwrap().manifest_digest,
            )
            .unwrap(),
    );
    drop(source);
    let expected_bytes: u64 = [7, 8]
        .into_iter()
        .map(|generation| {
            let directory = root
                .path()
                .join("index-artifacts/generations")
                .join(format!(
                    "i-{}-g-{generation:020}",
                    Digest::blake3(b"retention").value
                ));
            std::fs::read_dir(directory)
                .unwrap()
                .map(|entry| entry.unwrap().metadata().unwrap().len())
                .sum::<u64>()
        })
        .sum();
    let (response, physical) = reclaim(&db, "retired-retry").unwrap();
    assert_eq!(response.commit_seq, 8);
    assert_eq!(physical.quarantined, 2);
    assert_eq!(physical.quarantined_bytes, expected_bytes);
    assert_eq!(physical.physical_pending, 0);
    assert!(!db.artifact_store.contains(&key(7)).unwrap());
    assert!(!db.artifact_store.contains(&key(8)).unwrap());
    assert!(db.artifact_store.contains(&key(9)).unwrap());
    assert_active(&db, 8);
    let (replay, repeated) = reclaim(&db, "retired-retry").unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, 8);
    assert_eq!(repeated.quarantined, 0);
    assert_eq!(repeated.quarantined_bytes, 0);
    assert_eq!(db.backup(&backup).unwrap().commit_seq, 8);
    db.checkpoint().unwrap();
    drop(registry);
    assert_eq!(memory.usage().used, 0);
    drop(db);
    let reopened = Database::open(config).unwrap();
    assert_active(&reopened, 8);
    assert!(
        reclaim(&reopened, "retired-retry")
            .unwrap()
            .0
            .idempotent_replay
    );
    let restored = Database::open(DatabaseConfig::new(backup)).unwrap();
    assert_active(&restored, 8);
    assert!(
        reclaim(&restored, "retired-retry")
            .unwrap()
            .0
            .idempotent_replay
    );
    for database in [&reopened, &restored] {
        assert!(!database.artifact_store.contains(&key(7)).unwrap());
        assert!(!database.artifact_store.contains(&key(8)).unwrap());
        assert!(database.artifact_store.contains(&key(9)).unwrap());
    }
}
