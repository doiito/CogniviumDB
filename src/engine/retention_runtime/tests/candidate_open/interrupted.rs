//! Native consumer of recovery; this is not a public lifecycle endpoint.
use super::*;
use cognivium_common::SharedResourceBudget;
use cognivium_index_api::ArtifactStore;
use cognivium_retention_api::source::RetentionGenerationSource;
use cognivium_retention_runtime::PreparedRetentionBuild;

fn prepare(
    registry: &RetentionFactoryRegistry,
    building: &RetentionGenerationRecord,
    seed: &ArtifactManifestSeed,
    source: Arc<dyn RetentionGenerationSource>,
    verification: SharedResourceBudget,
    deadline: Deadline,
) -> PreparedRetentionBuild {
    registry
        .prepare_build(
            RetentionBuildRequest {
                descriptor: &building.descriptor,
                provider_config: &building.provider_config,
                seed,
                source,
                delta: RetentionRuntimeConfig::default().delta(),
                limits: RetentionBuildLimits {
                    maximum_workspace_bytes: 4 * 1024 * 1024 * 1024,
                    maximum_external_scratch_bytes: 1024 * 1024 * 1024,
                    maximum_combined_device_bytes: 5 * 1024 * 1024 * 1024,
                    maximum_operation_memory_bytes: 512 * 1024 * 1024,
                },
                deadline,
            },
            verification,
        )
        .unwrap()
}

#[test]
fn actual_building_interruption_rebuilds_frozen_source_then_ready_survives_backup_and_restart() {
    let root = persistent_directory();
    let backups = persistent_directory();
    let backup = backups.path().join("recovered-ready");
    let mut config = DatabaseConfig::new(root.path());
    config.index_artifact_emergency_reserve_bytes = 0;
    let db = Database::open(config.clone()).unwrap();
    db.upsert_resource("tenant", "seed", &artifact_request("original", 5000))
        .unwrap();
    assert_eq!(db.metrics().unwrap().commit_seq, 1);
    let memory = db.resource_governor.retained_memory().clone();
    let build_registry = registry(&db, &memory);
    let deadline = Deadline::after(Duration::from_secs(30));
    let io = db
        .resource_governor
        .device_io()
        .observe_scoped_operation(
            &memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 2 * 1024 * 1024 * 1024,
                maximum_metadata_operations: 100_000,
            },
            deadline,
        )
        .unwrap();
    let ready = io
        .run(|| {
            let source = capture_authority_retention_source(
                &db.storage,
                1,
                &memory,
                deadline,
                crate::engine::retention_projection::capture::test_source_work(&memory, deadline),
            )
            .unwrap();
            let original_authority = source.authority().clone();
            let options = bounded_options(1);
            let bound = build_registry
                .bind_configuration(RetentionBindRequest {
                    provider: &ProviderId::parse("retention.paged").unwrap(),
                    generation: Generation(7),
                    base_seq: CommitSeq(1),
                    options: &options,
                    delta: RetentionRuntimeConfig::default().delta(),
                    deadline,
                })
                .unwrap();
            let building = RetentionGenerationRecord {
                descriptor: bound.descriptor().clone(),
                provider_config: bound.provider_config().to_vec(),
                state: RetentionLifecycleState::Building,
                target_seq: CommitSeq(1),
                watermark: RetentionWatermark {
                    base_seq: CommitSeq(0),
                    delta_seq: CommitSeq(0),
                },
                artifact: None,
                activated_at: None,
                retired_at: None,
                reclaimed_at: None,
                failure_code: None,
            };
            let seed = ArtifactManifestSeed {
                format: FormatVersion {
                    major: building.descriptor.format.major,
                    minor: building.descriptor.format.minor,
                },
                key: ArtifactKey {
                    index_id: IndexId::parse("retention").unwrap(),
                    generation: Generation(7),
                },
                provider: building.descriptor.provider.clone(),
                descriptor_digest: building.descriptor.canonical_digest(),
                config_digest: building.descriptor.config_digest.clone(),
                watermark: IndexWatermark {
                    base_seq: CommitSeq(1),
                    delta_seq: CommitSeq(1),
                    schema_generation: Generation(1),
                    policy_generation: Generation(1),
                },
            };
            assert_eq!(
                commit_catalog(
                    &db,
                    "interrupted-register",
                    IntegrationOperation::RegisterRetentionGeneration {
                        generation: building.clone(),
                    }
                ),
                2
            );
            let verification = SharedResourceBudget::new(
                ResourceBudget::new(100_000, 2 * 1024 * 1024 * 1024, deadline),
                &memory,
            )
            .unwrap();
            let published = prepare(
                &build_registry,
                &building,
                &seed,
                source.clone(),
                verification.clone(),
                deadline,
            )
            .publish_and_open(&db.artifact_store)
            .unwrap();
            let original_manifest = published.manifest().clone();
            drop(published); // Loss of volatile receipt; no process-crash claim.
            assert_eq!(catalog_record(&db, 7), building);
            // A later authority commit must not silently replace the pinned source.
            db.upsert_resource("tenant", "later", &artifact_request("later", 6000))
                .unwrap();
            assert_eq!(db.storage.head().unwrap(), CommitSeq(3));
            let prepared = prepare(
                &build_registry,
                &building,
                &seed,
                source.clone(),
                verification.clone(),
                deadline,
            );
            assert_eq!(prepared.plan().authority, original_authority);
            let before = verification.snapshot().unwrap();
            let receipt = {
                let _guard = db.lock_commit().unwrap();
                assert_eq!(catalog_record(&db, 7), building);
                assert!(
                    db.integration_replay("system", "interrupted-ready")
                        .unwrap()
                        .is_none()
                );
                prepared
                    .quarantine_interrupted_publication(&db.artifact_store)
                    .unwrap()
            };
            assert!(receipt.moved_bytes > original_manifest.body.total_bytes);
            assert_eq!(catalog_record(&db, 7), building);
            assert_eq!(db.wal.lock().unwrap().snapshot().head, 3);
            assert!(!db.artifact_store.contains(&seed.key).unwrap());
            let after = verification.snapshot().unwrap();
            assert_eq!(before.remaining_candidates - after.remaining_candidates, 1);
            assert!(after.remaining_io_bytes < before.remaining_io_bytes);
            assert_eq!(after.deadline, deadline);
            let rebuilt = prepared.publish_and_open(&db.artifact_store).unwrap();
            assert_eq!(rebuilt.manifest(), &original_manifest);
            assert_eq!(rebuilt.proof().authority, original_authority);
            assert!(rebuilt.opened().verification.full_artifact);
            assert_eq!(source.authority(), &original_authority);
            let mut ready = building;
            ready.state = RetentionLifecycleState::Ready;
            ready.watermark = RetentionWatermark {
                base_seq: CommitSeq(1),
                delta_seq: CommitSeq(1),
            };
            ready.artifact = Some(RetentionArtifactBinding {
                encryption: None,
                manifest_digest: rebuilt.manifest().manifest_digest.clone(),
                total_bytes: rebuilt.manifest().body.total_bytes,
                verification: rebuilt.proof().verification,
                authority: rebuilt.proof().authority.clone(),
                publication_digest: rebuilt.proof().publication_digest.clone(),
            });
            assert_eq!(
                commit_catalog(
                    &db,
                    "interrupted-ready",
                    IntegrationOperation::PublishRetentionGeneration {
                        generation: ready.clone(),
                    }
                ),
                4
            );
            assert_eq!(catalog_record(&db, 7), ready);
            Ok(ready)
        })
        .unwrap();
    let receipt = io.seal().unwrap();
    assert!(receipt.completed_write_bytes > 0 && receipt.metadata_operations > 0);
    drop(io);
    assert_eq!(db.backup(&backup).unwrap().commit_seq, 4);
    db.checkpoint().unwrap();
    drop(build_registry);
    drop(db);
    assert_eq!(memory.usage().used, 0);
    let reopened = Database::open(config).unwrap();
    let restored = Database::open(DatabaseConfig::new(backup)).unwrap();
    for database in [&reopened, &restored] {
        assert!(database.is_ready());
        assert_eq!(database.storage.head().unwrap(), CommitSeq(4));
        assert_eq!(catalog_record(database, 7), ready);
        let binding = ready.artifact.as_ref().unwrap();
        let range = database
            .artifact_store
            .open_range(
                &ArtifactKey {
                    index_id: IndexId::parse("retention").unwrap(),
                    generation: Generation(7),
                },
                &binding.manifest_digest,
            )
            .unwrap();
        assert_eq!(range.manifest.body.total_bytes, binding.total_bytes);
        assert_eq!(range.manifest.body.files.len(), 8);
        drop(range);
        let parent = database.resource_governor.retained_memory();
        let registry = registry(database, parent);
        assert_isolated_open(database, &registry, &ready, RetentionOpenState::Ready);
    }
}
