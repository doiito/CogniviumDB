use super::*;
use crate::engine::retention_runtime::open::{RetentionCandidateRequest, open_candidate};
use cognivium_retention_catalog::RetentionOpenState;
use cognivium_retention_runtime::{
    RetentionBindRequest, RetentionBuildLimits, RetentionBuildRequest, RetentionFactoryRegistry,
    RetentionFactoryRegistryBuilder,
};

mod interrupted;
mod reclamation;

#[test]
fn encrypted_physical_binding_is_refused_before_plaintext_open_or_parent_admission() {
    let root = persistent_directory();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let runtime = runtime(&memory);
    let mut record = active_catalog(PageCodecKey::raw())
        .active()
        .unwrap()
        .unwrap();
    let before_memory = memory.usage();
    let before_reads = store.range_read_snapshot();
    for version in [1, 2] {
        record.artifact.as_mut().unwrap().encryption = Some(Box::new(
            cognivium_retention_catalog::RetentionArtifactEncryption {
                format_version: version,
                encrypted_manifest_digest: Digest::blake3(b"original-encrypted-binding"),
            },
        ));
        let mut budget = ResourceBudget::new(
            100_000,
            1024 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        );
        let original = (
            budget.remaining_candidates(),
            budget.remaining_io_bytes(),
            budget.deadline(),
        );
        let error = open_candidate(
            RetentionCandidateRequest {
                record: &record,
                expected: RetentionOpenState::Active,
                durable_head: CommitSeq(2),
                config: RetentionRuntimeConfig::default(),
            },
            &store,
            &NeverAuthority,
            runtime.factory_registry(),
            &mut budget,
        )
        .unwrap_err();
        assert!(matches!(error, crate::Error::Corruption { ref reason, .. }
            if reason.contains("RETENTION_ENCRYPTED_ARTIFACT_REQUIRED")));
        assert_eq!(
            (
                budget.remaining_candidates(),
                budget.remaining_io_bytes(),
                budget.deadline()
            ),
            original
        );
        assert_eq!(memory.usage(), before_memory);
        assert_eq!(store.range_read_snapshot(), before_reads);
    }
}

pub(in crate::engine) fn bounded_options(base_seq: u64) -> Vec<u8> {
    use cognivium_retention_paged::factory::{
        PagedRetentionOptions, RetentionDataOptions, RetentionLocatorOptions, RetentionTreeOptions,
    };
    // Reuse the existing bounded four-table fixture without encoding server identity.
    let table = table_config(RetentionTable::Schedule, PageCodecKey::lz4_fast(), base_seq);
    serde_json::to_vec(&PagedRetentionOptions {
        data: RetentionDataOptions {
            target_decoded_page_bytes: table.data.target_decoded_page_bytes,
            codec: table.data.codec,
            page_limits: table.data.page_limits,
            maximum_pages: table.data.maximum_pages,
            maximum_records: table.data.maximum_records,
            maximum_file_bytes: table.data.maximum_file_bytes,
        },
        tree: RetentionTreeOptions {
            node_limits: table.tree.node_limits,
            maximum_levels: table.tree.maximum_levels,
            maximum_nodes: table.tree.maximum_nodes,
            maximum_file_bytes: table.tree.maximum_file_bytes,
        },
        locator: RetentionLocatorOptions {
            target_block_bytes: table.scratch.target_block_bytes,
            maximum_block_bytes: table.scratch.maximum_block_bytes,
            maximum_locators_per_block: table.scratch.maximum_locators_per_block,
            maximum_file_bytes: table.scratch.maximum_file_bytes,
        },
        ..PagedRetentionOptions::default()
    })
    .unwrap()
}

pub(in crate::engine) fn registry(
    db: &Database,
    memory: &SharedMemoryBudget,
) -> RetentionFactoryRegistry {
    let codecs = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
    let resources =
        cognivium_retention_paged::provider::PagedRetentionResources::new(memory.clone(), codecs)
            .unwrap();
    let factory = cognivium_retention_paged::factory::PagedRetentionFactory::new(resources)
        .unwrap()
        .with_build_services(
            cognivium_retention_paged::factory::PagedRetentionBuildServices {
                scratch: db.projection_migration.as_ref().unwrap().scratch().clone(),
                policies: sort_policies(),
                locator_reads: LocatorScratchReadLimits {
                    maximum_read_calls: 100_000,
                    maximum_read_bytes: 1024 * 1024 * 1024,
                },
                emergency_reserve_bytes: 0,
                source_recovery: cognivium_retention_paged::factory::RetentionBuildSourceRecovery::FixedAuthorityRestart,
            },
        )
        .unwrap();
    let mut builder = RetentionFactoryRegistryBuilder::new(memory).unwrap();
    builder.register(Arc::new(factory)).unwrap();
    builder.freeze()
}

pub(in crate::engine) fn build_ready(
    db: &Database,
    registry: &RetentionFactoryRegistry,
    generation: u64,
) -> RetentionGenerationRecord {
    let head = db.metrics().unwrap().commit_seq;
    let deadline = Deadline::after(Duration::from_secs(30));
    let memory = registry.memory();
    let io = db
        .resource_governor
        .device_io()
        .observe_scoped_operation(
            memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 2 * 1024 * 1024 * 1024,
                maximum_metadata_operations: 100_000,
            },
            deadline,
        )
        .unwrap();
    let record = io
        .run(|| {
            let source_work =
                crate::engine::retention_projection::capture::test_source_work(memory, deadline);
            let source = capture_authority_retention_source(
                &db.storage,
                head,
                memory,
                deadline,
                source_work,
            )
            .unwrap();
            let options = bounded_options(head);
            let bound = registry
                .bind_configuration(RetentionBindRequest {
                    provider: &ProviderId::parse("retention.paged").unwrap(),
                    generation: Generation(generation),
                    base_seq: CommitSeq(head),
                    options: &options,
                    delta: RetentionRuntimeConfig::default().delta(),
                    deadline,
                })
                .unwrap();
            let descriptor = bound.descriptor().clone();
            let provider_config = bound.provider_config().to_vec();
            let seed = ArtifactManifestSeed {
                format: FormatVersion {
                    major: descriptor.format.major,
                    minor: descriptor.format.minor,
                },
                key: ArtifactKey {
                    index_id: IndexId::parse("retention").unwrap(),
                    generation: Generation(generation),
                },
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor.canonical_digest(),
                config_digest: descriptor.config_digest.clone(),
                watermark: IndexWatermark {
                    base_seq: CommitSeq(head),
                    delta_seq: CommitSeq(head),
                    schema_generation: Generation(1),
                    policy_generation: Generation(1),
                },
            };
            let verification = cognivium_common::SharedResourceBudget::new(
                ResourceBudget::new(100_000, 2 * 1024 * 1024 * 1024, deadline),
                memory,
            )
            .unwrap();
            let prepared = registry
                .prepare_build(
                    RetentionBuildRequest {
                        descriptor: &descriptor,
                        provider_config: &provider_config,
                        seed: &seed,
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
                .unwrap();
            let published = prepared.publish_and_open(&db.artifact_store).unwrap();
            assert!(published.opened().verification.full_artifact);
            Ok(RetentionGenerationRecord {
                descriptor,
                provider_config,
                state: RetentionLifecycleState::Ready,
                target_seq: CommitSeq(head),
                watermark: RetentionWatermark {
                    base_seq: CommitSeq(head),
                    delta_seq: CommitSeq(head),
                },
                artifact: Some(RetentionArtifactBinding {
                    encryption: None,
                    manifest_digest: published.manifest().manifest_digest.clone(),
                    total_bytes: published.manifest().body.total_bytes,
                    verification: published.proof().verification,
                    authority: published.proof().authority.clone(),
                    publication_digest: published.proof().publication_digest.clone(),
                }),
                activated_at: None,
                retired_at: None,
                reclaimed_at: None,
                failure_code: None,
            })
        })
        .unwrap();
    let receipt = io.seal().unwrap();
    assert!(receipt.completed_write_bytes > 0 && receipt.metadata_operations > 0);
    record
}

fn catalog_record(db: &Database, generation: u64) -> RetentionGenerationRecord {
    db.state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(generation))
        .unwrap()
        .unwrap()
}

fn observe_candidate(
    db: &Database,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> cognivium_resource_governor::DeviceIoScopedOperation {
    db.resource_governor
        .device_io()
        .observe_scoped_operation(
            memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024 * 1024,
                maximum_metadata_operations: 100_000,
            },
            deadline,
        )
        .unwrap()
}

fn assert_isolated_open(
    db: &Database,
    registry: &RetentionFactoryRegistry,
    record: &RetentionGenerationRecord,
    role: RetentionOpenState,
) {
    let head = db.metrics().unwrap().commit_seq;
    let wal_head = db.wal.lock().unwrap().snapshot().head;
    let before_catalog = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .records()
        .unwrap();
    let before_runtime = db.retention_runtime.snapshot().unwrap();
    let baseline_memory = registry.memory().usage().used;
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut budget = ResourceBudget::new(100_000, 1024 * 1024 * 1024, deadline);
    budget.consume_candidates(3).unwrap();
    budget.consume_io(17).unwrap();
    let original = (budget.remaining_candidates(), budget.remaining_io_bytes());
    let opened = open_candidate(
        RetentionCandidateRequest {
            record,
            expected: role,
            durable_head: CommitSeq(head),
            config: RetentionRuntimeConfig::default(),
        },
        &db.artifact_store,
        &db.storage,
        registry,
        &mut budget,
    )
    .unwrap();
    assert_eq!(opened.catalog_record, *record);
    assert_eq!(opened.durable_head, CommitSeq(head));
    assert!(opened.verification.full_artifact && opened.verification.checked_bytes > 0);
    assert_eq!(opened.provider.watermark().delta_seq, CommitSeq(head));
    assert_eq!(opened.catch_up.applied_commits, head - record.target_seq.0);
    assert_eq!(budget.deadline(), deadline);
    assert!(budget.remaining_candidates() < original.0);
    assert!(budget.remaining_io_bytes() < original.1);
    let mut query = ResourceBudget::new(100, 64 * 1024 * 1024, deadline);
    assert_eq!(
        opened
            .provider
            .due_artifacts(
                &TenantId::parse("tenant").unwrap(),
                5000,
                None,
                10,
                &mut query
            )
            .unwrap()
            .len(),
        1
    );
    let last_owner = opened.provider.clone();
    drop(opened);
    assert!(registry.memory().usage().used > baseline_memory);
    drop(last_owner);
    assert_eq!(registry.memory().usage().used, baseline_memory);
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .records()
            .unwrap(),
        before_catalog
    );
    assert_eq!(db.retention_runtime.snapshot().unwrap(), before_runtime);
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, wal_head);
}

fn assert_limited_failures(
    db: &Database,
    registry: &RetentionFactoryRegistry,
    record: &RetentionGenerationRecord,
) {
    let head = db.metrics().unwrap().commit_seq;
    let wal_head = db.wal.lock().unwrap().snapshot().head;
    let before_runtime = db.retention_runtime.snapshot().unwrap();
    let baseline_memory = registry.memory().usage().used;
    let deadline = Deadline::after(Duration::from_secs(30));
    for (candidates, bytes) in [(0, 1024 * 1024 * 1024), (100_000, 0)] {
        let mut budget = ResourceBudget::new(candidates, bytes, deadline);
        let error = open_candidate(
            RetentionCandidateRequest {
                record,
                expected: RetentionOpenState::Ready,
                durable_head: CommitSeq(head),
                config: RetentionRuntimeConfig::default(),
            },
            &db.artifact_store,
            &db.storage,
            registry,
            &mut budget,
        )
        .unwrap_err();
        assert!(matches!(error, crate::Error::Backpressure { .. }));
        assert!(budget.remaining_candidates() <= candidates);
        assert!(budget.remaining_io_bytes() <= bytes);
        assert_eq!(budget.deadline(), deadline);
        assert_eq!(registry.memory().usage().used, baseline_memory);
    }
    let memory = registry.memory();
    let observer = observe_candidate(db, memory, deadline);
    let pressure = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    let mut budget = ResourceBudget::new(100_000, 1024 * 1024 * 1024, deadline);
    let error = observer
        .run(|| {
            Ok(open_candidate(
                RetentionCandidateRequest {
                    record,
                    expected: RetentionOpenState::Ready,
                    durable_head: CommitSeq(head),
                    config: RetentionRuntimeConfig::default(),
                },
                &db.artifact_store,
                &db.storage,
                registry,
                &mut budget,
            ))
        })
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, crate::Error::Backpressure { .. }));
    let receipt = observer.seal().unwrap();
    assert_eq!(receipt.metadata_operations, 0);
    assert_eq!(receipt.admitted_data_bytes, 0);
    drop(pressure);
    drop(observer);
    assert_eq!(memory.usage().used, baseline_memory);
    assert_eq!(catalog_record(db, record.descriptor.generation.0), *record);
    assert_eq!(db.retention_runtime.snapshot().unwrap(), before_runtime);
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, wal_head);
}

#[test]
fn actual_ready_and_retired_open_without_forging_active_or_mutating_catalog_runtime_or_wal() {
    let root = persistent_directory();
    let mut config = DatabaseConfig::new(root.path());
    config.index_artifact_emergency_reserve_bytes = 0;
    let db = Database::open(config).unwrap();
    db.upsert_resource(
        "tenant",
        "candidate-artifact",
        &artifact_request("artifact", 5000),
    )
    .unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let registry = registry(&db, &memory);
    let first = build_ready(&db, &registry, 7);
    assert_eq!(
        commit_catalog(
            &db,
            "candidate-ready-7",
            IntegrationOperation::PublishRetentionGeneration { generation: first }
        ),
        2
    );
    let ready = catalog_record(&db, 7);
    assert!(ready.activated_at.is_none());
    assert_limited_failures(&db, &registry, &ready);
    assert_isolated_open(&db, &registry, &ready, RetentionOpenState::Ready);
    assert_eq!(
        commit_catalog(
            &db,
            "candidate-activate-7",
            IntegrationOperation::ActivateRetentionGeneration {
                activation: RetentionActivation {
                    previous: None,
                    current: Generation(7),
                    commit_seq: CommitSeq(3),
                    verified_through: CommitSeq(3)
                },
            }
        ),
        3
    );
    let active = catalog_record(&db, 7);
    assert_isolated_open(&db, &registry, &active, RetentionOpenState::Active);
    let second = build_ready(&db, &registry, 8);
    assert_eq!(
        commit_catalog(
            &db,
            "candidate-ready-8",
            IntegrationOperation::PublishRetentionGeneration { generation: second }
        ),
        4
    );
    assert_eq!(
        commit_catalog(
            &db,
            "candidate-activate-8",
            IntegrationOperation::ActivateRetentionGeneration {
                activation: RetentionActivation {
                    previous: Some(Generation(7)),
                    current: Generation(8),
                    commit_seq: CommitSeq(5),
                    verified_through: CommitSeq(5)
                },
            }
        ),
        5
    );
    let retired = catalog_record(&db, 7);
    assert_eq!(retired.activated_at, Some(CommitSeq(3)));
    assert_eq!(retired.retired_at, Some(CommitSeq(5)));
    assert_isolated_open(&db, &registry, &retired, RetentionOpenState::Retired);
    drop(registry);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn invalid_candidate_and_caller_envelope_reject_before_any_device_io_or_memory_admission() {
    let root = persistent_directory();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let registry = registry(&db, &memory);
    let active = active_catalog(PageCodecKey::raw())
        .active()
        .unwrap()
        .unwrap();
    let config = RetentionRuntimeConfig::default();
    let before_head = db.metrics().unwrap().commit_seq;
    let before_memory = memory.usage().used;
    let observer = observe_candidate(&db, &memory, Deadline::after(Duration::from_secs(30)));
    let baseline_memory = memory.usage();
    for role in [RetentionOpenState::Ready, RetentionOpenState::Retired] {
        let mut budget = ResourceBudget::new(
            100_000,
            1024 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        );
        assert!(
            observer
                .run(|| Ok(open_candidate(
                    RetentionCandidateRequest {
                        record: &active,
                        expected: role,
                        durable_head: CommitSeq(2),
                        config
                    },
                    &db.artifact_store,
                    &db.storage,
                    &registry,
                    &mut budget
                )))
                .unwrap()
                .is_err()
        );
        assert_eq!(budget.remaining_candidates(), 100_000);
        assert_eq!(budget.remaining_io_bytes(), 1024 * 1024 * 1024);
    }
    for mut budget in [
        ResourceBudget::new(
            config.open_candidate_budget + 1,
            1024,
            Deadline::after(Duration::from_secs(30)),
        ),
        ResourceBudget::new(
            100,
            config.open_io_budget_bytes + 1,
            Deadline::after(Duration::from_secs(30)),
        ),
        ResourceBudget::new(100, 1024, Deadline::unbounded()),
        ResourceBudget::new(100, 1024, Deadline::after(Duration::ZERO)),
    ] {
        let initial = (
            budget.remaining_candidates(),
            budget.remaining_io_bytes(),
            budget.deadline(),
        );
        assert!(
            observer
                .run(|| Ok(open_candidate(
                    RetentionCandidateRequest {
                        record: &active,
                        expected: RetentionOpenState::Active,
                        durable_head: CommitSeq(2),
                        config
                    },
                    &db.artifact_store,
                    &db.storage,
                    &registry,
                    &mut budget
                )))
                .unwrap()
                .is_err()
        );
        assert_eq!(
            (
                budget.remaining_candidates(),
                budget.remaining_io_bytes(),
                budget.deadline()
            ),
            initial
        );
    }
    let receipt = observer.seal().unwrap();
    assert_eq!(receipt.metadata_operations, 0);
    assert_eq!(receipt.admitted_data_bytes, 0);
    assert_eq!(memory.usage(), baseline_memory);
    drop(observer);
    assert_eq!(memory.usage().used, before_memory);
    assert_eq!(db.metrics().unwrap().commit_seq, before_head);
    assert!(db.retention_runtime.active_provider().unwrap().is_none());
}
