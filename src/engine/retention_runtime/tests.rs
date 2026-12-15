use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use cognivium_common::{Deadline, Digest, ResourceBudget, SharedMemoryBudget};
use cognivium_deletion_api::{
    DeletionDomain, DeletionProof, DeletionProofEvidence, DeletionProofKind, DeletionProofProvider,
    DeletionProofReceipt, DeletionProofRequest, acknowledge_domain,
};
use cognivium_external_sort::{DuplicatePolicy, SortPolicy};
use cognivium_index_api::{ArtifactKey, ArtifactManifestSeed, FormatVersion, IndexWatermark};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};
use cognivium_retention_api::{
    RetentionAuthorityBinding, RetentionCapability, RetentionCapabilitySet, RetentionDescriptor,
    RetentionFormatVersion, RetentionVerificationReport, RetentionWatermark,
};
use cognivium_retention_catalog::{
    RetentionActivation, RetentionArtifactBinding, RetentionCatalog, RetentionGenerationRecord,
    RetentionLifecycleState,
};
use cognivium_retention_paged::build::{
    LocatorScratchConfig, LocatorScratchReadLimits, RetentionExternalGenerationPolicies,
    RetentionGenerationBuildConfig, RetentionTableBuildConfig,
};
use cognivium_retention_paged::format::{
    DataConfig, DataReadLimits, NodeLimits, PageLimits, RetentionTable, TreeConfig, TreeReadLimits,
};
use cognivium_retention_paged::generation::{
    RetentionGenerationScrubConfig, RetentionRelationshipScrubConfig,
};
use cognivium_retention_paged::provider::{
    PagedRetentionProviderConfig, PagedRetentionQueryLimits,
};
use cognivium_retention_paged::query::RetentionRangeLimits;
use cognivium_storage_api::StorageEngine;
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId, TenantId};
use tower::ServiceExt;

use crate::engine::authority::{AuthorityReadSnapshot, AuthorityRepository};
use crate::engine::retention_projection::capture::capture_authority_retention_source;
use crate::engine::{Database, DatabaseConfig};
use crate::model::IntegrationOperation;
use crate::model::{ArtifactRetentionReapRequest, ResourcePayload, ResourceWriteRequest};

use super::{ActiveRetentionRuntime, RetentionRuntimeConfig};

mod build_diagnostics;
pub(in crate::engine) mod candidate_open;
mod operation_admission;

fn govern_deletion_over_http(
    db: Arc<Database>,
    deletion_id: &str,
    transition: &str,
    body: String,
) -> Vec<u8> {
    let keys = crate::api::ApiKeys::parse(
        "legal-primary=tenant|subject=legal-alice|allow=deletion.govern|policy_generation=7,legal-approval=tenant|subject=legal-bob|allow=deletion.govern|policy_generation=7",
    )
    .unwrap();
    let app = crate::api::router(db, keys, 64 * 1_024);
    let request = Request::builder()
        .method("POST")
        .uri(format!(
            "/v1/resources/deletions/{deletion_id}/hold/{transition}"
        ))
        .header("content-type", "application/json")
        .header("authorization", "Bearer legal-primary")
        .header(
            crate::api::APPROVAL_AUTHORIZATION_HEADER,
            "Bearer legal-approval",
        )
        .body(Body::from(body))
        .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        to_bytes(response.into_body(), 64 * 1_024)
            .await
            .unwrap()
            .to_vec()
    })
}

#[derive(Debug)]
struct NeverAuthority;

impl AuthorityRepository for NeverAuthority {
    fn capture_authority(&self, _: u64, _: u64) -> crate::Result<Box<dyn AuthorityReadSnapshot>> {
        panic!("authority must not be reached before retention open admission")
    }
}

#[derive(Debug)]
struct VerifiedTestCacheEpoch;

impl DeletionProofProvider for VerifiedTestCacheEpoch {
    fn provider_id(&self) -> ProviderId {
        ProviderId::parse("test.cache.v1").unwrap()
    }

    fn domain(&self) -> DeletionDomain {
        DeletionDomain::Cache
    }

    fn proof_kind(&self) -> DeletionProofKind {
        DeletionProofKind::CacheEpoch
    }

    fn verify(
        &self,
        request: &DeletionProofRequest<'_>,
    ) -> cognivium_common::Result<DeletionProofEvidence> {
        Ok(DeletionProofEvidence {
            deletion_id: request.record.deletion_id.clone(),
            target_digest: request.record.intent.targets.digest.clone(),
            proof: DeletionProof {
                kind: DeletionProofKind::CacheEpoch,
                through_commit_seq: request.authority_head,
                provider: "test.cache.v1".into(),
                digest: Digest::blake3(b"verified test cache epoch"),
            },
            receipt: DeletionProofReceipt {
                examined_candidates: 1,
                logical_read_bytes: 64,
                backend_read_calls: 1,
                physical_read_bytes: Some(0),
                physical_read_operations: Some(0),
                elapsed_micros: 1,
            },
        })
    }
}

#[derive(Debug)]
struct BlockingWalRetentionBoundary {
    entered: Arc<Barrier>,
    release: Arc<Barrier>,
}

impl DeletionProofProvider for BlockingWalRetentionBoundary {
    fn provider_id(&self) -> ProviderId {
        ProviderId::parse("test.wal.v1").unwrap()
    }

    fn domain(&self) -> DeletionDomain {
        DeletionDomain::WalPitr
    }

    fn proof_kind(&self) -> DeletionProofKind {
        DeletionProofKind::WalRetentionBoundary
    }

    fn verify(
        &self,
        request: &DeletionProofRequest<'_>,
    ) -> cognivium_common::Result<DeletionProofEvidence> {
        self.entered.wait();
        self.release.wait();
        Ok(DeletionProofEvidence {
            deletion_id: request.record.deletion_id.clone(),
            target_digest: request.record.intent.targets.digest.clone(),
            proof: DeletionProof {
                kind: DeletionProofKind::WalRetentionBoundary,
                through_commit_seq: request.authority_head,
                provider: "test.wal.v1".into(),
                digest: Digest::blake3(b"verified test WAL boundary"),
            },
            receipt: DeletionProofReceipt {
                examined_candidates: 1,
                logical_read_bytes: 64,
                backend_read_calls: 1,
                physical_read_bytes: None,
                physical_read_operations: None,
                elapsed_micros: 1,
            },
        })
    }
}

fn persistent_directory() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("cognivium-retention-runtime-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap()
}

fn pending_deletions(db: &Database) -> Vec<(DeletionDomain, u64)> {
    let head = db.storage.head().unwrap();
    let snapshot = db.storage.snapshot(head).unwrap();
    let mut entries = Vec::new();
    snapshot
        .scan_type_batches(
            crate::engine::deletion_ledger::schedule::TYPE_URL,
            16,
            &mut |batch| {
                for row in batch {
                    let entry = crate::engine::deletion_ledger::schedule::decode(row).unwrap();
                    entries.push((entry.domain, entry.expected_revision));
                }
                Ok(true)
            },
        )
        .unwrap();
    entries.sort_unstable();
    entries
}

fn table_config(
    table: RetentionTable,
    codec: PageCodecKey,
    base_seq: u64,
) -> RetentionTableBuildConfig {
    let data = DataConfig {
        table,
        generation: 7,
        base_seq,
        delta_seq: base_seq,
        target_decoded_page_bytes: 4 * 1024,
        codec,
        page_limits: PageLimits {
            maximum_records: 64,
            maximum_decoded_bytes: 8 * 1024,
            maximum_encoded_bytes: 16 * 1024,
            maximum_expansion_ratio: 64,
        },
        maximum_pages: 1_024,
        maximum_records: 65_536,
        maximum_file_bytes: 64 * 1024 * 1024,
    };
    RetentionTableBuildConfig {
        data,
        tree: TreeConfig {
            table,
            generation: 7,
            base_seq,
            delta_seq: base_seq,
            node_limits: NodeLimits {
                maximum_entries: 64,
                maximum_node_bytes: 16 * 1024,
            },
            maximum_levels: 16,
            maximum_nodes: 4_096,
            maximum_file_bytes: 256 * 1024 * 1024,
        },
        scratch: LocatorScratchConfig {
            table,
            generation: 7,
            base_seq,
            delta_seq: base_seq,
            target_block_bytes: 16 * 1024,
            maximum_block_bytes: 64 * 1024,
            maximum_locators_per_block: 256,
            maximum_file_bytes: 256 * 1024 * 1024,
        },
    }
}

fn provider_config(codec: PageCodecKey, base_seq: u64) -> PagedRetentionProviderConfig {
    let generation = RetentionGenerationBuildConfig {
        schedule: table_config(RetentionTable::Schedule, codec, base_seq),
        chunk: table_config(RetentionTable::Chunk, codec, base_seq),
        evidence: table_config(RetentionTable::Evidence, codec, base_seq),
        claim: table_config(RetentionTable::Claim, codec, base_seq),
    };
    let tree_reads = TreeReadLimits {
        maximum_read_calls: 10_000,
        maximum_read_bytes: 256 * 1024 * 1024,
    };
    let data_reads = DataReadLimits {
        maximum_read_calls: 10_000,
        maximum_read_bytes: 256 * 1024 * 1024,
    };
    let range = RetentionRangeLimits {
        maximum_pages: 256,
        maximum_records: 65_536,
        maximum_coalesced_pages: 64,
        maximum_coalesced_bytes: 4 * 1024 * 1024,
    };
    PagedRetentionProviderConfig {
        generation,
        queries: PagedRetentionQueryLimits {
            maximum_due_results: 256,
            maximum_dependencies: 4_096,
            tree_reads,
            data_reads,
            range,
        },
        verification: RetentionGenerationScrubConfig {
            generation,
            tree_reads,
            data_reads,
            artifact_hash_buffer_bytes: 64 * 1024,
            relationships: RetentionRelationshipScrubConfig {
                tree_reads,
                data_reads,
                range,
            },
        },
    }
}

fn descriptor(provider_config: &[u8]) -> RetentionDescriptor {
    RetentionDescriptor {
        provider: ProviderId::parse("retention.paged").unwrap(),
        format: RetentionFormatVersion { major: 1, minor: 0 },
        generation: Generation(7),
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
        config_digest: Digest::blake3(provider_config),
    }
}

fn active_catalog(codec: PageCodecKey) -> RetentionCatalog {
    let provider_config = provider_config(codec, 1).encode_canonical().unwrap();
    let descriptor = descriptor(&provider_config);
    let record = RetentionGenerationRecord {
        descriptor,
        provider_config,
        state: RetentionLifecycleState::Ready,
        target_seq: CommitSeq(1),
        watermark: RetentionWatermark {
            base_seq: CommitSeq(1),
            delta_seq: CommitSeq(1),
        },
        artifact: Some(RetentionArtifactBinding {
            encryption: None,
            manifest_digest: Digest::blake3(b"manifest"),
            total_bytes: 1,
            verification: RetentionVerificationReport {
                checked_artifacts: 1,
                checked_dependencies: 1,
                checked_pages: 1,
                checked_bytes: 1,
                full_artifact: true,
            },
            authority: RetentionAuthorityBinding {
                head: 1,
                source_digest: Digest::blake3(b"authority"),
            },
            publication_digest: Digest::blake3(b"publication"),
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    };
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(record).unwrap();
    catalog
        .activate(Generation(7), None, CommitSeq(2), CommitSeq(2))
        .unwrap();
    catalog
}

fn sort_policy() -> SortPolicy {
    SortPolicy {
        run_memory_bytes: 64 * 1024,
        maximum_records_per_run: 2,
        fan_in: 2,
        maximum_initial_runs: 16,
        maximum_merge_passes: 8,
        duplicate_policy: DuplicatePolicy::Reject,
        ..SortPolicy::default()
    }
}

fn sort_policies() -> RetentionExternalGenerationPolicies {
    RetentionExternalGenerationPolicies {
        schedule: sort_policy(),
        chunk: sort_policy(),
        evidence: sort_policy(),
        claim: sort_policy(),
    }
}

pub(in crate::engine) fn artifact_request(id: &str, retention_until: i64) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Artifact {
            uri: format!("urn:{id}"),
            content_digest: format!("sha256:{id}00000000"),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("standard".into()),
            retention_until: Some(retention_until),
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    }
}

fn runtime(memory: &SharedMemoryBudget) -> ActiveRetentionRuntime {
    let codecs = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
    super::with_paged_defaults(
        RetentionRuntimeConfig::default(),
        memory.clone(),
        codecs,
        None,
    )
    .unwrap()
}

fn commit_catalog(db: &Database, key: &str, operation: IntegrationOperation) -> u64 {
    let _guard = db.lock_commit().unwrap();
    db.commit_integration(
        "system",
        key,
        operation,
        "retention.runtime.test",
        "",
        "retention-runtime",
        1,
    )
    .unwrap()
    .commit_seq
}

#[test]
fn no_active_catalog_is_explicitly_unavailable_without_artifact_io() {
    let root = persistent_directory();
    let store = LocalArtifactStore::open(root.path().join("artifacts")).unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let runtime = runtime(&memory);
    assert!(
        runtime
            .restore_active(
                &RetentionCatalog::default(),
                CommitSeq(0),
                &store,
                &NeverAuthority,
            )
            .unwrap()
            .is_none()
    );
    assert_eq!(
        runtime.snapshot().unwrap().phase,
        super::RetentionRuntimePhase::Unavailable
    );
    assert_eq!(store.range_read_snapshot(), Default::default());
}

#[test]
fn unavailable_extension_codec_fails_before_artifact_or_authority_io() {
    let root = persistent_directory();
    let store = LocalArtifactStore::open(root.path().join("artifacts")).unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let runtime = runtime(&memory);
    let registry_bytes = memory.usage().used;
    assert!(registry_bytes > 0);
    let error = runtime
        .restore_active(
            &active_catalog(PageCodecKey::new(1_024, 1)),
            CommitSeq(2),
            &store,
            &NeverAuthority,
        )
        .unwrap_err();
    assert!(matches!(error, crate::Error::Corruption { .. }));
    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(snapshot.phase, super::RetentionRuntimePhase::Unavailable);
    assert_eq!(
        snapshot.last_error_code.as_deref(),
        Some("RETENTION_RUNTIME_CORRUPTION")
    );
    assert_eq!(store.range_read_snapshot(), Default::default());
    assert_eq!(memory.usage().used, registry_bytes);
    drop(runtime);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn retention_factory_unknown_provider_and_memory_pressure_fail_before_io() {
    let root = persistent_directory();
    let store = LocalArtifactStore::open(root.path().join("artifacts")).unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let runtime = runtime(&memory);
    let baseline = memory.usage().used;
    let catalog = active_catalog(PageCodecKey::new(
        cognivium_page_codec::CODEC_RAW,
        cognivium_page_codec::BUILTIN_CODEC_VERSION,
    ));
    let mut unknown = catalog.active().unwrap().unwrap();
    unknown.descriptor.provider = ProviderId::parse("retention.unregistered").unwrap();
    let error = runtime
        .restore_active_snapshot(Some(unknown), CommitSeq(2), &store, &NeverAuthority, || {
            panic!("revalidate must not follow rejected admission")
        })
        .unwrap_err();
    assert!(matches!(error, crate::Error::Corruption { .. }));
    assert_eq!(memory.usage().used, baseline);
    let held = memory.reserve(memory.usage().limit - baseline - 8).unwrap();
    let error = runtime
        .restore_active(&catalog, CommitSeq(2), &store, &NeverAuthority)
        .unwrap_err();
    assert!(matches!(error, crate::Error::Backpressure { .. }));
    drop(held);
    assert_eq!(store.range_read_snapshot(), Default::default());
    assert_eq!(memory.usage().used, baseline);
    drop(runtime);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn persistent_artifact_is_scrubbed_caught_up_installed_and_reused_without_second_open() {
    let root = persistent_directory();
    let mut database_config = DatabaseConfig::new(root.path());
    database_config.index_artifact_emergency_reserve_bytes = 0;
    let db = Database::open(database_config).unwrap();
    let artifact = db
        .upsert_resource(
            "tenant",
            "retention-runtime-artifact",
            &artifact_request("artifact", 5_000),
        )
        .unwrap();
    assert_eq!(artifact.commit_seq, 1);

    db.upsert_resource(
        "tenant",
        "retention-runtime-chunk",
        &ResourceWriteRequest {
            id: Some("chunk".into()),
            payload: ResourcePayload::Chunk {
                artifact_id: "artifact".into(),
                locator: "line:1".into(),
                text: "retained evidence".into(),
                content_digest: None,
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    let mut observation = crate::engine::tests::input();
    observation.evidence.artifact_id = Some("artifact".into());
    observation.evidence.artifact_uri = "urn:artifact".into();
    observation.evidence.content_hash = "sha256:artifact00000000".into();
    db.ingest("tenant", "retention-runtime-claim", observation)
        .unwrap();

    // Exercise actual persisted authority reads through already-open handles.
    db.checkpoint().unwrap();
    build_diagnostics::write_sync_identity(root.path());
    let build_memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(10));
    let source_work =
        super::super::retention_projection::capture::test_source_work(&build_memory, deadline);
    let initial_source_work = source_work.snapshot().unwrap().remaining_candidates;
    let io_operation = db
        .resource_governor
        .device_io()
        .observe_scoped_operation(
            &build_memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 512 * 1024 * 1024,
                maximum_metadata_operations: 100_000,
            },
            deadline,
        )
        .unwrap();
    let mut diagnostics = build_diagnostics::BuildDiagnostics::new(&build_memory)
        .unwrap()
        .with_sync_root(root.path());
    let accounts = build_diagnostics::BuildAccounts {
        memory: &build_memory,
        deadline,
        io: &io_operation,
        source_work: &source_work,
        verification: None,
    };
    diagnostics.record("initial", accounts, false);
    let source = diagnostics
        .observe("capture", accounts, || {
            io_operation.run(|| {
                capture_authority_retention_source(
                    &db.storage,
                    3,
                    &build_memory,
                    deadline,
                    source_work.clone(),
                )
            })
        })
        .unwrap();
    let authority = source.authority().clone();
    let configuration = provider_config(PageCodecKey::lz4_fast(), 3);
    let provider_wire = configuration.encode_canonical().unwrap();
    let descriptor = descriptor(&provider_wire);
    let seed = ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 0 },
        key: ArtifactKey {
            index_id: IndexId::parse("retention").unwrap(),
            generation: Generation(7),
        },
        provider: ProviderId::parse("retention.paged").unwrap(),
        descriptor_digest: descriptor.canonical_digest(),
        config_digest: descriptor.config_digest.clone(),
        watermark: IndexWatermark {
            base_seq: CommitSeq(3),
            delta_seq: CommitSeq(3),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    };

    let build_codecs =
        PageCodecRuntime::with_builtins(build_memory.child(16 * 1024 * 1024)).unwrap();
    let resources = cognivium_retention_paged::provider::PagedRetentionResources::new(
        build_memory.clone(),
        build_codecs,
    )
    .unwrap();
    let factory = cognivium_retention_paged::factory::PagedRetentionFactory::new(resources)
        .unwrap()
        .with_build_services(
            cognivium_retention_paged::factory::PagedRetentionBuildServices {
                scratch: db.projection_migration.as_ref().unwrap().scratch().clone(),
                policies: sort_policies(),
                locator_reads: LocatorScratchReadLimits {
                    maximum_read_calls: 100_000,
                    maximum_read_bytes: 512 * 1024 * 1024,
                },
                emergency_reserve_bytes: 0,
                source_recovery: cognivium_retention_paged::factory::RetentionBuildSourceRecovery::FixedAuthorityRestart,
            },
        )
        .unwrap();
    let mut registry =
        cognivium_retention_runtime::RetentionFactoryRegistryBuilder::new(&build_memory).unwrap();
    registry.register(Arc::new(factory)).unwrap();
    let registry = registry.freeze();
    let verification = cognivium_common::SharedResourceBudget::new(
        ResourceBudget::new(100_000, 2 * 1024 * 1024 * 1024, deadline),
        &build_memory,
    )
    .unwrap();
    let accounts = build_diagnostics::BuildAccounts {
        verification: Some(&verification),
        ..accounts
    };
    let prepared = diagnostics
        .observe("profile", accounts, || {
            io_operation.run(|| {
                registry.prepare_build(
                    cognivium_retention_runtime::RetentionBuildRequest {
                        descriptor: &descriptor,
                        provider_config: &provider_wire,
                        seed: &seed,
                        source,
                        delta: RetentionRuntimeConfig::default().delta(),
                        limits: cognivium_retention_runtime::RetentionBuildLimits {
                            maximum_workspace_bytes: 4 * 1024 * 1024 * 1024,
                            maximum_external_scratch_bytes: 1024 * 1024 * 1024,
                            maximum_combined_device_bytes: 5 * 1024 * 1024 * 1024,
                            maximum_operation_memory_bytes: 512 * 1024 * 1024,
                        },
                        deadline,
                    },
                    verification.clone(),
                )
            })
        })
        .unwrap();
    assert!(io_operation.receipt().unwrap().completed_read_bytes > 0);
    let after_profile = source_work.snapshot().unwrap().remaining_candidates;
    assert!(after_profile < initial_source_work - 1);
    // A budget that covers capture + profile exactly cannot be refreshed when
    // the prepared producer replays the same pinned authority during sorting.
    let exhausted_work = cognivium_common::SharedResourceBudget::new(
        ResourceBudget::new(initial_source_work - after_profile, 0, deadline),
        &build_memory,
    )
    .unwrap();
    let exhausted_accounts = build_diagnostics::BuildAccounts {
        source_work: &exhausted_work,
        ..accounts
    };
    let exhausted_source = diagnostics
        .observe("exhausted-capture", exhausted_accounts, || {
            io_operation.run(|| {
                capture_authority_retention_source(
                    &db.storage,
                    3,
                    &build_memory,
                    deadline,
                    exhausted_work.clone(),
                )
            })
        })
        .unwrap();
    let exhausted = diagnostics
        .observe("exhausted-profile", exhausted_accounts, || {
            io_operation.run(|| {
                registry.prepare_build(
                    cognivium_retention_runtime::RetentionBuildRequest {
                        descriptor: &descriptor,
                        provider_config: &provider_wire,
                        seed: &seed,
                        source: exhausted_source,
                        delta: RetentionRuntimeConfig::default().delta(),
                        limits: cognivium_retention_runtime::RetentionBuildLimits {
                            maximum_workspace_bytes: 4 * 1024 * 1024 * 1024,
                            maximum_external_scratch_bytes: 1024 * 1024 * 1024,
                            maximum_combined_device_bytes: 5 * 1024 * 1024 * 1024,
                            maximum_operation_memory_bytes: 512 * 1024 * 1024,
                        },
                        deadline,
                    },
                    verification.clone(),
                )
            })
        })
        .unwrap();
    assert_eq!(exhausted_work.snapshot().unwrap().remaining_candidates, 0);
    let before_exhausted_publish = io_operation.receipt().unwrap();
    assert_eq!(
        diagnostics
            .observe("exhausted-publish", exhausted_accounts, || {
                io_operation.run(|| exhausted.publish_and_open(&db.artifact_store))
            })
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(io_operation.receipt().unwrap(), before_exhausted_publish);
    assert!(!cognivium_index_api::ArtifactStore::contains(&db.artifact_store, &seed.key).unwrap());
    let published = diagnostics
        .observe("publish-open", accounts, || {
            io_operation.run(|| prepared.publish_and_open(&db.artifact_store))
        })
        .unwrap();
    let io_receipt = io_operation.seal().unwrap();
    assert!(source_work.snapshot().unwrap().remaining_candidates < after_profile);
    assert!(io_receipt.completed_write_bytes > 0 && io_receipt.metadata_operations > 0);
    assert_eq!(io_receipt.completed_unclassified_bytes, 0);
    assert!(
        diagnostics
            .observe("full-verify", accounts, || {
                verification.with_budget(|budget| published.opened().provider.verify(budget))
            })
            .unwrap()
            .full_artifact
    );
    drop(diagnostics);
    assert_eq!(io_operation.receipt().unwrap(), io_receipt);
    let manifest = published.manifest().clone();
    let receipt = published.proof().clone();
    assert_eq!(receipt.authority, authority);
    assert!(published.opened().verification.full_artifact);
    assert!(verification.snapshot().unwrap().remaining_io_bytes < 2 * 1024 * 1024 * 1024);

    db.upsert_resource(
        "tenant",
        "retention-runtime-empty-delta",
        &ResourceWriteRequest {
            id: Some("unrelated".into()),
            payload: ResourcePayload::Entity {
                canonical_id: "unrelated".into(),
                entity_type: "test".into(),
                state: "active".into(),
                aliases: Vec::new(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();

    let ready_record = RetentionGenerationRecord {
        descriptor,
        provider_config: provider_wire,
        state: RetentionLifecycleState::Ready,
        target_seq: CommitSeq(3),
        watermark: RetentionWatermark {
            base_seq: CommitSeq(3),
            delta_seq: CommitSeq(3),
        },
        artifact: Some(RetentionArtifactBinding {
            encryption: None,
            manifest_digest: manifest.manifest_digest,
            total_bytes: manifest.body.total_bytes,
            verification: receipt.verification,
            authority: receipt.authority,
            publication_digest: receipt.publication_digest,
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    };
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready_record.clone()).unwrap();
    catalog
        .activate(Generation(7), None, CommitSeq(4), CommitSeq(4))
        .unwrap();

    let runtime_memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let runtime = runtime(&runtime_memory);
    let opened = runtime
        .restore_active(&catalog, CommitSeq(4), &db.artifact_store, &db.storage)
        .unwrap()
        .unwrap();
    let mut query_budget = ResourceBudget::new(
        100,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    let due = opened
        .due_artifacts(
            &TenantId::parse("tenant").unwrap(),
            5_000,
            None,
            10,
            &mut query_budget,
        )
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].artifact_id.as_str(), "artifact");

    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(snapshot.phase, super::RetentionRuntimePhase::Active);
    assert_eq!(snapshot.generation, Some(7));
    assert_eq!(snapshot.durable_head, Some(4));
    assert_eq!(snapshot.catch_up_examined_commits, 1);
    assert_eq!(snapshot.catch_up_applied_commits, 1);
    assert_eq!(snapshot.catch_up_applied_mutations, 0);
    let before_reuse = db.artifact_store.range_read_snapshot();
    let reused = runtime
        .restore_active(&catalog, CommitSeq(4), &db.artifact_store, &db.storage)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&opened, &reused));
    assert_eq!(db.artifact_store.range_read_snapshot(), before_reuse);
    assert!(runtime_memory.usage().used > 0);

    assert_eq!(
        commit_catalog(
            &db,
            "publish-retention-7",
            IntegrationOperation::PublishRetentionGeneration {
                generation: ready_record,
            },
        ),
        5
    );
    assert_eq!(
        commit_catalog(
            &db,
            "activate-retention-7",
            IntegrationOperation::ActivateRetentionGeneration {
                activation: RetentionActivation {
                    previous: None,
                    current: Generation(7),
                    commit_seq: CommitSeq(6),
                    verified_through: CommitSeq(6),
                },
            },
        ),
        6
    );
    let online = db.retention_runtime.snapshot().unwrap();
    assert_eq!(online.phase, super::RetentionRuntimePhase::Active);
    assert_eq!(online.generation, Some(7));
    assert_eq!(online.durable_head, Some(6));
    assert_eq!(online.catch_up_examined_commits, 3);

    // An ongoing build/open admission must not serialize ordinary durable
    // business delta commits, installed reads or bounded reaping.
    let expensive_operation = db.retention_runtime.try_admit_operation().unwrap();
    db.upsert_resource(
        "tenant",
        "retention-runtime-online-delta",
        &artifact_request("artifact-2", 6_000),
    )
    .unwrap();
    let online = db.retention_runtime.snapshot().unwrap();
    assert_eq!(online.phase, super::RetentionRuntimePhase::Active);
    assert_eq!(online.durable_head, Some(7));
    assert_eq!(online.catch_up_applied_commits, 4);
    assert_eq!(online.catch_up_applied_mutations, 1);
    let active = db.retention_runtime.active_provider().unwrap().unwrap();
    let mut query_budget = ResourceBudget::new(
        100,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    assert_eq!(
        active
            .due_artifacts(
                &TenantId::parse("tenant").unwrap(),
                6_000,
                None,
                10,
                &mut query_budget,
            )
            .unwrap()
            .len(),
        2
    );
    let reaped = db
        .reap_retained_artifacts(
            "tenant",
            &ArtifactRetentionReapRequest {
                cutoff: 5_000,
                after: None,
                max_artifacts: 1,
                max_dependencies_per_artifact: 16,
                deadline_ms: 5_000,
            },
        )
        .unwrap();
    assert_eq!((reaped.scanned, reaped.reaped), (1, 1));
    assert_eq!((reaped.deleted_chunks, reaped.expired_claims), (1, 1));
    assert_eq!(reaped.last_commit_seq, Some(8));
    drop(expensive_operation);
    let deletion_id = reaped.deletion_ids.first().cloned().unwrap();
    assert_eq!(reaped.deletion_ids.len(), 1);
    let deletion = db.deletion_record("tenant", &deletion_id).unwrap();
    assert_eq!(deletion.intent.source_commit_seq, 8);
    assert_eq!(deletion.intent.targets.artifacts, 1);
    assert_eq!(deletion.intent.targets.chunks, 1);
    assert_eq!(deletion.intent.targets.claims, 1);
    assert_eq!(
        deletion
            .obligations
            .iter()
            .filter(
                |item| item.state == cognivium_deletion_api::DeletionObligationState::Acknowledged
            )
            .count(),
        1
    );
    assert!(!deletion.is_complete());
    assert_eq!(pending_deletions(&db).len(), 6);
    let schedule_request = crate::engine::DeletionSchedulePageRequest {
        domain: DeletionDomain::Cache,
        cutoff_millis: deletion.intent.artifact.retention_until,
        after: None,
        max_candidates: 4,
        max_schedule_materialized_bytes: 4_096,
        max_ledger_validation_bytes: 4_096,
        deadline_ms: 1_000,
    };
    let schedule_page = db.due_deletion_obligations(&schedule_request).unwrap();
    assert_eq!(schedule_page.authority_head, 8);
    assert_eq!(schedule_page.candidates.len(), 1);
    assert_eq!(schedule_page.candidates[0].deletion_id, deletion_id);
    assert_eq!(schedule_page.candidates[0].expected_revision, 1);
    assert!(schedule_page.next_after.is_none());
    let mut before_due = schedule_request.clone();
    before_due.cutoff_millis -= 1;
    assert!(
        db.due_deletion_obligations(&before_due)
            .unwrap()
            .candidates
            .is_empty()
    );
    let mut tight_ledger = schedule_request.clone();
    tight_ledger.max_ledger_validation_bytes = 1;
    assert!(matches!(
        db.due_deletion_obligations(&tight_ledger),
        Err(crate::Error::Backpressure { code, .. }) if code == "DELETION_SCHEDULE_LIMIT"
    ));
    let mut tight_schedule = schedule_request.clone();
    tight_schedule.max_schedule_materialized_bytes = 1;
    assert!(matches!(
        db.due_deletion_obligations(&tight_schedule),
        Err(crate::Error::Backpressure { code, .. }) if code == "STORAGE_LIMIT"
    ));
    assert!(matches!(
        db.deletion_record("another-tenant", &deletion_id),
        Err(crate::Error::NotFound)
    ));
    let provider_id = ProviderId::parse("test.cache.v1").unwrap();
    let reconcile_request = crate::engine::DeletionReconcileRequest {
        domain: DeletionDomain::Cache,
        provider_id: provider_id.clone(),
        deadline_ms: 1_000,
        max_candidates: 4,
        max_logical_read_bytes: 4_096,
        max_backend_read_calls: 4,
    };
    assert!(matches!(
        db.reconcile_deletion_domain("tenant", &deletion_id, &reconcile_request),
        Err(crate::Error::Backpressure { code, .. })
            if code == "DELETION_PROVIDER_UNAVAILABLE"
    ));
    assert_eq!(
        db.deletion_record("tenant", &deletion_id).unwrap(),
        deletion
    );
    db.deletion_proofs
        .register(Arc::new(VerifiedTestCacheEpoch))
        .unwrap();
    let expected_proof = DeletionProof {
        kind: DeletionProofKind::CacheEpoch,
        through_commit_seq: 8,
        provider: "test.cache.v1".into(),
        digest: Digest::blake3(b"verified test cache epoch"),
    };
    let deletion = acknowledge_domain(&deletion, 9, DeletionDomain::Cache, expected_proof).unwrap();
    let committed = db
        .reconcile_deletion_domain("tenant", &deletion_id, &reconcile_request)
        .unwrap();
    assert_eq!(committed.response.commit_seq, 9);
    assert_eq!(committed.provider.physical_read_bytes, Some(0));
    let pending = pending_deletions(&db);
    assert_eq!(pending.len(), 5);
    assert!(pending.iter().all(|(_, revision)| *revision == 2));
    assert!(
        !pending
            .iter()
            .any(|(domain, _)| *domain == DeletionDomain::Cache)
    );
    assert!(
        db.due_deletion_obligations(&schedule_request)
            .unwrap()
            .candidates
            .is_empty()
    );
    assert_eq!(
        db.deletion_record("tenant", &deletion_id).unwrap(),
        deletion
    );
    assert!(db.is_ready());
    assert!(db.resource("tenant", "artifact", None).is_err());
    assert!(db.resource("tenant", "chunk", None).is_err());
    assert!(db.current_claims("tenant", 0, None, 10).unwrap().is_empty());
    let worker_metrics = db.metrics().unwrap();
    assert_eq!(worker_metrics.artifact_retention_runs_total, 1);
    assert_eq!(worker_metrics.artifact_retention_candidates_total, 1);
    assert_eq!(worker_metrics.artifact_retention_reaped_total, 1);
    assert_eq!(worker_metrics.artifact_retention_deleted_chunks_total, 1);
    assert_eq!(worker_metrics.artifact_retention_expired_claims_total, 1);
    assert_eq!(worker_metrics.artifact_retention_last_commit_seq, 8);
    assert_eq!(
        db.resource("tenant", "artifact", Some(7)).unwrap().version,
        1
    );
    let runtime_after_reap = db.retention_runtime.snapshot().unwrap();
    assert_eq!(
        runtime_after_reap.phase,
        super::RetentionRuntimePhase::Active
    );
    assert_eq!(runtime_after_reap.durable_head, Some(9));
    let active_after_reap = db.retention_runtime.active_provider().unwrap().unwrap();
    let mut query_budget = ResourceBudget::new(
        100,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    assert_eq!(
        active_after_reap
            .due_artifacts(
                &TenantId::parse("tenant").unwrap(),
                6_000,
                None,
                10,
                &mut query_budget,
            )
            .unwrap()
            .len(),
        1
    );

    drop(active_after_reap);
    drop(active);
    drop(opened);
    drop(reused);
    drop(runtime);
    drop(db);
    let reopened = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let recovered = reopened.retention_runtime.snapshot().unwrap();
    assert_eq!(recovered.phase, super::RetentionRuntimePhase::Active);
    assert_eq!(recovered.generation, Some(7));
    assert_eq!(recovered.durable_head, Some(9));
    assert_eq!(recovered.catch_up_examined_commits, 6);
    assert!(reopened.is_ready());
    assert_eq!(
        reopened
            .deletion_record("tenant", &deletion_id)
            .unwrap()
            .intent
            .targets,
        deletion.intent.targets
    );
    assert_eq!(pending_deletions(&reopened), pending);
    let active = reopened
        .retention_runtime
        .active_provider()
        .unwrap()
        .unwrap();
    let mut query_budget = ResourceBudget::new(
        100,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    assert_eq!(
        active
            .due_artifacts(
                &TenantId::parse("tenant").unwrap(),
                6_000,
                None,
                10,
                &mut query_budget,
            )
            .unwrap()
            .len(),
        1
    );

    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("retention-deletion-backup");
    let backup_manifest = reopened.backup(&backup).unwrap();
    assert!(
        backup_manifest
            .files
            .keys()
            .any(|path| path.starts_with("index-artifacts/generations/"))
    );
    drop(active);
    drop(reopened);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    let restored_runtime = restored.retention_runtime.snapshot().unwrap();
    assert_eq!(restored_runtime.phase, super::RetentionRuntimePhase::Active);
    assert_eq!(restored_runtime.generation, Some(7));
    assert_eq!(restored_runtime.durable_head, Some(9));
    assert_eq!(
        restored.deletion_record("tenant", &deletion_id).unwrap(),
        deletion
    );
    assert_eq!(pending_deletions(&restored), pending);
    assert!(restored.resource("tenant", "artifact", None).is_err());
    assert!(restored.resource("tenant", "chunk", None).is_err());
    assert!(
        restored
            .current_claims("tenant", 0, None, 10)
            .unwrap()
            .is_empty()
    );
    let restored_provider = restored
        .retention_runtime
        .active_provider()
        .unwrap()
        .unwrap();
    let mut restored_budget = ResourceBudget::new(
        100,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    assert_eq!(
        restored_provider
            .due_artifacts(
                &TenantId::parse("tenant").unwrap(),
                6_000,
                None,
                10,
                &mut restored_budget,
            )
            .unwrap()
            .len(),
        1
    );

    let second_reap = restored
        .reap_retained_artifacts(
            "tenant",
            &ArtifactRetentionReapRequest {
                cutoff: 6_000,
                after: None,
                max_artifacts: 10,
                max_dependencies_per_artifact: 16,
                deadline_ms: 5_000,
            },
        )
        .unwrap();
    let second_deletion_id = second_reap.deletion_ids[0].clone();
    let sweep_request = crate::engine::DeletionSweepRequest {
        domain: DeletionDomain::Cache,
        provider_id: ProviderId::parse("test.cache.v1").unwrap(),
        cutoff_millis: 6_000,
        max_acknowledgements: 1,
        max_retries: 1,
        max_pages: 8,
        page_candidates: 4,
        max_schedule_materialized_bytes: 16 * 1_024,
        max_validation_bytes: 16 * 1_024,
        provider_max_candidates: 4,
        provider_max_logical_read_bytes: 4_096,
        provider_max_backend_read_calls: 4,
        retry_base_delay_ms: 1_000,
        retry_max_delay_ms: 8_000,
        deadline_ms: 5_000,
    };
    let unavailable = std::thread::scope(|scope| {
        let left = scope.spawn(|| restored.run_deletion_sweep_at(&sweep_request, 10_000));
        let right = scope.spawn(|| restored.run_deletion_sweep_at(&sweep_request, 10_000));
        [
            left.join().unwrap().unwrap(),
            right.join().unwrap().unwrap(),
        ]
    });
    assert_eq!(
        unavailable
            .iter()
            .map(|receipt| receipt.rescheduled)
            .sum::<usize>(),
        1
    );
    assert_eq!(
        unavailable
            .iter()
            .map(|receipt| receipt.acknowledged)
            .sum::<usize>(),
        0
    );
    assert!(
        unavailable
            .iter()
            .any(|receipt| receipt.last_commit_seq == Some(11))
    );
    let future_page = restored
        .due_deletion_obligations(&crate::engine::DeletionSchedulePageRequest {
            domain: DeletionDomain::Cache,
            cutoff_millis: 10_000,
            after: None,
            max_candidates: 4,
            max_schedule_materialized_bytes: 16 * 1_024,
            max_ledger_validation_bytes: 16 * 1_024,
            deadline_ms: 1_000,
        })
        .unwrap();
    assert!(future_page.candidates.is_empty());
    let retry_row = restored
        .storage
        .snapshot(restored.storage.head().unwrap())
        .unwrap()
        .get_row(
            &crate::engine::deletion_ledger::retry::key(
                "tenant",
                &second_deletion_id,
                DeletionDomain::Cache,
            )
            .unwrap(),
        )
        .unwrap()
        .unwrap();
    let retry = crate::engine::deletion_ledger::retry::decode(
        &retry_row,
        "tenant",
        &second_deletion_id,
        DeletionDomain::Cache,
    )
    .unwrap();
    assert_eq!((retry.attempt, retry.retry_commit_seq), (1, 11));
    assert!(retry.next_at_millis > 10_000);

    let retry_backup_parent = persistent_directory();
    let retry_backup = retry_backup_parent.path().join("deletion-retry-backup");
    restored.backup(&retry_backup).unwrap();

    drop(restored_provider);
    drop(restored);
    let restarted = Arc::new(Database::open(DatabaseConfig::new(&retry_backup)).unwrap());
    let retry_row = restarted
        .storage
        .snapshot(restarted.storage.head().unwrap())
        .unwrap()
        .get_row(
            &crate::engine::deletion_ledger::retry::key(
                "tenant",
                &second_deletion_id,
                DeletionDomain::Cache,
            )
            .unwrap(),
        )
        .unwrap();
    assert!(retry_row.is_some());
    restarted
        .deletion_proofs
        .register(Arc::new(VerifiedTestCacheEpoch))
        .unwrap();
    let mut due_sweep = sweep_request;
    due_sweep.cutoff_millis = 20_000;
    let completed = restarted.run_deletion_sweep_at(&due_sweep, 20_000).unwrap();
    assert_eq!((completed.acknowledged, completed.rescheduled), (1, 0));
    assert_eq!(completed.last_commit_seq, Some(12));
    assert_eq!(completed.provider.physical_read_bytes, Some(0));
    assert!(completed.selector_read.operation.backend.is_some());
    let retry_row = restarted
        .storage
        .snapshot(restarted.storage.head().unwrap())
        .unwrap()
        .get_row(
            &crate::engine::deletion_ledger::retry::key(
                "tenant",
                &second_deletion_id,
                DeletionDomain::Cache,
            )
            .unwrap(),
        )
        .unwrap();
    assert!(retry_row.is_none());

    let hold_request = crate::engine::DeletionHoldRequest {
        source: "legal.case.v1".into(),
        reason: "confidential-case-42".into(),
        expected_revision: 2,
        expected_revision_commit_seq: 12,
    };
    let head_before_hold = restarted.storage.head().unwrap();
    let mut invalid_hold = hold_request.clone();
    invalid_hold.reason.clear();
    assert!(matches!(
        restarted.establish_deletion_hold("tenant", &second_deletion_id, &invalid_hold),
        Err(crate::Error::InvalidInput(_))
    ));
    assert_eq!(restarted.storage.head().unwrap(), head_before_hold);
    let mut stale_hold = hold_request.clone();
    stale_hold.expected_revision_commit_seq = 11;
    assert!(matches!(
        restarted.establish_deletion_hold("tenant", &second_deletion_id, &stale_hold),
        Err(crate::Error::Conflict(_))
    ));
    assert_eq!(restarted.storage.head().unwrap(), head_before_hold);
    let establish_body = serde_json::to_string(&hold_request).unwrap();
    let established = govern_deletion_over_http(
        restarted.clone(),
        &second_deletion_id,
        "establish",
        establish_body.clone(),
    );
    assert!(
        established
            .windows(b"\"commit_seq\":13".len())
            .any(|window| window == b"\"commit_seq\":13")
    );
    let replay = govern_deletion_over_http(
        restarted.clone(),
        &second_deletion_id,
        "establish",
        establish_body,
    );
    assert!(
        replay
            .windows(b"\"idempotent_replay\":true".len())
            .any(|window| window == b"\"idempotent_replay\":true")
    );
    let hold_audit = restarted
        .audit("tenant", 12, 4)
        .unwrap()
        .into_iter()
        .find(|event| event.commit_seq == 13)
        .unwrap();
    assert_eq!(hold_audit.subject, "legal-alice+legal-bob");
    assert!(
        !serde_json::to_vec(&hold_audit)
            .unwrap()
            .windows(b"confidential-case-42".len())
            .any(|window| window == b"confidential-case-42")
    );
    let held = restarted
        .deletion_record("tenant", &second_deletion_id)
        .unwrap();
    assert_eq!((held.revision, held.revision_commit_seq), (3, 13));
    assert_eq!(held.hold.as_ref().unwrap().source, "legal.case.v1");
    assert_eq!(
        held.hold.as_ref().unwrap().reason_digest,
        Digest::blake3(b"confidential-case-42")
    );
    assert!(
        !serde_json::to_vec(&held)
            .unwrap()
            .windows(b"confidential-case-42".len())
            .any(|window| window == b"confidential-case-42")
    );
    let held_page = restarted
        .due_deletion_obligations(&crate::engine::DeletionSchedulePageRequest {
            domain: DeletionDomain::WalPitr,
            cutoff_millis: 20_000,
            after: None,
            max_candidates: 16,
            max_schedule_materialized_bytes: 64 * 1_024,
            max_ledger_validation_bytes: 64 * 1_024,
            deadline_ms: 1_000,
        })
        .unwrap();
    assert!(
        held_page
            .candidates
            .iter()
            .all(|candidate| candidate.deletion_id != second_deletion_id)
    );

    let held_backup_parent = persistent_directory();
    let held_backup = held_backup_parent.path().join("deletion-hold-backup");
    restarted.backup(&held_backup).unwrap();
    drop(restarted);
    let held_restored = Arc::new(Database::open(DatabaseConfig::new(&held_backup)).unwrap());
    assert_eq!(
        held_restored
            .deletion_record("tenant", &second_deletion_id)
            .unwrap()
            .hold,
        held.hold
    );
    let release_request = crate::engine::DeletionHoldReleaseRequest {
        expected_revision: 3,
        expected_revision_commit_seq: 13,
    };
    let release_body = serde_json::to_string(&release_request).unwrap();
    let released = govern_deletion_over_http(
        held_restored.clone(),
        &second_deletion_id,
        "release",
        release_body.clone(),
    );
    assert!(
        released
            .windows(b"\"commit_seq\":14".len())
            .any(|window| window == b"\"commit_seq\":14")
    );
    let replay = govern_deletion_over_http(
        held_restored.clone(),
        &second_deletion_id,
        "release",
        release_body,
    );
    assert!(
        replay
            .windows(b"\"idempotent_replay\":true".len())
            .any(|window| window == b"\"idempotent_replay\":true")
    );
    let released_record = held_restored
        .deletion_record("tenant", &second_deletion_id)
        .unwrap();
    assert_eq!(
        (
            released_record.revision,
            released_record.revision_commit_seq
        ),
        (4, 14)
    );
    assert!(released_record.hold.is_none());
    assert_eq!(
        released_record
            .obligations
            .iter()
            .filter(|obligation| {
                obligation.state == cognivium_deletion_api::DeletionObligationState::Acknowledged
            })
            .count(),
        2
    );
    let released_page = held_restored
        .due_deletion_obligations(&crate::engine::DeletionSchedulePageRequest {
            domain: DeletionDomain::WalPitr,
            cutoff_millis: 20_000,
            after: None,
            max_candidates: 16,
            max_schedule_materialized_bytes: 64 * 1_024,
            max_ledger_validation_bytes: 64 * 1_024,
            deadline_ms: 1_000,
        })
        .unwrap();
    assert!(
        released_page
            .candidates
            .iter()
            .any(|candidate| candidate.deletion_id == second_deletion_id)
    );

    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    held_restored
        .deletion_proofs
        .register(Arc::new(BlockingWalRetentionBoundary {
            entered: entered.clone(),
            release: release.clone(),
        }))
        .unwrap();
    let wal_request = crate::engine::DeletionReconcileRequest {
        domain: DeletionDomain::WalPitr,
        provider_id: ProviderId::parse("test.wal.v1").unwrap(),
        deadline_ms: 5_000,
        max_candidates: 4,
        max_logical_read_bytes: 4_096,
        max_backend_read_calls: 4,
    };
    let (racing_hold, stale_proof) = std::thread::scope(|scope| {
        let proof = scope.spawn(|| {
            held_restored.reconcile_deletion_domain("tenant", &second_deletion_id, &wal_request)
        });
        entered.wait();
        let hold = held_restored.establish_deletion_hold(
            "tenant",
            &second_deletion_id,
            &crate::engine::DeletionHoldRequest {
                source: "legal.race.v1".into(),
                reason: "confidential-race".into(),
                expected_revision: 4,
                expected_revision_commit_seq: 14,
            },
        );
        release.wait();
        (hold, proof.join().unwrap())
    });
    assert_eq!(racing_hold.unwrap().commit_seq, 15);
    assert!(matches!(stale_proof, Err(crate::Error::Conflict(_))));
    let raced = held_restored
        .deletion_record("tenant", &second_deletion_id)
        .unwrap();
    assert!(raced.hold.is_some());
    let wal = raced
        .obligations
        .iter()
        .find(|obligation| obligation.domain == DeletionDomain::WalPitr)
        .unwrap();
    assert_eq!(
        wal.state,
        cognivium_deletion_api::DeletionObligationState::Pending
    );
    assert!(wal.proof.is_none());
    let final_release = held_restored
        .release_deletion_hold(
            "tenant",
            &second_deletion_id,
            &crate::engine::DeletionHoldReleaseRequest {
                expected_revision: 5,
                expected_revision_commit_seq: 15,
            },
        )
        .unwrap();
    assert_eq!(final_release.commit_seq, 16);
}

#[test]
fn runtime_configuration_rejects_underbudget_and_arithmetic_edges() {
    let default = RetentionRuntimeConfig::default();
    assert!(!default.build_recomputable_sort_runs);
    assert!(
        RetentionRuntimeConfig {
            build_recomputable_sort_runs: true,
            ..default
        }
        .validate()
        .is_ok()
    );
    let config = RetentionRuntimeConfig {
        open_candidate_budget: default.open_candidate_budget - 1,
        ..default
    };
    assert!(config.validate().is_err());
    let config = RetentionRuntimeConfig {
        maximum_delta_mutations_per_commit: usize::MAX,
        ..RetentionRuntimeConfig::default()
    };
    assert!(config.validate().is_err());
    let config = RetentionRuntimeConfig {
        open_timeout_millis: 0,
        ..RetentionRuntimeConfig::default()
    };
    assert!(config.validate().is_err());
    let config = RetentionRuntimeConfig {
        worker_max_encoded_bytes: 65 * 1024 * 1024,
        worker_operation_memory_hard_bytes: 64 * 1024 * 1024,
        ..RetentionRuntimeConfig::default()
    };
    assert!(config.validate().is_err());
    let config = RetentionRuntimeConfig {
        worker_io_budget_bytes: 0,
        ..RetentionRuntimeConfig::default()
    };
    assert!(config.validate().is_err());
}

#[test]
fn typed_io_failures_keep_retryable_codes_and_permanent_corruption() {
    for code in [
        "IO_OPERATION_DEADLINE",
        "IO_OPERATION_LIMIT",
        "IO_ADMISSION_TIMEOUT",
        "DEVICE_CAPACITY_IO",
        "ARTIFACT_RANGE_IO",
        "PAGED_RETENTION_STREAM_IO",
        "ARTIFACT_WRITE",
    ] {
        let mapped = super::runtime_error(cognivium_common::StableError {
            code: code.into(),
            message: "private component detail".into(),
            retryable: true,
        });
        match mapped {
            crate::Error::Backpressure {
                code: actual,
                message,
            } => {
                assert_eq!(actual, code);
                assert_eq!(message, "private component detail");
            }
            other => panic!("typed retryable failure lost: {other:?}"),
        }
    }
    for code in ["ARTIFACT_CORRUPTION", "ARTIFACT_RANGE_IO", "ARTIFACT_WRITE"] {
        let mapped = super::runtime_error(cognivium_common::StableError {
            code: code.into(),
            message: "permanent component detail".into(),
            retryable: false,
        });
        assert!(
            matches!(mapped, crate::Error::Corruption { offset: 0, reason }
            if reason == format!("{code}: permanent component detail"))
        );
    }
    assert!(matches!(
        super::runtime_error(cognivium_common::StableError::new(
            "DEADLINE_EXCEEDED",
            "expired"
        )),
        crate::Error::DeadlineExceeded
    ));
}
