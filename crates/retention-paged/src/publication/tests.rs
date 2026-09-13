use std::collections::BTreeSet;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, SharedMemoryBudget};
use cognivium_external_sort::{DuplicatePolicy, ScratchLimits, ScratchRoot, SortPolicy};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, FormatVersion, IndexWatermark,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cognivium_retention_api::{
    RetentionCapability, RetentionCapabilitySet, RetentionDependencyLimits, RetentionDescriptor,
    RetentionFormatVersion, RetentionProvider,
};
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId, ResourceId, TenantId};

use super::*;
use crate::build::{
    LocatorScratchConfig, LocatorScratchReadLimits, RetentionBuildResources,
    RetentionExternalGenerationBuildRequest, RetentionExternalGenerationPolicies,
    RetentionExternalGenerationSources, RetentionExternalRecordSink, RetentionExternalRecordSource,
    RetentionGenerationBuildConfig, RetentionTableBuildConfig, plan_external_retention_generation,
    profile_external_retention_source,
};
use crate::format::{
    ChunkValue, ClaimValue, DataConfig, DataReadLimits, EvidenceValue, NodeLimits, PageLimits,
    RetentionKey, RetentionRecord, RetentionTable, ScheduleValue, TreeConfig, TreeReadLimits,
};
use crate::generation::{
    RETENTION_GENERATION_FILE_COUNT, RetentionGenerationScrubConfig,
    RetentionRelationshipScrubConfig, RetentionScrubResources, scrub_retention_generation,
};
use crate::provider::{
    PagedRetentionProvider, PagedRetentionProviderConfig, PagedRetentionQueryLimits,
    PagedRetentionResources, plan_paged_retention_memory,
};
use crate::query::RetentionRangeLimits;

#[derive(Debug)]
struct Records {
    records: Vec<RetentionRecord>,
    scans: Arc<AtomicUsize>,
}

impl RetentionExternalRecordSource for Records {
    fn scan(&self, deadline: Deadline, sink: &mut RetentionExternalRecordSink<'_>) -> Result<()> {
        self.scans.fetch_add(1, Ordering::Relaxed);
        for record in self.records.iter().cloned() {
            deadline.check()?;
            if !sink(record)? {
                break;
            }
        }
        Ok(())
    }
}

fn table_config(table: RetentionTable) -> RetentionTableBuildConfig {
    let data = DataConfig {
        table,
        generation: 101,
        base_seq: 103,
        delta_seq: 103,
        target_decoded_page_bytes: 96,
        codec: PageCodecKey::lz4_fast(),
        page_limits: PageLimits {
            maximum_records: 8,
            maximum_decoded_bytes: 2_048,
            maximum_encoded_bytes: 4_096,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 64,
        maximum_records: 128,
        maximum_file_bytes: 1024 * 1024,
    };
    RetentionTableBuildConfig {
        data,
        tree: TreeConfig {
            table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            node_limits: NodeLimits {
                maximum_entries: 2,
                maximum_node_bytes: 2_048,
            },
            maximum_levels: 16,
            maximum_nodes: 1_024,
            maximum_file_bytes: 1024 * 1024,
        },
        scratch: LocatorScratchConfig {
            table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            target_block_bytes: 512,
            maximum_block_bytes: 2_048,
            maximum_locators_per_block: 8,
            maximum_file_bytes: 8 * 1024 * 1024,
        },
    }
}

fn generation_config() -> RetentionGenerationBuildConfig {
    RetentionGenerationBuildConfig {
        schedule: table_config(RetentionTable::Schedule),
        chunk: table_config(RetentionTable::Chunk),
        evidence: table_config(RetentionTable::Evidence),
        claim: table_config(RetentionTable::Claim),
    }
}

fn linked_records(table: RetentionTable) -> Vec<RetentionRecord> {
    vec![match table {
        RetentionTable::Schedule => RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant: "tenant".into(),
                retention_until: 1_000,
                artifact_id: "artifact".into(),
            },
            value: ScheduleValue {
                artifact_version: 2,
                artifact_system_from: 20,
                retention_class: "standard".into(),
                legal_hold: false,
            },
        },
        RetentionTable::Chunk => RetentionRecord::Chunk {
            key: RetentionKey::Chunk {
                tenant: "tenant".into(),
                artifact_id: "artifact".into(),
                chunk_id: "chunk".into(),
            },
            value: ChunkValue {
                chunk_version: 1,
                chunk_system_from: 11,
            },
        },
        RetentionTable::Evidence => RetentionRecord::Evidence {
            key: RetentionKey::Evidence {
                tenant: "tenant".into(),
                artifact_id: "artifact".into(),
                evidence_id: "evidence".into(),
            },
            value: EvidenceValue {
                artifact_version: 1,
                artifact_system_from: 10,
                evidence_system_from: 30,
            },
        },
        RetentionTable::Claim => RetentionRecord::Claim {
            key: RetentionKey::Claim {
                tenant: "tenant".into(),
                evidence_id: "evidence".into(),
                claim_id: "claim".into(),
            },
            value: ClaimValue {
                claim_system_from: 40,
                eligible_for_expiry: true,
            },
        },
    }]
}

fn sources(scans: Arc<AtomicUsize>) -> RetentionExternalGenerationSources {
    let source = |table| {
        profile_external_retention_source(
            table,
            103,
            Arc::new(Records {
                records: linked_records(table),
                scans: scans.clone(),
            }),
            Deadline::after(Duration::from_secs(10)),
        )
        .unwrap()
    };
    RetentionExternalGenerationSources {
        schedule: source(RetentionTable::Schedule),
        chunk: source(RetentionTable::Chunk),
        evidence: source(RetentionTable::Evidence),
        claim: source(RetentionTable::Claim),
    }
}

fn policy() -> SortPolicy {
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

fn policies() -> RetentionExternalGenerationPolicies {
    RetentionExternalGenerationPolicies {
        schedule: policy(),
        chunk: policy(),
        evidence: policy(),
        claim: policy(),
    }
}

fn scrub_config(generation: RetentionGenerationBuildConfig) -> RetentionGenerationScrubConfig {
    let tree_reads = TreeReadLimits {
        maximum_read_calls: 100_000,
        maximum_read_bytes: 256 * 1024 * 1024,
    };
    let data_reads = DataReadLimits {
        maximum_read_calls: 100_000,
        maximum_read_bytes: 256 * 1024 * 1024,
    };
    RetentionGenerationScrubConfig {
        generation,
        tree_reads,
        data_reads,
        artifact_hash_buffer_bytes: 64 * 1024,
        relationships: RetentionRelationshipScrubConfig {
            tree_reads,
            data_reads,
            range: RetentionRangeLimits {
                maximum_pages: 128,
                maximum_records: 128,
                maximum_coalesced_pages: 16,
                maximum_coalesced_bytes: 1024 * 1024,
            },
        },
    }
}

fn seed() -> ArtifactManifestSeed {
    let descriptor = provider_descriptor();
    ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 0 },
        key: ArtifactKey {
            index_id: IndexId::parse("retention").unwrap(),
            generation: Generation(101),
        },
        provider: ProviderId::parse("retention.paged").unwrap(),
        descriptor_digest: descriptor.canonical_digest(),
        config_digest: descriptor.config_digest,
        watermark: IndexWatermark {
            base_seq: CommitSeq(103),
            delta_seq: CommitSeq(103),
            schema_generation: Generation(7),
            policy_generation: Generation(9),
        },
    }
}

fn provider_descriptor() -> RetentionDescriptor {
    RetentionDescriptor {
        provider: ProviderId::parse("retention.paged").unwrap(),
        format: RetentionFormatVersion { major: 1, minor: 0 },
        generation: Generation(101),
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
        config_digest: Digest::blake3(b"retention-config"),
    }
}

fn provider_config(generation: RetentionGenerationBuildConfig) -> PagedRetentionProviderConfig {
    PagedRetentionProviderConfig {
        generation,
        queries: PagedRetentionQueryLimits {
            maximum_due_results: 32,
            maximum_dependencies: 32,
            tree_reads: TreeReadLimits {
                maximum_read_calls: 1_024,
                maximum_read_bytes: 16 * 1024 * 1024,
            },
            data_reads: DataReadLimits {
                maximum_read_calls: 1_024,
                maximum_read_bytes: 16 * 1024 * 1024,
            },
            range: RetentionRangeLimits {
                maximum_pages: 64,
                maximum_records: 128,
                maximum_coalesced_pages: 16,
                maximum_coalesced_bytes: 1024 * 1024,
            },
        },
        verification: scrub_config(generation),
    }
}

#[test]
fn typed_retention_generation_publishes_atomically_and_reopens_from_persistent_media() {
    let root = tempfile::Builder::new()
        .prefix(".cognivium-retention-publication-test-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap();
    let scratch_path = root.path().join("scratch");
    fs::create_dir(&scratch_path).unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let scratch =
        ScratchRoot::open(&scratch_path, governor.clone(), ScratchLimits::default()).unwrap();
    let store = LocalArtifactStore::open_with_governor(root.path().join("artifacts"), governor)
        .unwrap()
        .with_capacity_emergency_reserve_bytes(0);

    let config = generation_config();
    let scans = Arc::new(AtomicUsize::new(0));
    let sources = sources(scans.clone());
    assert_eq!(scans.load(Ordering::Relaxed), 4);
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let codecs = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
    let build_resources = RetentionBuildResources::new(
        memory.clone(),
        codecs.clone(),
        LocatorScratchReadLimits {
            maximum_read_calls: 100_000,
            maximum_read_bytes: 64 * 1024 * 1024,
        },
    )
    .unwrap();
    let expected =
        plan_external_retention_generation(&sources, policies(), config, &build_resources).unwrap();
    let scrub_resources = RetentionScrubResources::new(memory.clone(), codecs).unwrap();
    let manifest_seed = seed();
    let producer = RetentionGenerationWorkspaceProducer::new(
        manifest_seed.clone(),
        RetentionAuthorityBinding {
            head: 103,
            source_digest: Digest::blake3(b"authority-snapshot"),
        },
        RetentionExternalGenerationBuildRequest {
            sources,
            policies: policies(),
            config,
            expected,
            emergency_reserve_bytes: 0,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
        build_resources,
        scratch,
        scrub_resources.clone(),
        scrub_config(config),
        ResourceBudget::new(
            100_000,
            512 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        ),
    )
    .unwrap();

    let published = store
        .publish_workspace(manifest_seed.clone(), Box::new(producer))
        .unwrap();
    assert_eq!(
        published.manifest.body.files.len(),
        RETENTION_GENERATION_FILE_COUNT
    );
    assert!(published.output.verification.full_artifact);
    assert_eq!(published.workspace.final_open_calls, 8);
    assert!(
        published.workspace.final_read_bytes > published.manifest.body.total_bytes,
        "readback digest plus semantic verification must reread final files"
    );
    assert_eq!(published.workspace.final_read_errors, 0);
    assert_eq!(scans.load(Ordering::Relaxed), 8);
    assert_eq!(memory.usage().used, 0);
    assert!(fs::read_dir(&scratch_path).unwrap().next().is_none());

    let manifest_digest = published.manifest.manifest_digest.clone();
    let receipt = published
        .output
        .into_receipt::<RetentionGenerationPublicationReceipt>()
        .unwrap();
    assert_eq!(receipt.authority.head, 103);
    assert_eq!(receipt.build.generation.records, 4);
    assert_eq!(receipt.scrub.checked_artifacts, 1);
    assert_eq!(receipt.scrub.checked_dependencies, 2);
    assert!(receipt.scrub.authority_cross_check_required);

    let snapshot = store
        .open_range(&manifest_seed.key, &manifest_digest)
        .unwrap();
    let mut budget = ResourceBudget::new(
        100_000,
        512 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let reopened = scrub_retention_generation(
        &snapshot,
        &scrub_resources,
        scrub_config(config),
        &mut budget,
    )
    .unwrap();
    assert_eq!(
        reopened.manifest_digest_read_bytes,
        published.manifest.body.total_bytes
    );
    assert!(reopened.full_artifact);

    let provider_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let provider_codecs = PageCodecRuntime::with_builtins(provider_memory.clone()).unwrap();
    let provider_resources =
        PagedRetentionResources::new(provider_memory.clone(), provider_codecs.clone()).unwrap();
    let provider_configuration = provider_config(config);
    let memory_plan =
        plan_paged_retention_memory(provider_configuration, &provider_codecs).unwrap();
    assert!(memory_plan.open_peak_bytes <= provider_memory.usage().limit as u64);
    let mut overflowing_configuration = provider_configuration;
    overflowing_configuration.queries.maximum_dependencies = usize::MAX;
    assert!(plan_paged_retention_memory(overflowing_configuration, &provider_codecs).is_err());
    let before_open = store.range_read_snapshot();
    let mut wrong_descriptor = provider_descriptor();
    wrong_descriptor.generation = Generation(102);
    let error = PagedRetentionProvider::open(
        wrong_descriptor,
        snapshot.clone(),
        provider_configuration,
        provider_resources.clone(),
        &mut ResourceBudget::new(
            100,
            64 * 1024 * 1024,
            Deadline::after(Duration::from_secs(5)),
        ),
    )
    .unwrap_err();
    assert_eq!(error.code, "PAGED_RETENTION_PROVIDER_CONTRACT");
    assert_eq!(store.range_read_snapshot(), before_open);

    let constrained = SharedMemoryBudget::new(memory_plan.open_peak_bytes as usize - 1);
    let constrained_codecs = PageCodecRuntime::with_builtins(constrained.clone()).unwrap();
    let constrained_resources =
        PagedRetentionResources::new(constrained.clone(), constrained_codecs).unwrap();
    let before_memory_rejection = store.range_read_snapshot();
    assert!(
        PagedRetentionProvider::open(
            provider_descriptor(),
            snapshot.clone(),
            provider_configuration,
            constrained_resources,
            &mut ResourceBudget::new(
                100,
                64 * 1024 * 1024,
                Deadline::after(Duration::from_secs(5)),
            ),
        )
        .is_err()
    );
    assert_eq!(store.range_read_snapshot(), before_memory_rejection);
    assert_eq!(constrained.usage().used, 0);

    let operation_limit = memory_plan
        .retained_bytes
        .checked_add(memory_plan.due_operation_peak_bytes)
        .unwrap() as usize
        - 1;
    let operation_memory = SharedMemoryBudget::new(operation_limit);
    let operation_codecs = PageCodecRuntime::with_builtins(operation_memory.clone()).unwrap();
    let operation_resources =
        PagedRetentionResources::new(operation_memory.clone(), operation_codecs).unwrap();
    let mut operation_open_budget = ResourceBudget::new(
        100,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    let operation_provider = PagedRetentionProvider::open(
        provider_descriptor(),
        snapshot.clone(),
        provider_configuration,
        operation_resources,
        &mut operation_open_budget,
    )
    .unwrap();
    let before_operation_rejection = store.range_read_snapshot();
    let mut operation_budget =
        ResourceBudget::new(8, 16 * 1024 * 1024, Deadline::after(Duration::from_secs(5)));
    assert!(
        operation_provider
            .due_artifacts(
                &TenantId::parse("tenant").unwrap(),
                1_000,
                None,
                1,
                &mut operation_budget,
            )
            .is_err()
    );
    assert_eq!(store.range_read_snapshot(), before_operation_rejection);
    drop(operation_provider);
    assert_eq!(operation_memory.usage().used, 0);

    let mut open_budget = ResourceBudget::new(
        100,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    let provider = PagedRetentionProvider::open(
        provider_descriptor(),
        snapshot,
        provider_configuration,
        provider_resources,
        &mut open_budget,
    )
    .unwrap();
    assert_eq!(
        provider_memory.usage().used as u64,
        provider.memory_plan().retained_bytes
    );
    let tenant = TenantId::parse("tenant").unwrap();
    let artifact_id = ResourceId::parse("artifact").unwrap();
    let mut due_budget =
        ResourceBudget::new(8, 16 * 1024 * 1024, Deadline::after(Duration::from_secs(5)));
    let due = provider
        .due_artifacts(&tenant, 1_000, None, 1, &mut due_budget)
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].artifact_id, artifact_id);
    let mut continuation_budget =
        ResourceBudget::new(8, 16 * 1024 * 1024, Deadline::after(Duration::from_secs(5)));
    assert!(
        provider
            .due_artifacts(
                &tenant,
                1_000,
                Some(&due[0].cursor()),
                1,
                &mut continuation_budget,
            )
            .unwrap()
            .is_empty()
    );

    let mut rejected_sink = Vec::new();
    let mut limited_budget = ResourceBudget::new(
        16,
        32 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    assert!(
        provider
            .dependencies(
                &tenant,
                &artifact_id,
                CommitSeq(103),
                RetentionDependencyLimits {
                    max_dependencies: 1,
                },
                &mut limited_budget,
                &mut |dependency| {
                    rejected_sink.push(dependency);
                    Ok(())
                },
            )
            .is_err()
    );
    assert!(rejected_sink.is_empty());

    let mut dependencies = Vec::new();
    let mut dependency_budget = ResourceBudget::new(
        16,
        32 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    let summary = provider
        .dependencies(
            &tenant,
            &artifact_id,
            CommitSeq(103),
            RetentionDependencyLimits {
                max_dependencies: 2,
            },
            &mut dependency_budget,
            &mut |dependency| {
                dependencies.push(dependency);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(summary.chunks, 1);
    assert_eq!(summary.claims, 1);
    assert_eq!(dependencies.len(), 2);

    let mut verify_budget = ResourceBudget::new(
        100_000,
        512 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let verification = provider.verify(&mut verify_budget).unwrap();
    assert!(verification.full_artifact);
    assert_eq!(verification.checked_artifacts, 1);
    assert_eq!(verification.checked_dependencies, 2);
    drop(provider);
    assert_eq!(provider_memory.usage().used, 0);
}
