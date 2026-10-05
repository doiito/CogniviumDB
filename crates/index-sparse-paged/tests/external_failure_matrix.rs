use std::fs;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::sparse::{
    SparseDocument, SparseDocumentKey, SparseEmbedding, SparseEntry, SparseIndexQuery,
    SparseInferenceUsage, SparseModelIdentity, SparseOutputTransform,
};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, ExternalBuildSourceShape, FormatVersion,
    IndexDelta, IndexDeltaSource, IndexDescriptor, IndexProvider, IndexWatermark,
    descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_sparse_paged::{
    BufferedSparseArtifactLimits, DocumentDirectoryLimits, PagedSparseConfig,
    PagedSparseIndexProvider, PagedSparseQueryLimits, PagedSparseResources,
    PostingArtifactBuildLimits, PostingExtentReadLimits, PostingPageLimits,
    SparseArtifactMetaLimits, SparseDeltaLimits, SparseExternalBuildConfig, TermDirectoryLimits,
};
use cognivium_index_testkit::{
    FaultController, FaultEffect, FaultPhase, FaultSpec, FaultingExternalBuilder, FaultingSource,
};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};

const SNAPSHOT: CommitSeq = CommitSeq(41);

fn identity() -> SparseModelIdentity {
    SparseModelIdentity {
        provider_id: ProviderId::parse("fixture.sparse-external-faults").unwrap(),
        format: FormatVersion { major: 1, minor: 0 },
        revision: "fixture-v1".into(),
        model_digest: Digest::blake3(b"model"),
        tokenizer_digest: Digest::blake3(b"tokenizer"),
        vocabulary_digest: Digest::blake3(b"vocabulary"),
        pipeline_digest: Digest::blake3(b"fixture-pipeline"),
        vocabulary_size: 512,
        output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
    }
}

fn config() -> PagedSparseConfig {
    let terms = TermDirectoryLimits {
        leaf_page_bytes: 4 * 1024,
        maximum_root_bytes: 1024 * 1024,
        maximum_entries: 2_048,
        maximum_leaves: 1_000,
        maximum_tenant_bytes: 64,
        maximum_resource_id_bytes: 64,
        maximum_directory_bytes: 4 * 1024 * 1024,
    };
    let documents = DocumentDirectoryLimits {
        leaf_page_bytes: 512,
        maximum_root_bytes: 256 * 1024,
        maximum_entries: 1_000,
        maximum_leaves: 1_000,
        maximum_tenant_bytes: 64,
        maximum_resource_id_bytes: 64,
        maximum_directory_bytes: 4 * 1024 * 1024,
        maximum_total_sparse_entries: 100_000,
    };
    let page = PostingPageLimits {
        maximum_page_bytes: 512,
        maximum_records: 8,
        maximum_tenant_bytes: 64,
        maximum_resource_id_bytes: 64,
    };
    let meta = SparseArtifactMetaLimits {
        maximum_meta_bytes: 64 * 1024,
        maximum_documents: 1_000,
        maximum_terms: 2_048,
        maximum_postings: 100_000,
        maximum_pages: 100_000,
        maximum_binary_file_bytes: 8 * 1024 * 1024,
    };
    PagedSparseConfig {
        model: identity(),
        build: BufferedSparseArtifactLimits {
            postings: PostingArtifactBuildLimits {
                page,
                directory: terms,
                maximum_terms: 2_048,
                maximum_total_postings: 100_000,
                maximum_postings_bytes: 8 * 1024 * 1024,
            },
            documents,
            meta,
            maximum_entries_per_document: 32,
        },
        query: PagedSparseQueryLimits {
            meta,
            terms,
            documents,
            postings: PostingExtentReadLimits {
                page,
                maximum_extent_bytes: 8 * 1024 * 1024,
                maximum_pages: 100_000,
                maximum_postings: 100_000,
            },
            maximum_query_non_zero: 32,
            maximum_result_limit: 1_000,
            maximum_query_candidates: 100_000,
            maximum_query_io_bytes: 64 * 1024 * 1024,
            candidate_memory_bytes: 256,
            decoded_posting_memory_bytes: 256,
            fixed_query_memory_bytes: 64 * 1024,
        },
        delta: SparseDeltaLimits {
            maximum_documents: 1_000,
            maximum_total_entries: 100_000,
            maximum_entries_per_document: 32,
            maximum_changed_documents: 1_000,
            maximum_overlay_postings: 100_000,
            maximum_resident_bytes: 32 * 1024 * 1024,
            maximum_apply_io_bytes: 64 * 1024 * 1024,
        },
        external: SparseExternalBuildConfig {
            run_memory_bytes: 64 * 1024,
            read_window_bytes: 64 * 1024,
            fan_in: 2,
            maximum_runs: 1_000,
            maximum_merge_passes: 16,
            maximum_scratch_bytes: 128 * 1024 * 1024,
            maximum_final_bytes: 64 * 1024 * 1024,
        },
        maximum_open_io_bytes: 16 * 1024 * 1024,
        open_deadline_millis: 30_000,
        scrub_buffer_bytes: 1024 * 1024,
        overlay_pool_bytes: 64 * 1024 * 1024,
    }
}

fn documents(count: usize) -> Vec<SparseDocument> {
    (0..count)
        .rev()
        .map(|ordinal| {
            let mut entries = (0..12)
                .map(|offset| SparseEntry {
                    term_id: ((ordinal * 19 + offset * 31) % 509) as u32,
                    weight: (offset + 1) as f32 / 12.0,
                })
                .collect::<Vec<_>>();
            entries.sort_by_key(|entry| entry.term_id);
            entries.dedup_by_key(|entry| entry.term_id);
            SparseDocument {
                key: SparseDocumentKey {
                    tenant: TenantId::parse(if ordinal % 2 == 0 { "alpha" } else { "beta" })
                        .unwrap(),
                    resource_id: ResourceId::parse(format!("doc-{ordinal:05}")).unwrap(),
                },
                source_commit: SNAPSHOT,
                embedding: SparseEmbedding {
                    identity: identity(),
                    usage: SparseInferenceUsage {
                        input_bytes: 48,
                        token_count: 12,
                        output_non_zero: entries.len() as u32,
                    },
                    entries,
                },
            }
        })
        .collect()
}

#[derive(Debug)]
struct SparseSource {
    shape: ExternalBuildSourceShape,
    values: std::vec::IntoIter<SparseDocument>,
}

impl SparseSource {
    fn new(values: Vec<SparseDocument>) -> Self {
        let records = values.len() as u64;
        let bytes = values.iter().map(record_bytes).collect::<Vec<_>>();
        Self {
            shape: ExternalBuildSourceShape {
                snapshot: SNAPSHOT,
                maximum_records: records,
                maximum_input_bytes: bytes.iter().sum(),
                maximum_record_bytes: bytes.into_iter().max().unwrap_or(0),
                maximum_text_bytes: if records == 0 { 0 } else { 48 },
            },
            values: values.into_iter(),
        }
    }
}

impl IndexDeltaSource for SparseSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Err(StableError::new(
            "TEST_TYPED_SOURCE",
            "typed sparse source cannot emit generic deltas",
        ))
    }

    fn next_sparse(&mut self) -> Result<Option<SparseDocument>> {
        Ok(self.values.next())
    }
}

fn record_bytes(document: &SparseDocument) -> u64 {
    document.embedding.usage.input_bytes
        + document.key.tenant.as_str().len() as u64
        + document.key.resource_id.as_str().len() as u64
        + document.embedding.entries.len() as u64 * 8
        + 512
}

struct Fixture {
    provider: PagedSparseIndexProvider,
    normalized: Vec<u8>,
}

impl Fixture {
    fn new() -> Self {
        let provider = PagedSparseIndexProvider::new(
            ProviderId::parse("builtin.sparse.paged").unwrap(),
            PagedSparseResources::isolated(128 * 1024 * 1024),
        );
        let normalized = provider
            .normalize_config(&serde_json::to_vec(&config()).unwrap())
            .unwrap();
        Self {
            provider,
            normalized,
        }
    }

    fn descriptor(&self, generation: u64) -> IndexDescriptor {
        IndexDescriptor {
            id: IndexId::parse("claim-sparse-fault-matrix").unwrap(),
            provider: self.provider.provider_id(),
            domain: Domain::Claim,
            capabilities: self.provider.capabilities(),
            format: cognivium_index_sparse_paged::PAGED_SPARSE_FORMAT,
            generation: Generation(generation),
            config_digest: self.provider.validate(&self.normalized).unwrap(),
        }
    }

    fn seed(&self, descriptor: &IndexDescriptor) -> ArtifactManifestSeed {
        ArtifactManifestSeed {
            format: descriptor.format,
            key: ArtifactKey {
                index_id: descriptor.id.clone(),
                generation: descriptor.generation,
            },
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            watermark: IndexWatermark {
                base_seq: SNAPSHOT,
                delta_seq: SNAPSHOT,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
        }
    }

    fn publish(
        &self,
        store: &LocalArtifactStore,
        generation: u64,
        fault: Option<FaultSpec>,
    ) -> Result<cognivium_index_api::ExternalPublishedArtifacts> {
        let descriptor = self.descriptor(generation);
        let values = documents(96);
        let shape = SparseSource::new(values.clone()).shape;
        let plan = self
            .provider
            .external_build_plan(&descriptor, &self.normalized, shape)?;
        let builder = self
            .provider
            .create_external(descriptor.clone(), &self.normalized, plan)?;
        let mut source: Box<dyn IndexDeltaSource> = Box::new(SparseSource::new(values));
        let builder: Box<dyn cognivium_index_api::ExternalIndexBuilder> = if let Some(spec) = fault
        {
            let controller = FaultController::new(spec)?;
            source = Box::new(FaultingSource::new(source, controller.clone()));
            Box::new(FaultingExternalBuilder::new(builder, controller))
        } else {
            builder
        };
        store.publish_external(self.seed(&descriptor), source.as_mut(), plan, builder)
    }

    fn query_digest(
        &self,
        store: &LocalArtifactStore,
        generation: u64,
        manifest_digest: &Digest,
    ) -> Digest {
        let descriptor = self.descriptor(generation);
        let range = store
            .open_range(
                &ArtifactKey {
                    index_id: descriptor.id.clone(),
                    generation: descriptor.generation,
                },
                manifest_digest,
            )
            .unwrap();
        let index = self
            .provider
            .open_range(descriptor, &self.normalized, range)
            .unwrap();
        let mut budget = ResourceBudget::new(
            100_000,
            64 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        );
        let hits = index
            .search_sparse(
                &SparseIndexQuery {
                    tenant: TenantId::parse("alpha").unwrap(),
                    embedding: SparseEmbedding {
                        identity: identity(),
                        entries: vec![SparseEntry {
                            term_id: 31,
                            weight: 1.0,
                        }],
                        usage: SparseInferenceUsage {
                            input_bytes: 4,
                            token_count: 1,
                            output_non_zero: 1,
                        },
                    },
                    limit: 20,
                    snapshot: SNAPSHOT,
                },
                &mut budget,
            )
            .unwrap();
        Digest::blake3(&serde_json::to_vec(&hits).unwrap())
    }
}

fn error_cases() -> Vec<FaultSpec> {
    let mut cases = vec![
        spec(FaultPhase::SourceNext, 1, FaultEffect::Error),
        spec(FaultPhase::SourceNext, 50, FaultEffect::Error),
        spec(FaultPhase::ScratchWrite, 1, FaultEffect::Error),
        spec(FaultPhase::ScratchWrite, 2, FaultEffect::Error),
        spec(FaultPhase::ScratchWrite, 1, FaultEffect::PartialWrite),
        spec(FaultPhase::ScratchRead, 1, FaultEffect::ReadError),
        spec(FaultPhase::ScratchRead, 1, FaultEffect::CorruptRead),
        spec(FaultPhase::ScratchOpen, 1, FaultEffect::Error),
        spec(FaultPhase::ScratchRemove, 1, FaultEffect::Error),
        spec(FaultPhase::FinalWrite, 1, FaultEffect::PartialWrite),
        spec(FaultPhase::FinalRead, 1, FaultEffect::ReadError),
        spec(FaultPhase::FinalRead, 1, FaultEffect::CorruptRead),
    ];
    for occurrence in 1..=4 {
        cases.push(spec(FaultPhase::FinalWrite, occurrence, FaultEffect::Error));
        cases.push(spec(FaultPhase::FinalOpen, occurrence, FaultEffect::Error));
    }
    cases
}

fn process_exit_cases() -> Vec<FaultSpec> {
    let mut cases = vec![
        spec(FaultPhase::SourceNext, 1, FaultEffect::ProcessExit),
        spec(FaultPhase::SourceNext, 50, FaultEffect::ProcessExit),
        spec(FaultPhase::ScratchWrite, 1, FaultEffect::ProcessExit),
        spec(FaultPhase::ScratchWrite, 2, FaultEffect::ProcessExit),
        spec(FaultPhase::ScratchRead, 1, FaultEffect::ProcessExit),
        spec(FaultPhase::ScratchOpen, 1, FaultEffect::ProcessExit),
        spec(FaultPhase::ScratchRemove, 1, FaultEffect::ProcessExit),
        spec(FaultPhase::FinalRead, 1, FaultEffect::ProcessExit),
    ];
    for occurrence in 1..=4 {
        cases.push(spec(
            FaultPhase::FinalWrite,
            occurrence,
            FaultEffect::ProcessExit,
        ));
        cases.push(spec(
            FaultPhase::FinalOpen,
            occurrence,
            FaultEffect::ProcessExit,
        ));
    }
    cases
}

fn panic_cases() -> Vec<FaultSpec> {
    [
        FaultPhase::SourceNext,
        FaultPhase::ScratchWrite,
        FaultPhase::ScratchRead,
        FaultPhase::ScratchOpen,
        FaultPhase::ScratchRemove,
        FaultPhase::FinalWrite,
        FaultPhase::FinalOpen,
        FaultPhase::FinalRead,
    ]
    .into_iter()
    .map(|phase| spec(phase, 1, FaultEffect::Panic))
    .collect()
}

fn spec(phase: FaultPhase, occurrence: u64, effect: FaultEffect) -> FaultSpec {
    FaultSpec {
        phase,
        occurrence,
        effect,
    }
}

fn assert_staging_empty(root: &std::path::Path) {
    assert!(
        fs::read_dir(root.join("staging"))
            .unwrap()
            .all(|entry| entry.unwrap().file_name() == ".layout-v1")
    );
}

#[test]
fn real_sparse_external_error_matrix_preserves_old_generation_and_retry() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let store = LocalArtifactStore::open_with_governor(root.path(), governor.clone()).unwrap();
    let fixture = Fixture::new();
    let old = fixture.publish(&store, 1, None).unwrap();
    assert!(old.output.receipt.spill_runs > 1);
    assert!(old.output.receipt.merge_passes > 1);
    let old_digest = fixture.query_digest(&store, 1, &old.manifest.manifest_digest);

    for (offset, fault) in error_cases().into_iter().enumerate() {
        let generation = 100 + offset as u64;
        assert!(
            fixture.publish(&store, generation, Some(fault)).is_err(),
            "{fault:?}"
        );
        assert!(
            !store
                .contains(&fixture.seed(&fixture.descriptor(generation)).key)
                .unwrap(),
            "{fault:?}"
        );
        assert_staging_empty(root.path());
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
        assert_eq!(
            fixture.query_digest(&store, 1, &old.manifest.manifest_digest),
            old_digest,
            "{fault:?}"
        );
    }
    fixture.publish(&store, 500, None).unwrap();
}

#[test]
fn real_sparse_external_panic_matrix_releases_owned_state_and_retry() {
    for (offset, fault) in panic_cases().into_iter().enumerate() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let store = LocalArtifactStore::open_with_governor(root.path(), governor.clone()).unwrap();
        let fixture = Fixture::new();
        let generation = 600 + offset as u64;
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = fixture.publish(&store, generation, Some(fault));
        }));
        assert!(unwind.is_err(), "{fault:?}");
        assert!(
            !store
                .contains(&fixture.seed(&fixture.descriptor(generation)).key)
                .unwrap()
        );
        assert_staging_empty(root.path());
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
        fixture.publish(&store, generation + 100, None).unwrap();
    }
}

#[test]
fn real_sparse_external_process_exit_matrix_reconciles_and_retries() {
    for (offset, fault) in process_exit_cases().into_iter().enumerate() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let generation = 800 + offset as u64;
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("sparse_external_fault_process_probe")
            .arg("--nocapture")
            .env("COGNIVIUM_SPARSE_FAULT_ROOT", root.path())
            .env("COGNIVIUM_SPARSE_FAULT_GENERATION", generation.to_string())
            .env(
                "COGNIVIUM_SPARSE_FAULT_SPEC",
                serde_json::to_string(&fault).unwrap(),
            )
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86), "{fault:?}");

        let store = LocalArtifactStore::open(root.path()).unwrap();
        let fixture = Fixture::new();
        assert_staging_empty(root.path());
        assert!(
            !store
                .contains(&fixture.seed(&fixture.descriptor(generation)).key)
                .unwrap(),
            "{fault:?}"
        );
        fixture.publish(&store, generation + 100, None).unwrap();
    }
}

#[test]
fn sparse_external_fault_process_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_SPARSE_FAULT_ROOT") else {
        return;
    };
    let generation: u64 = std::env::var("COGNIVIUM_SPARSE_FAULT_GENERATION")
        .unwrap()
        .parse()
        .unwrap();
    let fault: FaultSpec =
        serde_json::from_str(&std::env::var("COGNIVIUM_SPARSE_FAULT_SPEC").unwrap()).unwrap();
    let store = LocalArtifactStore::open(root).unwrap();
    let fixture = Fixture::new();
    let _ = fixture.publish(&store, generation, Some(fault));
    panic!("process-exit fault was not reached: {fault:?}");
}
