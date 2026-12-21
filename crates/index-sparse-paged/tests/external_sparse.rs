use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::sparse::{
    SparseDocument, SparseDocumentKey, SparseEmbedding, SparseEntry, SparseIndexQuery,
    SparseInferenceUsage, SparseModelIdentity, SparseOutputTransform,
};
use cognivium_index_api::{
    ArtifactByteSource, ArtifactKey, ArtifactManifestSeed, ArtifactStore, ExternalBuildSourceShape,
    FormatVersion, IndexDelta, IndexDeltaSource, IndexDescriptor, IndexIntegrityDepth,
    IndexProvider, IndexWatermark, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_sparse_paged::{
    BufferedSparseArtifactLimits, DocumentDirectoryLimits, PagedSparseConfig,
    PagedSparseIndexProvider, PagedSparseQueryLimits, PagedSparseResources,
    PostingArtifactBuildLimits, PostingExtentReadLimits, PostingPageLimits, SPARSE_DOCUMENTS_FILE,
    SPARSE_META_FILE, SPARSE_POSTINGS_FILE, SPARSE_TERMS_FILE, SparseArtifactMetaLimits,
    SparseDeltaLimits, SparseExternalBuildConfig, TermDirectoryLimits,
    build_buffered_sparse_artifact,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};

fn identity() -> SparseModelIdentity {
    SparseModelIdentity {
        provider_id: ProviderId::parse("fixture.sparse-external").unwrap(),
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
        leaf_page_bytes: 512,
        maximum_root_bytes: 256 * 1024,
        maximum_entries: 512,
        maximum_leaves: 512,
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
        maximum_terms: 512,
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
                maximum_terms: 512,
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
            maximum_scratch_bytes: 512 * 1024 * 1024,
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
            let entries = (0..8)
                .map(|offset| SparseEntry {
                    term_id: ((ordinal + offset * 17) % 257) as u32,
                    weight: (offset + 1) as f32 / 8.0,
                })
                .collect::<Vec<_>>();
            let mut entries = entries;
            entries.sort_by_key(|entry| entry.term_id);
            entries.dedup_by_key(|entry| entry.term_id);
            SparseDocument {
                key: SparseDocumentKey {
                    tenant: TenantId::parse(if ordinal % 2 == 0 { "alpha" } else { "beta" })
                        .unwrap(),
                    resource_id: ResourceId::parse(format!("doc-{ordinal:05}")).unwrap(),
                },
                source_commit: CommitSeq(41),
                embedding: SparseEmbedding {
                    identity: identity(),
                    usage: SparseInferenceUsage {
                        input_bytes: 32,
                        token_count: 8,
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
    fn new(values: Vec<SparseDocument>, snapshot: CommitSeq) -> Self {
        let records = values.len() as u64;
        let record_bytes = values
            .iter()
            .map(|document| {
                document.embedding.usage.input_bytes
                    + document.key.tenant.as_str().len() as u64
                    + document.key.resource_id.as_str().len() as u64
                    + document.embedding.entries.len() as u64 * 8
                    + 512
            })
            .collect::<Vec<_>>();
        Self {
            shape: ExternalBuildSourceShape {
                snapshot,
                maximum_records: records,
                maximum_input_bytes: record_bytes.iter().sum(),
                maximum_record_bytes: record_bytes.into_iter().max().unwrap_or(0),
                maximum_text_bytes: if records == 0 { 0 } else { 32 },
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

fn read_all(source: &dyn ArtifactByteSource) -> Vec<u8> {
    let mut bytes = vec![0; source.len() as usize];
    source.read_exact_at(0, &mut bytes).unwrap();
    bytes
}

#[test]
fn multi_run_external_generation_is_byte_exact_queryable_and_fully_scrubbable() {
    let config = config();
    config.validate().unwrap();
    let provider = PagedSparseIndexProvider::new(
        ProviderId::parse("builtin.sparse.paged").unwrap(),
        PagedSparseResources::isolated(128 * 1024 * 1024),
    );
    let encoded = serde_json::to_vec(&config).unwrap();
    let normalized = provider.normalize_config(&encoded).unwrap();
    let digest = provider.validate(&normalized).unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-sparse").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: cognivium_index_sparse_paged::PAGED_SPARSE_FORMAT,
        generation: Generation(7),
        config_digest: digest,
    };
    let values = documents(96);
    let mut sorted = values.clone();
    sorted.sort_by(|left, right| left.key.cmp(&right.key));
    let buffered = build_buffered_sparse_artifact(
        &config.model,
        descriptor.config_digest.clone(),
        CommitSeq(41),
        &sorted,
        config.build,
    )
    .unwrap();
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let runtime = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let watermark = IndexWatermark {
        base_seq: CommitSeq(41),
        delta_seq: CommitSeq(41),
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    let mut source = SparseSource::new(values, CommitSeq(41));
    let published = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            ArtifactManifestSeed {
                format: descriptor.format,
                key: ArtifactKey {
                    index_id: descriptor.id.clone(),
                    generation: descriptor.generation,
                },
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
            &mut source,
        )
        .unwrap();
    assert!(published.output.receipt.spill_runs > 1);
    assert!(published.output.receipt.merge_passes > 1);
    assert_eq!(published.output.receipt.output_records, 96);
    assert_eq!(
        published.workspace.scratch_peak_entries,
        published.output.receipt.scratch_peak_entries
    );
    let range = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    assert_eq!(
        read_all(range.files[SPARSE_META_FILE].source.as_ref()),
        buffered.meta
    );
    assert_eq!(
        read_all(range.files[SPARSE_TERMS_FILE].source.as_ref()),
        buffered.term_directory
    );
    assert_eq!(
        read_all(range.files[SPARSE_POSTINGS_FILE].source.as_ref()),
        buffered.postings
    );
    assert_eq!(
        read_all(range.files[SPARSE_DOCUMENTS_FILE].source.as_ref()),
        buffered.documents
    );

    let index = runtime
        .open_range(&provider, descriptor, &normalized, range)
        .unwrap();
    let query_embedding = SparseEmbedding {
        identity: identity(),
        entries: vec![SparseEntry {
            term_id: 17,
            weight: 1.0,
        }],
        usage: SparseInferenceUsage {
            input_bytes: 4,
            token_count: 1,
            output_non_zero: 1,
        },
    };
    let mut query_budget = ResourceBudget::new(
        100_000,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let query = SparseIndexQuery {
        tenant: TenantId::parse("alpha").unwrap(),
        embedding: query_embedding,
        limit: 20,
        snapshot: CommitSeq(41),
    };
    let before = store.range_read_snapshot();
    let mut warm = query_budget.clone();
    let hits = index.search_sparse(&query, &mut query_budget).unwrap();
    assert!(!hits.ids.is_empty());
    let cold = store.range_read_snapshot();
    let next = index.search_sparse(&query, &mut warm).unwrap();
    let hot = store.range_read_snapshot();
    assert_eq!(next.scores, hits.scores);
    assert_eq!(query_budget.remaining_io_bytes(), warm.remaining_io_bytes());
    assert_eq!(
        query_budget.remaining_candidates(),
        warm.remaining_candidates()
    );
    eprintln!(
        "sparse backend cold={} hot={} logical={}",
        cold.backend_calls - before.backend_calls,
        hot.backend_calls - cold.backend_calls,
        64 * 1024 * 1024 - warm.remaining_io_bytes()
    );
    assert!(cold.backend_calls > before.backend_calls);
    assert_eq!(cold.backend_calls, hot.backend_calls);
    let plan = index.prepare_sparse(&query, &mut warm).unwrap();
    assert!(plan.retained_bytes() > 0);
    for mode in [
        cognivium_index_api::sparse::SparseRankMode::Exhaustive,
        cognivium_index_api::sparse::SparseRankMode::MaxScore,
        cognivium_index_api::sparse::SparseRankMode::BlockMaxWand,
    ] {
        let mut budget = ResourceBudget::new(100_000, 1, Deadline::after(Duration::from_secs(1)));
        let (prepared, stats) = plan.search(&query, mode, None, &mut budget).unwrap();
        assert_eq!(prepared.scores, hits.scores);
        assert_eq!(prepared.filter_provenance, hits.filter_provenance);
        assert!(!prepared.authoritative_acl_checked);
        assert_eq!(
            stats.candidates,
            100_000 - query_budget.remaining_candidates()
        );
        assert_eq!(budget.remaining_io_bytes(), 1);
    }
    drop(plan);
    let mut scrub_budget = ResourceBudget::new(
        1_000_000,
        128 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let scrub = index.scrub(&mut scrub_budget).unwrap();
    assert_eq!(scrub.depth, IndexIntegrityDepth::FullArtifact);
    assert_eq!(scrub.checked_files, 4);
    assert!(store.range_read_snapshot().backend_calls > hot.backend_calls);
    assert_eq!(runtime.snapshot().external_build_admissions, 1);
}

#[test]
fn empty_external_generation_uses_canonical_four_file_artifact() {
    let config = config();
    let provider = PagedSparseIndexProvider::new(
        ProviderId::parse("builtin.sparse.paged").unwrap(),
        PagedSparseResources::isolated(16 * 1024 * 1024),
    );
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    let digest = provider.validate(&normalized).unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-sparse").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: cognivium_index_sparse_paged::PAGED_SPARSE_FORMAT,
        generation: Generation(8),
        config_digest: digest,
    };
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let runtime = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let mut source = SparseSource::new(Vec::new(), CommitSeq(9));
    let watermark = IndexWatermark {
        base_seq: CommitSeq(9),
        delta_seq: CommitSeq(9),
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    let published = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            ArtifactManifestSeed {
                format: descriptor.format,
                key: ArtifactKey {
                    index_id: descriptor.id.clone(),
                    generation: descriptor.generation,
                },
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
            &mut source,
        )
        .unwrap();
    assert_eq!(published.output.receipt.spill_runs, 0);
    assert_eq!(published.output.receipt.output_records, 0);
    assert_eq!(published.manifest.body.files.len(), 4);
}

#[test]
fn external_capacity_plan_rejects_before_source_consumption() {
    let mut config = config();
    config.external.maximum_final_bytes = 1;
    let provider = PagedSparseIndexProvider::new(
        ProviderId::parse("builtin.sparse.paged").unwrap(),
        PagedSparseResources::isolated(16 * 1024 * 1024),
    );
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    let digest = provider.validate(&normalized).unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-sparse").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: cognivium_index_sparse_paged::PAGED_SPARSE_FORMAT,
        generation: Generation(9),
        config_digest: digest,
    };
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let runtime = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let values = documents(4);
    let mut source = SparseSource::new(values, CommitSeq(41));
    let seed = ArtifactManifestSeed {
        format: descriptor.format,
        key: ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        },
        provider: descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(&descriptor).unwrap(),
        config_digest: descriptor.config_digest.clone(),
        watermark: IndexWatermark {
            base_seq: CommitSeq(41),
            delta_seq: CommitSeq(41),
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
    };

    let error = runtime
        .build_external_and_publish(
            &provider,
            descriptor,
            &normalized,
            &store,
            seed,
            &mut source,
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_SPARSE_LIMIT");
    assert_eq!(source.values.len(), 4);
    assert_eq!(runtime.snapshot().external_build_admissions, 0);
    assert_eq!(runtime.snapshot().external_build_rejections, 1);
}
