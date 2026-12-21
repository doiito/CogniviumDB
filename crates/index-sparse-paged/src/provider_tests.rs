use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::sparse::{
    SparseDocument, SparseDocumentKey, SparseEmbedding, SparseEntry, SparseIndexQuery,
    SparseInferenceUsage, SparseMutation, SparseOutputTransform,
};
use cognivium_index_api::{
    ArtifactByteSource, ArtifactFile, ArtifactKey, ArtifactManifest, ArtifactManifestBody,
    ArtifactManifestSeed, ArtifactRangeFile, ArtifactRangeSnapshot, CapabilitySet,
    ConsistencyCapability, FormatVersion, IndexDescriptor, IndexProvider, QueryCapability,
    descriptor_digest,
};
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};

use super::*;

#[derive(Debug)]
struct Bytes(Vec<u8>);

impl ArtifactByteSource for Bytes {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = offset as usize;
        let end = start
            .checked_add(output.len())
            .ok_or(io::ErrorKind::InvalidInput)?;
        output.copy_from_slice(self.0.get(start..end).ok_or(io::ErrorKind::UnexpectedEof)?);
        Ok(())
    }
}

fn identity() -> cognivium_index_api::sparse::SparseModelIdentity {
    cognivium_index_api::sparse::SparseModelIdentity {
        provider_id: ProviderId::parse("fixture.sparse-model").unwrap(),
        format: FormatVersion { major: 1, minor: 0 },
        revision: "fixture-v1".into(),
        model_digest: Digest::blake3(b"model"),
        tokenizer_digest: Digest::blake3(b"tokenizer"),
        vocabulary_digest: Digest::blake3(b"vocabulary"),
        pipeline_digest: Digest::blake3(b"fixture-pipeline"),
        vocabulary_size: 128,
        output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
    }
}

fn config() -> PagedSparseConfig {
    let terms = TermDirectoryLimits {
        leaf_page_bytes: 256,
        maximum_root_bytes: 16 * 1024,
        maximum_entries: 100,
        maximum_leaves: 100,
        maximum_tenant_bytes: 32,
        maximum_resource_id_bytes: 64,
        maximum_directory_bytes: 1024 * 1024,
    };
    let documents = DocumentDirectoryLimits {
        leaf_page_bytes: 256,
        maximum_root_bytes: 16 * 1024,
        maximum_entries: 100,
        maximum_leaves: 100,
        maximum_tenant_bytes: 32,
        maximum_resource_id_bytes: 64,
        maximum_directory_bytes: 1024 * 1024,
        maximum_total_sparse_entries: 1_000,
    };
    let page = PostingPageLimits {
        maximum_page_bytes: 256,
        maximum_records: 2,
        maximum_tenant_bytes: 32,
        maximum_resource_id_bytes: 64,
    };
    let meta = SparseArtifactMetaLimits {
        maximum_meta_bytes: 16 * 1024,
        maximum_documents: 100,
        maximum_terms: 100,
        maximum_postings: 1_000,
        maximum_pages: 1_000,
        maximum_binary_file_bytes: 1024 * 1024,
    };
    PagedSparseConfig {
        model: identity(),
        build: BufferedSparseArtifactLimits {
            postings: PostingArtifactBuildLimits {
                page,
                directory: terms,
                maximum_terms: 100,
                maximum_total_postings: 1_000,
                maximum_postings_bytes: 1024 * 1024,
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
                maximum_extent_bytes: 1024 * 1024,
                maximum_pages: 100,
                maximum_postings: 1_000,
            },
            maximum_query_non_zero: 32,
            maximum_result_limit: 100,
            maximum_query_candidates: 100,
            maximum_query_io_bytes: 1024 * 1024,
            candidate_memory_bytes: 256,
            decoded_posting_memory_bytes: 128,
            fixed_query_memory_bytes: 4_096,
        },
        delta: SparseDeltaLimits {
            maximum_documents: 100,
            maximum_total_entries: 1_000,
            maximum_entries_per_document: 32,
            maximum_changed_documents: 100,
            maximum_overlay_postings: 1_000,
            maximum_resident_bytes: 1024 * 1024,
            maximum_apply_io_bytes: 1024 * 1024,
        },
        external: SparseExternalBuildConfig::default(),
        maximum_open_io_bytes: 4 * 1024 * 1024,
        open_deadline_millis: 10_000,
        scrub_buffer_bytes: 4_096,
        overlay_pool_bytes: 2 * 1024 * 1024,
    }
}

fn embedding(values: &[(u32, f32)]) -> SparseEmbedding {
    SparseEmbedding {
        identity: identity(),
        entries: values
            .iter()
            .map(|(term_id, weight)| SparseEntry {
                term_id: *term_id,
                weight: *weight,
            })
            .collect(),
        usage: SparseInferenceUsage {
            input_bytes: 8,
            token_count: 2,
            output_non_zero: values.len() as u32,
        },
    }
}

fn key(id: &str) -> SparseDocumentKey {
    SparseDocumentKey {
        tenant: TenantId::parse("tenant-a").unwrap(),
        resource_id: ResourceId::parse(id).unwrap(),
    }
}

fn documents() -> Vec<SparseDocument> {
    vec![
        SparseDocument {
            key: key("doc-1"),
            source_commit: CommitSeq(7),
            embedding: embedding(&[(1, 0.5), (7, 2.0)]),
        },
        SparseDocument {
            key: key("doc-2"),
            source_commit: CommitSeq(7),
            embedding: embedding(&[(1, 3.0), (7, 0.2)]),
        },
    ]
}

fn provider_and_descriptor() -> (PagedSparseIndexProvider, Vec<u8>, IndexDescriptor) {
    let provider = PagedSparseIndexProvider::new(
        ProviderId::parse("cognivium.sparse-paged").unwrap(),
        PagedSparseResources::isolated(4 * 1024 * 1024),
    );
    let config = serde_json::to_vec(&config()).unwrap();
    let normalized = provider.normalize_config(&config).unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("sparse-index").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Resource,
        capabilities: CapabilitySet {
            queries: BTreeSet::from([QueryCapability::LearnedSparse]),
            consistency: ConsistencyCapability::DeltaAware,
            supports_pre_filter: false,
            supports_delete: true,
        },
        format: crate::PAGED_SPARSE_FORMAT,
        generation: Generation(3),
        config_digest: provider.validate(&normalized).unwrap(),
    };
    (provider, normalized, descriptor)
}

fn budget(candidates: usize, bytes: u64) -> ResourceBudget {
    ResourceBudget::new(candidates, bytes, Deadline::after(Duration::from_secs(2)))
}

fn query(snapshot: u64) -> SparseIndexQuery {
    SparseIndexQuery {
        tenant: TenantId::parse("tenant-a").unwrap(),
        embedding: embedding(&[(1, 1.0)]),
        limit: 10,
        snapshot: CommitSeq(snapshot),
    }
}

fn range_snapshot(
    descriptor: &IndexDescriptor,
    watermark: cognivium_index_api::IndexWatermark,
    files: BTreeMap<String, Vec<u8>>,
) -> ArtifactRangeSnapshot {
    let metadata: BTreeMap<_, _> = files
        .iter()
        .map(|(name, bytes)| {
            (
                name.clone(),
                ArtifactFile {
                    bytes: bytes.len() as u64,
                    digest: Digest::blake3(bytes),
                },
            )
        })
        .collect();
    let seed = ArtifactManifestSeed {
        format: descriptor.format,
        key: ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        },
        provider: descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(descriptor).unwrap(),
        config_digest: descriptor.config_digest.clone(),
        watermark,
    };
    let body = ArtifactManifestBody {
        seed,
        total_bytes: metadata.values().map(|file| file.bytes).sum(),
        files: metadata.clone(),
    };
    let manifest = ArtifactManifest {
        manifest_digest: Digest::blake3(&serde_json::to_vec(&body).unwrap()),
        body,
    };
    let range_files = files
        .into_iter()
        .map(|(name, bytes)| {
            (
                name.clone(),
                ArtifactRangeFile::new(metadata[&name].clone(), Arc::new(Bytes(bytes))),
            )
        })
        .collect();
    ArtifactRangeSnapshot::new(manifest, range_files)
}

#[test]
fn typed_build_open_query_apply_and_scrub_use_one_provider_contract() {
    let (provider, normalized, descriptor) = provider_and_descriptor();
    assert_eq!(provider.preferred_format(), crate::PAGED_SPARSE_FORMAT);
    assert_eq!(descriptor.format, provider.preferred_format());
    let mut legacy = descriptor.clone();
    legacy.format = FormatVersion { major: 1, minor: 0 };
    assert_eq!(
        provider.create(legacy, &normalized).err().unwrap().code,
        "UNSUPPORTED_INDEX_FORMAT"
    );
    let mut builder = provider.create(descriptor.clone(), &normalized).unwrap();
    builder.ingest_sparse(&documents()).unwrap();
    let mut output = builder.finish().unwrap();
    assert_eq!(output.verification.checked_files, 4);
    let mut query_budget = budget(10, 1024 * 1024);
    let result = output
        .index
        .search_sparse(&query(7), &mut query_budget)
        .unwrap();
    assert_eq!(result.scores[0].id.as_str(), "doc-2");
    assert_eq!(result.scores[0].score.to_bits(), 3.0_f32.to_bits());
    assert!(!result.authoritative_acl_checked);

    let mut apply_budget = budget(10, 1024 * 1024);
    output
        .index
        .apply_sparse(
            CommitSeq(8),
            &[
                SparseMutation::delete(key("doc-2")),
                SparseMutation::upsert(key("doc-3"), embedding(&[(1, 4.0)])),
            ],
            &mut apply_budget,
        )
        .unwrap();
    let mut query_budget = budget(10, 1024 * 1024);
    let updated = output
        .index
        .search_sparse(&query(8), &mut query_budget)
        .unwrap();
    assert_eq!(updated.scores[0].id.as_str(), "doc-3");
    assert_eq!(
        output
            .index
            .search(
                &cognivium_index_api::IndexQuery::Exact {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    field: "ignored".into(),
                    value: "ignored".into(),
                    snapshot: CommitSeq(8),
                },
                &mut budget(1, 0),
            )
            .unwrap_err()
            .code,
        "UNSUPPORTED_CAPABILITY"
    );

    let files = std::mem::take(&mut output.artifact_files);
    let artifact = range_snapshot(
        &descriptor,
        cognivium_index_api::IndexWatermark {
            base_seq: CommitSeq(7),
            delta_seq: CommitSeq(7),
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
        files,
    );
    let total_bytes = artifact.manifest.body.total_bytes;
    let reopened = provider
        .open_range(descriptor, &normalized, artifact)
        .unwrap();
    let mut reopen_budget = budget(10, 1024 * 1024);
    assert_eq!(
        reopened
            .search_sparse(&query(8), &mut reopen_budget)
            .unwrap_err()
            .code,
        "SPARSE_SNAPSHOT_UNAVAILABLE"
    );
    let mut base_budget = budget(10, 1024 * 1024);
    assert_eq!(
        reopened
            .search_sparse(&query(7), &mut base_budget)
            .unwrap()
            .scores[0]
            .id
            .as_str(),
        "doc-2"
    );
    let mut scrub_budget = budget(1, total_bytes * 2);
    let scrub = reopened.scrub(&mut scrub_budget).unwrap();
    assert_eq!(
        scrub.depth,
        cognivium_index_api::IndexIntegrityDepth::FullArtifact
    );
    assert_eq!(scrub.checked_files, 4);
    assert_eq!(scrub.checked_entries, 2);
    assert!(scrub.checked_pages >= 3);
    assert!(scrub.checked_bytes > total_bytes);
    assert!(scrub.checked_bytes <= total_bytes * 2);
}

#[test]
fn pipeline_drift_cannot_be_hidden_by_resigning_the_outer_artifact() {
    let (provider, normalized, descriptor) = provider_and_descriptor();
    let mut builder = provider.create(descriptor.clone(), &normalized).unwrap();
    builder.ingest_sparse(&documents()).unwrap();
    let mut output = builder.finish().unwrap();
    let bytes = output.artifact_files.get_mut(SPARSE_META_FILE).unwrap();
    let limits = config().build.meta;
    let mut meta = decode_sparse_artifact_meta(bytes, limits).unwrap();
    meta.model.pipeline_digest = Digest::blake3(b"another-pipeline");
    *bytes = encode_sparse_artifact_meta(&meta, limits).unwrap();
    let artifact = range_snapshot(&descriptor, output.index.watermark(), output.artifact_files);
    assert_eq!(
        provider
            .open_range(descriptor, &normalized, artifact)
            .unwrap_err()
            .code,
        "ARTIFACT_DESCRIPTOR_MISMATCH"
    );
}

#[test]
fn maximum_model_identity_is_charged_in_build_open_and_apply() {
    let (provider, _, mut descriptor) = provider_and_descriptor();
    let short = crate::memory::open(&config()).unwrap();
    let mut large = config();
    large.model.provider_id = ProviderId::parse("p".repeat(4_096)).unwrap();
    large.model.revision = "r".repeat(256);
    let identity_bytes = large.model.cloned_memory_bytes().unwrap();
    assert!(identity_bytes > 4_096);
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&large).unwrap())
        .unwrap();
    descriptor.config_digest = provider.validate(&normalized).unwrap();
    let open = crate::memory::open(&large).unwrap();
    assert!(open.retained_bytes > short.retained_bytes);
    let mut values = documents();
    for document in &mut values {
        document.embedding.identity = large.model.clone();
    }
    let estimate = provider
        .build_sparse_memory(&descriptor, &normalized, &values)
        .unwrap()
        .with_owner_overhead()
        .unwrap();
    let insufficient = IndexMemoryRuntime::isolated(estimate.peak_bytes as usize - 1);
    assert_eq!(
        insufficient
            .build_sparse(
                &provider,
                descriptor.clone(),
                &normalized,
                &values,
                CommitSeq(7)
            )
            .unwrap_err()
            .code,
        "INDEX_MEMORY"
    );
    assert_eq!(insufficient.snapshot().memory.used, 0);
    let runtime = IndexMemoryRuntime::isolated(estimate.peak_bytes as usize);
    let handle = runtime
        .build_sparse(
            &provider,
            descriptor.clone(),
            &normalized,
            &values,
            CommitSeq(7),
        )
        .unwrap()
        .into_ephemeral()
        .unwrap()
        .0;
    let before = handle.resident_memory_bytes().unwrap();
    let apply = handle
        .apply_sparse_memory(CommitSeq(8), &[SparseMutation::noop()])
        .unwrap();
    assert!(apply.retained_bytes >= before);
    assert!(before >= 2 * identity_bytes);
    drop(handle);
    assert_eq!(runtime.snapshot().memory.used, 0);
}

#[test]
fn runtime_memory_gate_and_binding_fail_before_provider_work() {
    let (provider, normalized, descriptor) = provider_and_descriptor();
    let plan = provider
        .build_sparse_memory(&descriptor, &normalized, &documents())
        .unwrap();
    let constrained = IndexMemoryRuntime::isolated(plan.peak_bytes as usize + 511);
    assert_eq!(
        constrained
            .build_sparse(
                &provider,
                descriptor.clone(),
                &normalized,
                &documents(),
                CommitSeq(7),
            )
            .unwrap_err()
            .code,
        "INDEX_MEMORY"
    );

    let runtime = IndexMemoryRuntime::isolated(plan.peak_bytes as usize + 512);
    let handle = runtime
        .build_sparse(
            &provider,
            descriptor.clone(),
            &normalized,
            &documents(),
            CommitSeq(7),
        )
        .unwrap()
        .into_ephemeral()
        .unwrap()
        .0;
    let mut query_budget = budget(10, 1024 * 1024);
    assert_eq!(
        handle
            .search_sparse(&query(7), &mut query_budget)
            .unwrap()
            .scores
            .len(),
        2
    );
    drop(handle);
    assert_eq!(runtime.snapshot().memory.used, 0);

    let mut builder = provider.create(descriptor.clone(), &normalized).unwrap();
    builder.ingest_sparse(&documents()).unwrap();
    let output = builder.finish().unwrap();
    let mut wrong = descriptor.clone();
    wrong.generation = Generation(4);
    let artifact = range_snapshot(&descriptor, output.index.watermark(), output.artifact_files);
    let mut corrupt_manifest = artifact.clone();
    corrupt_manifest.manifest.manifest_digest = Digest::blake3(b"wrong");
    assert_eq!(
        provider
            .open_range(descriptor.clone(), &normalized, corrupt_manifest)
            .unwrap_err()
            .code,
        "PAGED_SPARSE_CORRUPT"
    );
    assert_eq!(
        provider
            .open_range(wrong, &normalized, artifact)
            .unwrap_err()
            .code,
        "ARTIFACT_DESCRIPTOR_MISMATCH"
    );
}

#[test]
fn typed_snapshot_watermark_covers_empty_and_unchanged_authority() {
    let (provider, normalized, descriptor) = provider_and_descriptor();
    let mut builder = provider.create(descriptor.clone(), &normalized).unwrap();
    builder.ingest_sparse(&documents()).unwrap();
    assert_eq!(
        builder.set_sparse_watermark(CommitSeq(6)).unwrap_err().code,
        "SPARSE_CONTRACT"
    );
    builder.set_sparse_watermark(CommitSeq(11)).unwrap();
    let output = builder.finish().unwrap();
    assert_eq!(output.index.watermark().base_seq, CommitSeq(11));
    assert_eq!(output.index.watermark().delta_seq, CommitSeq(11));
    assert_eq!(
        output
            .index
            .search_sparse(&query(11), &mut budget(10, 1024 * 1024))
            .unwrap()
            .scores
            .len(),
        2
    );

    let mut empty = provider.create(descriptor, &normalized).unwrap();
    empty.ingest_sparse(&[]).unwrap();
    empty.set_sparse_watermark(CommitSeq(13)).unwrap();
    let empty = empty.finish().unwrap();
    assert_eq!(empty.index.watermark().base_seq, CommitSeq(13));
    assert!(
        empty
            .index
            .search_sparse(&query(13), &mut budget(1, 1024 * 1024))
            .unwrap()
            .scores
            .is_empty()
    );
}

#[test]
fn config_and_builder_reject_inconsistent_or_duplicate_inputs() {
    let (provider, normalized, descriptor) = provider_and_descriptor();
    let mut invalid = config();
    invalid.query.terms.maximum_root_bytes /= 2;
    assert_eq!(
        provider
            .validate(&serde_json::to_vec(&invalid).unwrap())
            .unwrap_err()
            .code,
        "INVALID_INDEX_CONFIG"
    );
    let mut builder = provider.create(descriptor, &normalized).unwrap();
    let one = documents().remove(0);
    assert_eq!(
        builder
            .ingest_sparse(&[one.clone(), one.clone()])
            .unwrap_err()
            .code,
        "SPARSE_CONTRACT"
    );
    builder.ingest_sparse(std::slice::from_ref(&one)).unwrap();
    assert_eq!(
        builder
            .ingest_sparse(std::slice::from_ref(&one))
            .unwrap_err()
            .code,
        "SPARSE_CONTRACT"
    );
}

#[test]
fn full_scrub_rejects_semantic_drift_with_valid_file_digests() {
    let (provider, normalized, descriptor) = provider_and_descriptor();
    let base = build_buffered_sparse_artifact(
        &identity(),
        descriptor.config_digest.clone(),
        CommitSeq(7),
        &documents(),
        config().build,
    )
    .unwrap();
    let mut changed = documents();
    changed[0].embedding.entries[0].weight = 0.75;
    let replacement = build_buffered_sparse_artifact(
        &identity(),
        descriptor.config_digest.clone(),
        CommitSeq(7),
        &changed,
        config().build,
    )
    .unwrap();
    let mut meta = base.descriptor;
    meta.documents = SparseArtifactFile::from_bytes(&replacement.documents);
    let meta = encode_sparse_artifact_meta(&meta, config().build.meta).unwrap();
    let files = BTreeMap::from([
        (SPARSE_META_FILE.to_owned(), meta),
        (SPARSE_TERMS_FILE.to_owned(), base.term_directory),
        (SPARSE_POSTINGS_FILE.to_owned(), base.postings),
        (SPARSE_DOCUMENTS_FILE.to_owned(), replacement.documents),
    ]);
    let artifact = range_snapshot(
        &descriptor,
        cognivium_index_api::IndexWatermark {
            base_seq: CommitSeq(7),
            delta_seq: CommitSeq(7),
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
        files,
    );
    let total_bytes = artifact.manifest.body.total_bytes;
    let reopened = provider
        .open_range(descriptor, &normalized, artifact)
        .unwrap();
    assert_eq!(
        reopened
            .scrub(&mut budget(1, total_bytes * 2))
            .unwrap_err()
            .code,
        "PAGED_SPARSE_CORRUPT"
    );
}

#[test]
fn full_scrub_memory_and_io_admission_fail_closed() {
    let (_, normalized, descriptor) = provider_and_descriptor();
    let artifact = build_buffered_sparse_artifact(
        &identity(),
        descriptor.config_digest.clone(),
        CommitSeq(7),
        &documents(),
        config().build,
    )
    .unwrap();
    let files = BTreeMap::from([
        (SPARSE_META_FILE.to_owned(), artifact.meta),
        (SPARSE_TERMS_FILE.to_owned(), artifact.term_directory),
        (SPARSE_POSTINGS_FILE.to_owned(), artifact.postings),
        (SPARSE_DOCUMENTS_FILE.to_owned(), artifact.documents),
    ]);
    let snapshot = range_snapshot(
        &descriptor,
        cognivium_index_api::IndexWatermark {
            base_seq: CommitSeq(7),
            delta_seq: CommitSeq(7),
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
        files,
    );
    let total_bytes = snapshot.manifest.body.total_bytes;
    let limits = config().query;
    let semantic_memory = crate::semantic_scrub::memory_upper_bound(
        2,
        limits.documents.maximum_tenant_bytes,
        limits.documents.maximum_resource_id_bytes,
        limits.documents.leaf_page_bytes,
        limits.terms.leaf_page_bytes,
        limits.postings.maximum_extent_bytes,
        limits.postings.maximum_postings,
        limits.postings.page.maximum_resource_id_bytes,
    )
    .unwrap();
    let constrained = PagedSparseIndexProvider::new(
        descriptor.provider.clone(),
        PagedSparseResources::isolated((semantic_memory - 1) as usize),
    );
    let reopened = constrained
        .open_range(descriptor.clone(), &normalized, snapshot.clone())
        .unwrap();
    assert_eq!(
        reopened
            .scrub(&mut budget(1, total_bytes * 2))
            .unwrap_err()
            .code,
        "INDEX_QUERY_MEMORY"
    );

    let roomy = PagedSparseIndexProvider::new(
        descriptor.provider.clone(),
        PagedSparseResources::isolated(4 * 1024 * 1024),
    );
    let reopened = roomy.open_range(descriptor, &normalized, snapshot).unwrap();
    let successful = reopened.scrub(&mut budget(1, total_bytes * 2)).unwrap();
    assert_eq!(
        reopened
            .scrub(&mut budget(1, successful.checked_bytes - 1))
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
}

#[test]
fn filtered_sparse_top_k_merges_base_and_overlay_before_eligibility() {
    struct OnlyFirst {
        seen: Vec<String>,
        fail: bool,
    }
    impl cognivium_index_api::CandidateEligibility for OnlyFirst {
        fn allows(
            &mut self,
            tenant: &TenantId,
            id: &ResourceId,
            budget: &mut ResourceBudget,
        ) -> cognivium_common::Result<bool> {
            assert_eq!(tenant.as_str(), "tenant-a");
            budget.consume_candidates(1)?;
            self.seen.push(id.as_str().to_owned());
            if self.fail {
                return Err(cognivium_common::StableError::new("FILTER_FAILURE", "test"));
            }
            Ok(id.as_str() == "doc-1")
        }
    }
    let (provider, normalized, descriptor) = provider_and_descriptor();
    let mut builder = provider.create(descriptor, &normalized).unwrap();
    builder.ingest_sparse(&documents()).unwrap();
    let output = builder.finish().unwrap();
    for seq in [7, 8] {
        if seq == 8 {
            output
                .index
                .apply_sparse(
                    CommitSeq(seq),
                    &[
                        SparseMutation::delete(key("doc-2")),
                        SparseMutation::upsert(key("doc-3"), embedding(&[(1, 8.0), (7, 1.0)])),
                    ],
                    &mut budget(10, 1024 * 1024),
                )
                .unwrap();
        }
        let mut request = query(seq);
        request.limit = 1;
        request.embedding = embedding(&[(1, 1.0), (7, 0.1)]);
        let mut filter = OnlyFirst {
            seen: vec![],
            fail: false,
        };
        let mut work = budget(4, 1024 * 1024);
        let page = output
            .index
            .search_sparse_filtered(&request, &mut filter, &mut work)
            .unwrap();
        assert_eq!(page.scores.len(), 1);
        assert_eq!(page.scores[0].id.as_str(), "doc-1");
        assert_eq!(
            filter.seen,
            ["doc-1", if seq == 7 { "doc-2" } else { "doc-3" }]
        );
        assert_eq!(work.remaining_candidates(), 0);
        assert!(
            output
                .index
                .search_sparse_filtered(&request, &mut filter, &mut budget(3, 1024 * 1024))
                .is_err()
        );
        filter.fail = true;
        assert_eq!(
            output
                .index
                .search_sparse_filtered(&request, &mut filter, &mut budget(4, 1024 * 1024))
                .unwrap_err()
                .code,
            "FILTER_FAILURE"
        );
    }
}
