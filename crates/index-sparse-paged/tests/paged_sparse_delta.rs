use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::sparse::{
    SparseEmbedding, SparseEntry, SparseInferenceUsage, SparseModelIdentity, SparseOutputTransform,
};
use cognivium_index_api::{
    ArtifactByteSource, ArtifactFile, ArtifactRangeFile, ArtifactSourceUsage, FormatVersion,
};
use cognivium_index_sparse_core::{
    ResidentSparseIndex, SparseDocument, SparseDocumentKey, SparseIndexLimits, SparseMutation,
    WeightedPostingTable,
};
use cognivium_index_sparse_paged::{
    BufferedSparseArtifactLimits, DocumentDirectoryLimits, PagedSparseBase, PagedSparseIndex,
    PagedSparseQueryLimits, PagedSparseQueryMemory, PostingArtifactBuildLimits,
    PostingExtentReadLimits, PostingPageLimits, SparseArtifactMetaLimits, SparseArtifactSources,
    SparseDeltaLimits, TermDirectoryLimits, build_buffered_sparse_artifact,
};
use cognivium_types::{CommitSeq, ProviderId, ResourceId, TenantId};

#[derive(Debug)]
struct Bytes {
    bytes: Vec<u8>,
    reads: AtomicU64,
}

impl ArtifactByteSource for Bytes {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = offset as usize;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::other("range overflow"))?;
        output.copy_from_slice(
            self.bytes
                .get(start..end)
                .ok_or(io::ErrorKind::UnexpectedEof)?,
        );
        self.reads.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn usage(&self) -> ArtifactSourceUsage {
        ArtifactSourceUsage {
            read_calls: self.reads.load(Ordering::Relaxed),
            ..ArtifactSourceUsage::default()
        }
    }
}

fn identity() -> SparseModelIdentity {
    SparseModelIdentity {
        provider_id: ProviderId::parse("paged-delta-test").unwrap(),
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

fn key(tenant: &str, id: &str) -> SparseDocumentKey {
    SparseDocumentKey {
        tenant: TenantId::parse(tenant).unwrap(),
        resource_id: ResourceId::parse(id).unwrap(),
    }
}

fn document(tenant: &str, id: &str, values: &[(u32, f32)]) -> SparseDocument {
    SparseDocument {
        key: key(tenant, id),
        source_commit: CommitSeq(9),
        embedding: embedding(values),
    }
}

fn documents() -> Vec<SparseDocument> {
    vec![
        document("a", "doc-1", &[(1, 0.5), (7, 2.0)]),
        document("a", "doc-2", &[(1, 3.0), (7, 0.2)]),
        document("b", "hidden", &[(1, 100.0)]),
    ]
}

fn build_limits() -> BufferedSparseArtifactLimits {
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
    let meta = SparseArtifactMetaLimits {
        maximum_meta_bytes: 16 * 1024,
        maximum_documents: 100,
        maximum_terms: 100,
        maximum_postings: 1_000,
        maximum_pages: 1_000,
        maximum_binary_file_bytes: 1024 * 1024,
    };
    BufferedSparseArtifactLimits {
        postings: PostingArtifactBuildLimits {
            page: PostingPageLimits {
                maximum_page_bytes: 256,
                maximum_records: 2,
                maximum_tenant_bytes: 32,
                maximum_resource_id_bytes: 64,
            },
            directory: terms,
            maximum_terms: 100,
            maximum_total_postings: 1_000,
            maximum_postings_bytes: 1024 * 1024,
        },
        documents,
        meta,
        maximum_entries_per_document: 32,
    }
}

fn query_limits() -> PagedSparseQueryLimits {
    let build = build_limits();
    PagedSparseQueryLimits {
        meta: build.meta,
        terms: build.postings.directory,
        documents: build.documents,
        postings: PostingExtentReadLimits {
            page: build.postings.page,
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
    }
}

fn delta_limits() -> SparseDeltaLimits {
    SparseDeltaLimits {
        maximum_documents: 100,
        maximum_total_entries: 1_000,
        maximum_entries_per_document: 32,
        maximum_changed_documents: 100,
        maximum_overlay_postings: 1_000,
        maximum_resident_bytes: 1024 * 1024,
        maximum_apply_io_bytes: 1024 * 1024,
    }
}

fn range_file(bytes: Vec<u8>) -> ArtifactRangeFile {
    ArtifactRangeFile::new(
        ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
        },
        Arc::new(Bytes {
            bytes,
            reads: AtomicU64::new(0),
        }),
    )
}

fn base() -> Arc<PagedSparseBase> {
    let artifact = build_buffered_sparse_artifact(
        &identity(),
        Digest::blake3(b"config"),
        CommitSeq(10),
        &documents(),
        build_limits(),
    )
    .unwrap();
    let sources = SparseArtifactSources {
        meta: range_file(artifact.meta),
        terms: range_file(artifact.term_directory),
        postings: range_file(artifact.postings),
        documents: range_file(artifact.documents),
    };
    let mut budget = budget(100, 4 * 1024 * 1024);
    Arc::new(
        PagedSparseBase::open(
            sources,
            &identity(),
            &Digest::blake3(b"config"),
            CommitSeq(10),
            query_limits(),
            PagedSparseQueryMemory::isolated(2 * 1024 * 1024),
            &mut budget,
        )
        .unwrap(),
    )
}

fn resident() -> ResidentSparseIndex {
    let limits = resident_limits();
    ResidentSparseIndex::open(
        Arc::new(
            WeightedPostingTable::build(identity(), CommitSeq(10), limits, documents()).unwrap(),
        ),
        limits,
    )
    .unwrap()
}

fn resident_limits() -> SparseIndexLimits {
    SparseIndexLimits {
        maximum_documents: 100,
        maximum_entries_per_document: 32,
        maximum_total_entries: 1_000,
        maximum_query_non_zero: 32,
        maximum_result_limit: 100,
    }
}

fn budget(candidates: usize, io: u64) -> ResourceBudget {
    ResourceBudget::new(candidates, io, Deadline::after(Duration::from_secs(2)))
}

#[test]
fn paged_base_delta_matches_resident_oracle_across_update_delete_insert_and_noop() {
    let paged = PagedSparseIndex::open(
        base(),
        delta_limits(),
        SharedMemoryBudget::new(4 * 1024 * 1024),
    )
    .unwrap();
    let resident = resident();
    let mutations = [
        SparseMutation::upsert(key("a", "doc-1"), embedding(&[(1, 4.0)])),
        SparseMutation::delete(key("a", "doc-2")),
        SparseMutation::upsert(key("a", "doc-3"), embedding(&[(9, 5.0)])),
    ];
    let mut apply_budget = budget(100, 1024 * 1024);
    paged
        .apply_batch(CommitSeq(11), &mutations, &mut apply_budget)
        .unwrap();
    resident.apply_batch(CommitSeq(11), &mutations).unwrap();

    let query = embedding(&[(1, 2.0), (7, 1.0), (9, 1.0)]);
    let mut paged_budget = budget(100, 1024 * 1024);
    let paged_hits = paged
        .search(
            &TenantId::parse("a").unwrap(),
            &query,
            10,
            CommitSeq(11),
            &mut paged_budget,
        )
        .unwrap();
    let mut resident_budget = budget(100, 0);
    let resident_hits = resident
        .search(
            &TenantId::parse("a").unwrap(),
            &query,
            10,
            CommitSeq(11),
            &mut resident_budget,
        )
        .unwrap();
    assert_eq!(paged_hits, resident_hits);
    assert_eq!(
        paged_hits
            .iter()
            .map(|hit| (hit.resource_id.as_str(), hit.score.to_bits()))
            .collect::<Vec<_>>(),
        [("doc-1", 8.0_f32.to_bits()), ("doc-3", 5.0_f32.to_bits())]
    );
    assert_eq!(
        paged.statistics().unwrap(),
        cognivium_index_sparse_paged::SparseOverlayStatistics {
            watermark: CommitSeq(11),
            effective_documents: 3,
            effective_entries: 3,
            changed_documents: 3,
            overlay_postings: 2,
            resident_bytes: paged.statistics().unwrap().resident_bytes,
        }
    );
    assert_eq!(
        paged.memory_usage().used as u64,
        paged.statistics().unwrap().resident_bytes
    );

    let noop = [SparseMutation::noop()];
    let mut apply_budget = budget(100, 1);
    paged
        .apply_batch(CommitSeq(12), &noop, &mut apply_budget)
        .unwrap();
    resident.apply_batch(CommitSeq(12), &noop).unwrap();
    assert_eq!(paged.watermark().unwrap(), CommitSeq(12));
}

#[test]
fn repeated_key_reuses_base_witness_and_failures_leave_watermark_unchanged() {
    let base = base();
    let document_source = base.sources().documents.source.clone();
    let index = PagedSparseIndex::open(
        base,
        delta_limits(),
        SharedMemoryBudget::new(4 * 1024 * 1024),
    )
    .unwrap();
    let reads_before = document_source.usage().read_calls;
    let mut apply_budget = budget(100, 1024 * 1024);
    index
        .apply_batch(
            CommitSeq(11),
            &[SparseMutation::upsert(
                key("a", "doc-1"),
                embedding(&[(1, 2.0)]),
            )],
            &mut apply_budget,
        )
        .unwrap();
    let reads_after_first = document_source.usage().read_calls;
    assert_eq!(reads_after_first, reads_before + 1);
    let mut apply_budget = budget(100, 1);
    index
        .apply_batch(
            CommitSeq(12),
            &[SparseMutation::upsert(
                key("a", "doc-1"),
                embedding(&[(7, 3.0)]),
            )],
            &mut apply_budget,
        )
        .unwrap();
    assert_eq!(document_source.usage().read_calls, reads_after_first);

    let mut apply_budget = budget(100, 1024 * 1024);
    assert!(
        index
            .apply_batch(CommitSeq(14), &[SparseMutation::noop()], &mut apply_budget)
            .is_err()
    );
    assert_eq!(index.watermark().unwrap(), CommitSeq(12));
    let duplicate = [
        SparseMutation::delete(key("a", "doc-2")),
        SparseMutation::delete(key("a", "doc-2")),
    ];
    assert!(
        index
            .apply_batch(CommitSeq(13), &duplicate, &mut apply_budget)
            .is_err()
    );
    assert_eq!(index.watermark().unwrap(), CommitSeq(12));
}

#[test]
fn pipeline_only_drift_rejects_before_reads_or_overlay_changes() {
    let base = base();
    let sources = [
        base.sources().terms.source.clone(),
        base.sources().postings.source.clone(),
        base.sources().documents.source.clone(),
    ];
    let index = PagedSparseIndex::open(
        base,
        delta_limits(),
        SharedMemoryBudget::new(4 * 1024 * 1024),
    )
    .unwrap();
    let tenant = TenantId::parse("a").unwrap();
    let query = embedding(&[(1, 1.0)]);
    let before = index
        .search(
            &tenant,
            &query,
            10,
            CommitSeq(10),
            &mut budget(100, 1024 * 1024),
        )
        .unwrap();
    let statistics = index.statistics().unwrap();
    let memory = index.memory_usage().used;
    let reads = sources.each_ref().map(|source| source.usage().read_calls);
    let mut changed = query.clone();
    changed.identity.pipeline_digest = Digest::blake3(b"different-pipeline");
    assert_eq!(
        index
            .search(&tenant, &changed, 10, CommitSeq(10), &mut budget(100, 0))
            .unwrap_err()
            .code,
        "SPARSE_CONTRACT"
    );
    assert_eq!(
        index
            .apply_batch(
                CommitSeq(11),
                &[
                    SparseMutation::delete(key("a", "doc-1")),
                    SparseMutation::upsert(key("a", "changed"), changed),
                ],
                &mut budget(100, 1024 * 1024)
            )
            .unwrap_err()
            .code,
        "SPARSE_CONTRACT"
    );
    assert_eq!(index.watermark().unwrap(), CommitSeq(10));
    assert_eq!(index.statistics().unwrap(), statistics);
    assert_eq!(index.memory_usage().used, memory);
    assert_eq!(
        sources.each_ref().map(|source| source.usage().read_calls),
        reads
    );
    assert_eq!(
        index
            .search(
                &tenant,
                &query,
                10,
                CommitSeq(10),
                &mut budget(100, 1024 * 1024)
            )
            .unwrap(),
        before
    );
}

#[test]
fn io_and_capacity_rejection_are_atomic_and_query_snapshot_is_exact() {
    let index = PagedSparseIndex::open(
        base(),
        delta_limits(),
        SharedMemoryBudget::new(4 * 1024 * 1024),
    )
    .unwrap();
    let mut no_io = budget(100, 0);
    assert_eq!(
        index
            .apply_batch(
                CommitSeq(11),
                &[SparseMutation::delete(key("a", "doc-1"))],
                &mut no_io,
            )
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(index.watermark().unwrap(), CommitSeq(10));

    let mut tiny = delta_limits();
    tiny.maximum_changed_documents = 1;
    let limited =
        PagedSparseIndex::open(base(), tiny, SharedMemoryBudget::new(4 * 1024 * 1024)).unwrap();
    let mut apply_budget = budget(100, 1024 * 1024);
    assert_eq!(
        limited
            .apply_batch(
                CommitSeq(11),
                &[
                    SparseMutation::delete(key("a", "doc-1")),
                    SparseMutation::delete(key("a", "doc-2")),
                ],
                &mut apply_budget,
            )
            .unwrap_err()
            .code,
        "SPARSE_DELTA_CAPACITY"
    );
    assert_eq!(limited.watermark().unwrap(), CommitSeq(10));

    let mut query_budget = budget(100, 1024 * 1024);
    assert_eq!(
        limited
            .search(
                &TenantId::parse("a").unwrap(),
                &embedding(&[(1, 1.0)]),
                10,
                CommitSeq(11),
                &mut query_budget,
            )
            .unwrap_err()
            .code,
        "SPARSE_SNAPSHOT_UNAVAILABLE"
    );
}

#[test]
fn overlay_parent_memory_rejects_before_base_document_io() {
    let base = base();
    let document_source = base.sources().documents.source.clone();
    let reads_before = document_source.usage().read_calls;
    let index = PagedSparseIndex::open(base, delta_limits(), SharedMemoryBudget::new(256)).unwrap();
    let mut apply_budget = budget(100, 1024 * 1024);
    assert_eq!(
        index
            .apply_batch(
                CommitSeq(11),
                &[SparseMutation::delete(key("a", "doc-1"))],
                &mut apply_budget,
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(document_source.usage().read_calls, reads_before);
    assert_eq!(index.watermark().unwrap(), CommitSeq(10));
    assert_eq!(index.memory_usage().used, 256);
}
