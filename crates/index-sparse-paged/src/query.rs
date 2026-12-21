//! Demand-paged learned-sparse base query path.

use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::sparse::{SparseEmbedding, SparseModelIdentity};
use cognivium_index_api::{ArtifactFile, ArtifactRangeFile};
use cognivium_index_sparse_core::SparseSearchHit;
use cognivium_types::{CommitSeq, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

use crate::artifact_meta::{
    SparseArtifactMeta, SparseArtifactMetaLimits, decode_sparse_artifact_meta,
};
use crate::document_directory::{DocumentDirectory, DocumentDirectoryLimits};
use crate::posting_page::PagedWeightedPosting;
use crate::posting_reader::{PostingExtentReadLimits, PostingExtentReader};
use crate::query_memory::PagedSparseQueryMemory;
use crate::range_reuse::{Cache, Plan};
use crate::semantic_scrub::SparseSemanticScrubReport;
use crate::source_io::{PagedSparseReadBudget, read_source};
use crate::term_directory::{TermDirectory, TermDirectoryLimits};

mod accumulator;
pub(crate) mod prepared;
mod rank;

pub const SPARSE_META_FILE: &str = "sparse.meta.json";
pub const SPARSE_TERMS_FILE: &str = "sparse.terms.bin";
pub const SPARSE_POSTINGS_FILE: &str = "sparse.postings.bin";
pub const SPARSE_DOCUMENTS_FILE: &str = "sparse.documents.bin";

#[derive(Debug, Clone)]
pub struct SparseArtifactSources {
    pub meta: ArtifactRangeFile,
    pub terms: ArtifactRangeFile,
    pub postings: ArtifactRangeFile,
    pub documents: ArtifactRangeFile,
}

impl SparseArtifactSources {
    fn reuse_plans(&self, limits: PagedSparseQueryLimits) -> [Option<Plan>; 2] {
        [
            Plan::for_source(
                self.terms.source.as_ref(),
                u64::from(limits.terms.leaf_page_bytes),
            ),
            Plan::for_source(
                self.postings.source.as_ref(),
                limits.postings.maximum_extent_bytes,
            ),
        ]
    }

    pub(crate) fn reuse_bytes(&self, limits: PagedSparseQueryLimits) -> u64 {
        self.reuse_plans(limits)
            .into_iter()
            .flatten()
            .map(Plan::bytes)
            .sum()
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PagedSparseQueryLimits {
    pub meta: SparseArtifactMetaLimits,
    pub terms: TermDirectoryLimits,
    pub documents: DocumentDirectoryLimits,
    pub postings: PostingExtentReadLimits,
    pub maximum_query_non_zero: u32,
    pub maximum_result_limit: u32,
    pub maximum_query_candidates: u64,
    pub maximum_query_io_bytes: u64,
    pub candidate_memory_bytes: u32,
    pub decoded_posting_memory_bytes: u32,
    pub fixed_query_memory_bytes: u32,
}

impl PagedSparseQueryLimits {
    pub fn validate(self, vocabulary_size: u32) -> Result<Self> {
        self.meta.validate()?;
        self.terms.validate()?;
        self.documents.validate()?;
        self.postings.validate()?;
        if self.maximum_query_non_zero == 0
            || self.maximum_query_non_zero > vocabulary_size
            || self.maximum_result_limit == 0
            || self.maximum_query_candidates == 0
            || self.maximum_query_candidates > usize::MAX as u64
            || self.maximum_query_io_bytes == 0
            || self.candidate_memory_bytes == 0
            || self.decoded_posting_memory_bytes == 0
            || self.fixed_query_memory_bytes == 0
            || self.terms.maximum_tenant_bytes != self.postings.page.maximum_tenant_bytes
            || self.terms.maximum_resource_id_bytes != self.postings.page.maximum_resource_id_bytes
        {
            return Err(limit("paged sparse query limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug)]
pub struct PagedSparseBase {
    meta: SparseArtifactMeta,
    terms: TermDirectory,
    postings: PostingExtentReader,
    documents: DocumentDirectory,
    sources: SparseArtifactSources,
    limits: PagedSparseQueryLimits,
    query_memory: PagedSparseQueryMemory,
    term_cache: Option<Box<Cache>>,
    posting_cache: Option<Box<Cache>>,
}

impl PagedSparseBase {
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        sources: SparseArtifactSources,
        expected_identity: &SparseModelIdentity,
        expected_config_digest: &Digest,
        expected_base_watermark: CommitSeq,
        limits: PagedSparseQueryLimits,
        query_memory: PagedSparseQueryMemory,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        expected_identity.validate()?;
        let limits = limits.validate(expected_identity.vocabulary_size)?;
        validate_source(&sources.meta)?;
        validate_source(&sources.terms)?;
        validate_source(&sources.postings)?;
        validate_source(&sources.documents)?;
        if sources.meta.metadata.bytes == 0
            || sources.meta.metadata.bytes > u64::from(limits.meta.maximum_meta_bytes)
        {
            return Err(corrupt("sparse metadata source length is invalid"));
        }
        let mut read_budget = PagedSparseReadBudget::new(budget, limits.maximum_query_io_bytes)?;
        let meta_bytes = read_source(
            sources.meta.source.as_ref(),
            0,
            usize::try_from(sources.meta.metadata.bytes)
                .map_err(|_| limit("sparse metadata length does not fit this architecture"))?,
            &mut read_budget,
        )?;
        if sources.meta.metadata.digest != Digest::blake3(&meta_bytes) {
            return Err(corrupt("sparse metadata source digest mismatch"));
        }
        let meta = decode_sparse_artifact_meta(&meta_bytes, limits.meta)?;
        if &meta.model != expected_identity
            || &meta.config_digest != expected_config_digest
            || meta.base_watermark != expected_base_watermark
        {
            return Err(StableError::new(
                "ARTIFACT_DESCRIPTOR_MISMATCH",
                "sparse artifact identity, config or watermark is not the expected generation",
            ));
        }
        bind_file(&meta.terms, &sources.terms.metadata, SPARSE_TERMS_FILE)?;
        bind_file(
            &meta.postings,
            &sources.postings.metadata,
            SPARSE_POSTINGS_FILE,
        )?;
        bind_file(
            &meta.documents,
            &sources.documents.metadata,
            SPARSE_DOCUMENTS_FILE,
        )?;
        let terms =
            TermDirectory::open(sources.terms.source.clone(), limits.terms, &mut read_budget)?;
        let postings = PostingExtentReader::open(
            sources.postings.source.clone(),
            terms.postings_bytes(),
            limits.postings,
        )?;
        let documents = DocumentDirectory::open(
            sources.documents.source.clone(),
            limits.documents,
            &mut read_budget,
        )?;
        if terms.entry_count() != meta.term_count
            || terms.postings_bytes() != meta.postings.length
            || documents.entry_count() != meta.document_count
            || documents.total_sparse_entries() != meta.total_sparse_entries
        {
            return Err(corrupt("sparse artifact roots and metadata disagree"));
        }
        let [term, posting] = sources.reuse_plans(limits);
        Ok(Self {
            term_cache: term.and_then(|plan| plan.allocate(&sources.terms.source)),
            posting_cache: posting.and_then(|plan| plan.allocate(&sources.postings.source)),
            meta,
            terms,
            postings,
            documents,
            sources,
            limits,
            query_memory,
        })
    }

    pub fn identity(&self) -> &SparseModelIdentity {
        &self.meta.model
    }

    pub const fn base_watermark(&self) -> CommitSeq {
        self.meta.base_watermark
    }

    pub const fn document_count(&self) -> u64 {
        self.meta.document_count
    }

    pub fn document_directory(&self) -> &DocumentDirectory {
        &self.documents
    }

    pub fn sources(&self) -> &SparseArtifactSources {
        &self.sources
    }

    pub(crate) fn metadata(&self) -> &SparseArtifactMeta {
        &self.meta
    }

    pub(crate) fn term_directory(&self) -> &TermDirectory {
        &self.terms
    }

    pub(crate) fn posting_reader(&self) -> &PostingExtentReader {
        &self.postings
    }

    pub(crate) fn limits(&self) -> PagedSparseQueryLimits {
        self.limits
    }

    pub(crate) fn query_memory(&self) -> &PagedSparseQueryMemory {
        &self.query_memory
    }

    pub(crate) fn semantic_scrub(
        &self,
        budget: &mut ResourceBudget,
    ) -> Result<SparseSemanticScrubReport> {
        crate::semantic_scrub::scrub(self, budget)
    }

    /// Resident provider-owned structures, excluding bytes owned by the
    /// artifact snapshot and transient query reservations.
    pub fn resident_memory_bytes(&self) -> Result<u64> {
        let identity = self.meta.model.cloned_memory_bytes()?;
        self.terms
            .resident_memory_bytes()?
            .checked_add(self.documents.resident_memory_bytes()?)
            .and_then(|n| n.checked_add(self.term_cache.as_deref().map_or(0, Cache::bytes)))
            .and_then(|n| n.checked_add(self.posting_cache.as_deref().map_or(0, Cache::bytes)))
            .and_then(|value| value.checked_add(4_096))
            .and_then(|value| value.checked_add(identity))
            .ok_or_else(|| limit("paged sparse base resident memory overflows"))
    }

    pub fn search(
        &self,
        tenant: &TenantId,
        query: &SparseEmbedding,
        limit: usize,
        snapshot: CommitSeq,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseSearchHit>> {
        self.search_merged(
            tenant,
            query,
            limit,
            snapshot,
            self.meta.base_watermark,
            &BTreeSet::new(),
            &BTreeMap::new(),
            None,
            budget,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn search_merged(
        &self,
        tenant: &TenantId,
        query: &SparseEmbedding,
        limit: usize,
        snapshot: CommitSeq,
        current_watermark: CommitSeq,
        changed_documents: &BTreeSet<ResourceId>,
        overlay_postings: &BTreeMap<u32, Vec<PagedWeightedPosting>>,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseSearchHit>> {
        validate_query(query, &self.meta.model, self.limits.maximum_query_non_zero)?;
        if limit == 0 || limit > self.limits.maximum_result_limit as usize {
            return Err(contract("paged sparse result limit is invalid"));
        }
        if snapshot != current_watermark || current_watermark < self.meta.base_watermark {
            return Err(StableError::new(
                "SPARSE_SNAPSHOT_UNAVAILABLE",
                "paged sparse current watermark precedes its base",
            ));
        }
        budget.check_deadline()?;
        let candidate_cap = self
            .limits
            .maximum_query_candidates
            .min(budget.remaining_candidates() as u64);
        let memory_bytes = query_memory_bytes(self.limits, candidate_cap, query.entries.len())?;
        let _memory = self.query_memory.reserve(memory_bytes)?;
        let scores = {
            let mut read_budget =
                PagedSparseReadBudget::new(budget, self.limits.maximum_query_io_bytes)?;
            let mut scores = accumulator::Accumulator::default();
            let mut terms = self
                .terms
                .query_cursor(tenant)
                .with_cache(self.term_cache.as_deref());
            let mut postings = self
                .postings
                .run_reader()
                .with_cache(self.posting_cache.as_deref());
            let mut remaining = query.entries.iter();
            while let Some(query_entry) = remaining.next() {
                read_budget.check_deadline()?;
                let Some(extent) = terms.lookup(query_entry.term_id, &mut read_budget)? else {
                    for posting in overlay_postings
                        .get(&query_entry.term_id)
                        .into_iter()
                        .flatten()
                    {
                        read_budget.check_deadline()?;
                        scores.overlay(posting, query_entry.weight, candidate_cap)?;
                    }
                    continue;
                };
                // Reader validation used to complete before any score or
                // candidate error. Keep that priority while consuming records.
                let mut consumer_error = None;
                let available = candidate_cap.saturating_sub(scores.len() as u64);
                let mut term = scores.begin_term(
                    extent.posting_count,
                    candidate_cap,
                    changed_documents.is_empty()
                        && extent.posting_count <= self.limits.postings.maximum_postings,
                    self.limits.candidate_memory_bytes,
                );
                postings.visit(
                    terms.key(),
                    &extent,
                    || {
                        // Treat every base and overlay record as a possible new
                        // candidate. Deduplication and masking can only lower it.
                        let overlay_len =
                            |id| overlay_postings.get(&id).map_or(0, |v| v.len() as u64);
                        let mut left = available
                            .saturating_sub(u64::from(extent.posting_count))
                            .saturating_sub(overlay_len(query_entry.term_id));
                        terms
                            .following(remaining.as_slice().iter().map(|next| next.term_id))
                            .map_while(move |(id, span)| {
                                left = left
                                    .checked_sub(u64::from(span.posting_count))?
                                    .checked_sub(overlay_len(id))?;
                                Some(span)
                            })
                    },
                    terms.leaf_charge(),
                    &mut read_budget,
                    |posting, reader_budget| {
                        if consumer_error.is_some() {
                            return;
                        }
                        consumer_error = reader_budget
                            .check_deadline()
                            .and_then(|()| {
                                if changed_documents.contains(&posting.resource_id) {
                                    Ok(())
                                } else {
                                    term.add(posting, query_entry.weight)
                                }
                            })
                            .err();
                    },
                )?;
                read_budget.check_deadline()?;
                if let Some(error) = consumer_error {
                    return Err(error);
                }
                for posting in overlay_postings
                    .get(&query_entry.term_id)
                    .into_iter()
                    .flatten()
                {
                    read_budget.check_deadline()?;
                    scores.overlay(posting, query_entry.weight, candidate_cap)?;
                }
            }
            scores
        };
        budget.consume_candidates(scores.len())?;
        rank::select_hits(scores, limit, tenant, eligibility, budget)
    }
}

type Scores = BTreeMap<ResourceId, (f64, CommitSeq)>;

fn accumulate_posting(
    scores: &mut Scores,
    posting: PagedWeightedPosting,
    query_weight: f32,
    candidate_cap: u64,
) -> Result<()> {
    use std::collections::btree_map::Entry;
    let full = scores.len() as u64 >= candidate_cap;
    let contribution = f64::from(posting.weight) * f64::from(query_weight);
    match scores.entry(posting.resource_id) {
        Entry::Occupied(mut entry) => {
            merge_score(entry.get_mut(), posting.source_commit, contribution)
        }
        Entry::Vacant(entry) => {
            check_new_score(full, contribution)?;
            entry.insert((contribution, posting.source_commit));
            Ok(())
        }
    }
}

fn accumulate_overlay(
    scores: &mut Scores,
    posting: &PagedWeightedPosting,
    query_weight: f32,
    candidate_cap: u64,
) -> Result<()> {
    let contribution = f64::from(posting.weight) * f64::from(query_weight);
    if let Some(value) = scores.get_mut(&posting.resource_id) {
        return merge_score(value, posting.source_commit, contribution);
    }
    check_new_score(scores.len() as u64 >= candidate_cap, contribution)?;
    scores.insert(
        posting.resource_id.clone(),
        (contribution, posting.source_commit),
    );
    Ok(())
}

fn check_new_score(full: bool, contribution: f64) -> Result<()> {
    if full {
        return Err(StableError::new(
            "BUDGET_EXCEEDED",
            "paged sparse candidate budget exceeded",
        ));
    }
    if !contribution.is_finite() {
        return Err(corrupt("paged sparse score accumulation overflow"));
    }
    Ok(())
}

fn merge_score(value: &mut (f64, CommitSeq), commit: CommitSeq, contribution: f64) -> Result<()> {
    let accumulated = value.0 + contribution;
    if !accumulated.is_finite() {
        return Err(corrupt("paged sparse score accumulation overflow"));
    }
    if value.1 != commit {
        return Err(corrupt("paged sparse document commit is inconsistent"));
    }
    value.0 = accumulated;
    Ok(())
}

fn validate_source(file: &ArtifactRangeFile) -> Result<()> {
    if file.metadata.bytes != file.source.len() {
        return Err(corrupt(
            "sparse artifact source length does not match its binding",
        ));
    }
    validate_bound_digest(&file.metadata.digest)
}

fn bind_file(
    expected: &crate::SparseArtifactFile,
    actual: &ArtifactFile,
    name: &str,
) -> Result<()> {
    if expected.length != actual.bytes || expected.digest != actual.digest {
        return Err(corrupt(format!("{name} does not match sparse metadata")));
    }
    Ok(())
}

fn validate_bound_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(corrupt(
            "sparse artifact source digest is not canonical BLAKE3",
        ));
    }
    Ok(())
}

fn validate_query(
    query: &SparseEmbedding,
    expected: &SparseModelIdentity,
    maximum_non_zero: u32,
) -> Result<()> {
    if &query.identity != expected
        || query.entries.len() > maximum_non_zero as usize
        || query.usage.output_non_zero as usize != query.entries.len()
    {
        return Err(contract("paged sparse query identity or shape is invalid"));
    }
    let mut previous = None;
    for entry in &query.entries {
        if entry.term_id >= expected.vocabulary_size
            || !entry.weight.is_finite()
            || entry.weight <= 0.0
            || previous.is_some_and(|term_id| term_id >= entry.term_id)
        {
            return Err(contract("paged sparse query entries are not canonical"));
        }
        previous = Some(entry.term_id);
    }
    Ok(())
}

pub(crate) fn query_memory_bytes(
    limits: PagedSparseQueryLimits,
    candidate_cap: u64,
    query_entries: usize,
) -> Result<usize> {
    let candidates = candidate_cap
        .checked_mul(u64::from(limits.candidate_memory_bytes))
        .ok_or_else(|| limit("paged sparse candidate memory estimate overflows"))?;
    let query = (query_entries as u64)
        .checked_mul(64)
        .ok_or_else(|| limit("paged sparse query memory estimate overflows"))?;
    let decoded_postings = u64::from(limits.postings.maximum_postings)
        .checked_mul(u64::from(limits.decoded_posting_memory_bytes))
        .ok_or_else(|| limit("paged sparse decoded posting memory estimate overflows"))?;
    let total = u64::from(limits.fixed_query_memory_bytes)
        .checked_add(candidates)
        .and_then(|value| value.checked_add(query))
        .and_then(|value| value.checked_add(decoded_postings))
        .and_then(|value| value.checked_add(limits.postings.maximum_extent_bytes))
        .and_then(|value| {
            value.checked_add(u64::from(limits.terms.leaf_page_bytes).saturating_mul(2))
        })
        .ok_or_else(|| limit("paged sparse query memory estimate overflows"))?;
    usize::try_from(total).map_err(|_| limit("paged sparse query memory does not fit architecture"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_CORRUPT", message)
}
fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}
fn contract(message: impl Into<String>) -> StableError {
    StableError::new("SPARSE_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    mod accumulation;
    mod frequent;
    mod prepared_tests;
    mod range_reuse;
    mod rank_tests;
    mod term_leaf_batch;

    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use cognivium_common::{Deadline, SharedMemoryBudget};
    use cognivium_index_api::sparse::{SparseEntry, SparseInferenceUsage, SparseOutputTransform};
    use cognivium_index_api::{ArtifactByteSource, ArtifactSourceUsage, FormatVersion};
    use cognivium_index_sparse_core::{
        ResidentSparseIndex, SparseDocument, SparseDocumentKey, SparseIndexLimits,
        WeightedPostingTable,
    };
    use cognivium_types::ProviderId;

    use super::*;
    use crate::{
        BufferedSparseArtifactLimits, DocumentDirectoryLimits, PostingArtifactBuildLimits,
        PostingPageLimits, TermDirectoryLimits, build_buffered_sparse_artifact,
    };

    #[derive(Debug)]
    struct Bytes {
        bytes: Vec<u8>,
        reads: AtomicU64,
    }

    impl ArtifactByteSource for Bytes {
        fn validate_prepared_read(&self, deadline: Deadline) -> io::Result<()> {
            deadline.check().map_err(io::Error::other)
        }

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
            provider_id: ProviderId::parse("paged-sparse-test").unwrap(),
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

    fn document(tenant: &str, id: &str, values: &[(u32, f32)]) -> SparseDocument {
        SparseDocument {
            key: SparseDocumentKey {
                tenant: TenantId::parse(tenant).unwrap(),
                resource_id: ResourceId::parse(id).unwrap(),
            },
            source_commit: CommitSeq(9),
            embedding: embedding(values),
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

    fn fixture_sources() -> SparseArtifactSources {
        let documents = [
            document("a", "doc-1", &[(1, 0.5), (7, 2.0)]),
            document("a", "doc-2", &[(1, 3.0), (7, 0.2)]),
            document("b", "hidden", &[(1, 100.0)]),
        ];
        let artifact = build_buffered_sparse_artifact(
            &identity(),
            Digest::blake3(b"config"),
            CommitSeq(10),
            &documents,
            build_limits(),
        )
        .unwrap();
        SparseArtifactSources {
            meta: range_file(artifact.meta),
            terms: range_file(artifact.term_directory),
            postings: range_file(artifact.postings),
            documents: range_file(artifact.documents),
        }
    }

    fn budget(candidates: usize) -> ResourceBudget {
        ResourceBudget::new(
            candidates,
            4 * 1024 * 1024,
            Deadline::after(Duration::from_secs(2)),
        )
    }

    #[test]
    fn paged_query_matches_dot_product_order_and_isolates_tenants() {
        let memory = PagedSparseQueryMemory::new(SharedMemoryBudget::new(2 * 1024 * 1024));
        let mut open_budget = budget(100);
        let base = PagedSparseBase::open(
            fixture_sources(),
            &identity(),
            &Digest::blake3(b"config"),
            CommitSeq(10),
            query_limits(),
            memory.clone(),
            &mut open_budget,
        )
        .unwrap();
        let mut query_budget = budget(100);
        let hits = base
            .search(
                &TenantId::parse("a").unwrap(),
                &embedding(&[(1, 2.0), (7, 1.0)]),
                10,
                CommitSeq(10),
                &mut query_budget,
            )
            .unwrap();
        assert_eq!(
            hits.iter()
                .map(|hit| (hit.resource_id.as_str(), hit.score.to_bits()))
                .collect::<Vec<_>>(),
            [("doc-2", 6.2_f32.to_bits()), ("doc-1", 3.0_f32.to_bits())]
        );
        assert_eq!(query_budget.remaining_candidates(), 98);
        assert_eq!(memory.snapshot().memory.used, 0);

        let documents = [
            document("a", "doc-1", &[(1, 0.5), (7, 2.0)]),
            document("a", "doc-2", &[(1, 3.0), (7, 0.2)]),
            document("b", "hidden", &[(1, 100.0)]),
        ];
        let resident_limits = SparseIndexLimits {
            maximum_documents: 100,
            maximum_entries_per_document: 32,
            maximum_total_entries: 1_000,
            maximum_query_non_zero: 32,
            maximum_result_limit: 100,
        };
        let table =
            WeightedPostingTable::build(identity(), CommitSeq(10), resident_limits, documents)
                .unwrap();
        let resident = ResidentSparseIndex::open(Arc::new(table), resident_limits).unwrap();
        let mut resident_budget = budget(100);
        let oracle = resident
            .search(
                &TenantId::parse("a").unwrap(),
                &embedding(&[(1, 2.0), (7, 1.0)]),
                10,
                CommitSeq(10),
                &mut resident_budget,
            )
            .unwrap();
        assert_eq!(hits, oracle);
    }

    #[test]
    fn identity_snapshot_candidate_memory_and_file_binding_fail_closed() {
        let mut open_budget = budget(100);
        let memory = PagedSparseQueryMemory::isolated(2 * 1024 * 1024);
        let base = PagedSparseBase::open(
            fixture_sources(),
            &identity(),
            &Digest::blake3(b"config"),
            CommitSeq(10),
            query_limits(),
            memory,
            &mut open_budget,
        )
        .unwrap();
        let mut query_budget = budget(100);
        assert_eq!(
            base.search(
                &TenantId::parse("a").unwrap(),
                &embedding(&[(1, 1.0)]),
                10,
                CommitSeq(9),
                &mut query_budget,
            )
            .unwrap_err()
            .code,
            "SPARSE_SNAPSHOT_UNAVAILABLE"
        );
        let mut query_budget = budget(1);
        assert_eq!(
            base.search(
                &TenantId::parse("a").unwrap(),
                &embedding(&[(1, 1.0)]),
                10,
                CommitSeq(10),
                &mut query_budget,
            )
            .unwrap_err()
            .code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(query_budget.remaining_candidates(), 1);

        let mut open_budget = budget(100);
        let mut sources = fixture_sources();
        sources.postings.metadata.digest = Digest::blake3(b"wrong");
        assert!(
            PagedSparseBase::open(
                sources,
                &identity(),
                &Digest::blake3(b"config"),
                CommitSeq(10),
                query_limits(),
                PagedSparseQueryMemory::isolated(2 * 1024 * 1024),
                &mut open_budget,
            )
            .is_err()
        );
    }

    #[test]
    fn memory_admission_happens_before_query_io() {
        let mut open_budget = budget(100);
        let base = PagedSparseBase::open(
            fixture_sources(),
            &identity(),
            &Digest::blake3(b"config"),
            CommitSeq(10),
            query_limits(),
            PagedSparseQueryMemory::isolated(1),
            &mut open_budget,
        )
        .unwrap();
        let reads_before = base.sources.terms.source.usage().read_calls;
        let mut query_budget = budget(100);
        assert_eq!(
            base.search(
                &TenantId::parse("a").unwrap(),
                &embedding(&[(1, 1.0)]),
                10,
                CommitSeq(10),
                &mut query_budget,
            )
            .unwrap_err()
            .code,
            "INDEX_QUERY_MEMORY"
        );
        assert_eq!(base.sources.terms.source.usage().read_calls, reads_before);
    }

    mod streaming_tests;
}
