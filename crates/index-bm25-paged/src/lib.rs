#![forbid(unsafe_code)]

mod binding;
mod build;
mod build_metrics;
mod config;
mod format;
mod frequency;
mod memory;
mod metrics;
mod model;
mod overlay;
mod query_memory;
mod query_terms;
mod rank;
mod scrub;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    Analyzer, AnalyzerRegistry, ArtifactOpenMode, ArtifactRangeSnapshot, CapabilitySet,
    ConsistencyCapability, DeltaOperation, ExternalBuildPlan, ExternalBuildProfiler,
    ExternalBuildProjection, ExternalBuildSourceShape, ExternalIndexBuilder, FormatVersion,
    FullTextMode, Index, IndexBuildMode, IndexBuildOutput, IndexBuilder, IndexDelta,
    IndexDescriptor, IndexProvider, IndexQuery, IndexStatistics, IndexVerificationReport,
    IndexWatermark, MutableIndex, QueryCapability, descriptor_digest,
};
use cognivium_index_bm25_core::{bm25_term_score, index_document, normalize_query_terms};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ResourceId, ScoredId,
};

pub use build_metrics::{BuildStageMetricsSnapshot, PagedFullTextBuildMetricsSnapshot};
pub use config::{PagedFullTextCompression, PagedFullTextConfig};
pub use metrics::{PagedFullTextMetrics, PagedFullTextMetricsSnapshot};
pub use query_memory::{PagedFullTextQueryMemory, PagedFullTextQueryMemorySnapshot};

use crate::build::external::producer::{PagedExternalBuilder, plan_for, profiled_plan_for};
use crate::build::external::profile::PagedFullTextProfiler;
use crate::build::{ArtifactMetadata, PagedFullTextArtifactProducer};
use crate::format::{
    DataIndex, DirectoryIndex, EntryKey, ReadBudget, inspect_root_memory, read_source_vec,
};
use crate::model::{DocumentKey, IndexedDocument, MemoryBase, TenantStatistics, build_base};
use crate::overlay::{DocumentChange, OverlayData};
use crate::query_terms::{Candidates, DecodedPosting, QueryTerms, TermHit};

pub(crate) const META_FILE: &str = "fulltext.meta.json";
pub(crate) const DIRECTORY_FILE: &str = "fulltext.directory.bin";
pub(crate) const DATA_FILE: &str = "fulltext.data.bin";

#[derive(Debug, Clone)]
pub struct PagedFullTextResources {
    pub page_codecs: PageCodecRuntime,
    pub query_memory: PagedFullTextQueryMemory,
    pub metrics: PagedFullTextMetrics,
}

impl PagedFullTextResources {
    pub fn new(page_codecs: PageCodecRuntime, query_memory: SharedMemoryBudget) -> Self {
        Self {
            page_codecs,
            query_memory: PagedFullTextQueryMemory::new(query_memory),
            metrics: PagedFullTextMetrics::default(),
        }
    }

    pub fn isolated(query_memory_bytes: usize) -> Self {
        Self {
            page_codecs: PageCodecRuntime::isolated_with_builtins(),
            query_memory: PagedFullTextQueryMemory::isolated(query_memory_bytes),
            metrics: PagedFullTextMetrics::default(),
        }
    }
}

#[derive(Debug)]
enum BaseStorage {
    Memory(Arc<MemoryBase>),
    Paged {
        directory: DirectoryIndex,
        data: DataIndex,
        artifact: Box<ArtifactRangeSnapshot>,
    },
}

#[derive(Debug)]
pub struct PagedFullTextIndex {
    descriptor: IndexDescriptor,
    analyzer: Arc<dyn Analyzer>,
    config: PagedFullTextConfig,
    resources: PagedFullTextResources,
    base: BaseStorage,
    base_document_count: u64,
    base_watermark: IndexWatermark,
    base_resident_bytes: u64,
    artifact_bytes: u64,
    overlay: RwLock<Arc<OverlayData>>,
    delta_watermark: AtomicU64,
    resident_bytes: AtomicU64,
}

impl PagedFullTextIndex {
    fn overlay(&self) -> Result<Arc<OverlayData>> {
        self.overlay
            .read()
            .map(|value| Arc::clone(&value))
            .map_err(|_| StableError::new("LOCK_POISONED", "paged full-text overlay poisoned"))
    }

    fn search_full_text(
        &self,
        tenant: &str,
        terms: &[String],
        mode_limit: (FullTextMode, usize),
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        snapshot: CommitSeq,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        let (mode, limit) = mode_limit;
        if snapshot != self.watermark().delta_seq {
            return Err(StableError::new(
                "UNSUPPORTED_SNAPSHOT",
                "paged full-text generation only serves its current watermark",
            ));
        }
        if limit == 0 || terms.is_empty() {
            return Err(StableError::new(
                "INVALID_INDEX_QUERY",
                "full-text terms and positive limit are required",
            ));
        }
        if terms.len() > self.config.bm25.max_query_terms as usize
            || terms
                .iter()
                .any(|term| term.is_empty() || term.len() > config::MAX_STRING_BYTES)
        {
            return Err(StableError::new(
                "INDEX_QUERY_LIMIT",
                "full-text query terms exceed configured limits",
            ));
        }
        let terms = normalize_query_terms(terms, mode);
        let _query_memory = self
            .resources
            .query_memory
            .reserve(memory::query_scratch(&self.config, terms.len())?)?;
        let overlay = self.overlay()?;
        let (statistics, postings_by_term, candidates, _posting_memory) = {
            let mut read_budget = ReadBudget::new(budget, self.config.max_query_io_bytes);
            let statistics = self.live_statistics(tenant, &overlay, &mut read_budget)?;
            if statistics.document_count == 0 {
                return candidate_set(
                    self.descriptor.domain,
                    snapshot,
                    self.base_watermark.policy_generation,
                    Vec::new(),
                );
            }
            if mode != FullTextMode::Phrase
                && overlay.changes.is_empty()
                && matches!(&self.base, BaseStorage::Paged { .. })
            {
                let scores = self.accumulate_base(tenant, &terms, statistics, &mut read_budget)?;
                let (rows, _memory) = scores.finish(mode, terms.len());
                return self.rank_results(tenant, limit, snapshot, eligibility, budget, rows);
            }
            let with_positions = mode == FullTextMode::Phrase;
            let mut postings_by_term = QueryTerms::new(mode, terms.len());
            let mut candidates = Candidates::default();
            let mut posting_memory = Vec::with_capacity(terms.len());
            for term in &terms {
                let (postings, reservation) =
                    self.live_postings(tenant, term, &overlay, &mut read_budget, with_positions)?;
                posting_memory.push(reservation);
                postings_by_term.push(postings, &mut candidates);
            }
            (statistics, postings_by_term, candidates, posting_memory)
        };
        let document_count = statistics.document_count as f32;
        let average_length = statistics.total_document_length as f32 / document_count;
        let keys = candidates.finish(mode, terms.len());
        let rows = keys.map(|(key, document_length)| {
            let score = postings_by_term.score(&key, |df, tf| {
                bm25_term_score(
                    document_count,
                    df as f32,
                    tf as f32,
                    document_length as f32,
                    average_length,
                    self.config.bm25.k1,
                    self.config.bm25.b,
                )
            });
            (key.id, score)
        });
        self.rank_results(tenant, limit, snapshot, eligibility, budget, rows)
    }

    fn rank_results(
        &self,
        tenant: &str,
        limit: usize,
        snapshot: CommitSeq,
        mut eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        budget: &mut ResourceBudget,
        keys: impl ExactSizeIterator<Item = (String, Option<f32>)>,
    ) -> Result<CandidateSet> {
        if keys.len() as u64 > self.config.max_query_candidates {
            self.resources.metrics.budget_failure();
            return Err(StableError::new(
                "BUDGET_EXCEEDED",
                "paged full-text candidate count exceeds provider limit",
            ));
        }
        budget.consume_candidates(keys.len())?;
        let mut ranked = rank::RankedHits::new(keys.len(), limit);
        for (id, score) in keys {
            budget.check_deadline()?;
            let Some(score) = score else {
                continue;
            };
            if let Some(filter) = eligibility.as_deref_mut() {
                let tenant_id = cognivium_types::TenantId::parse(tenant)?;
                let id = ResourceId::parse(id.clone())?;
                let allowed = filter.allows(&tenant_id, &id, budget)?;
                budget.check_deadline()?;
                if !allowed {
                    continue;
                }
            }
            ranked.push(id, score)?;
        }
        candidate_set(
            self.descriptor.domain,
            snapshot,
            self.base_watermark.policy_generation,
            ranked.finish(),
        )
    }

    fn live_statistics(
        &self,
        tenant: &str,
        overlay: &OverlayData,
        budget: &mut ReadBudget<'_>,
    ) -> Result<TenantStatistics> {
        let mut value = self.base_statistics(tenant, budget)?.unwrap_or_default();
        for (key, change) in &overlay.changes {
            if key.tenant != tenant {
                continue;
            }
            if let Some(base) = &change.base {
                value.document_count = value
                    .document_count
                    .checked_sub(1)
                    .ok_or_else(|| corrupt("tenant document count underflow"))?;
                value.total_document_length = value
                    .total_document_length
                    .checked_sub(u64::from(base.length))
                    .ok_or_else(|| corrupt("tenant document length underflow"))?;
            }
            if let Some(current) = &change.current {
                value.document_count = value
                    .document_count
                    .checked_add(1)
                    .ok_or_else(|| corrupt("tenant document count overflow"))?;
                value.total_document_length = value
                    .total_document_length
                    .checked_add(u64::from(current.length))
                    .ok_or_else(|| corrupt("tenant document length overflow"))?;
            }
        }
        Ok(value)
    }

    fn base_statistics(
        &self,
        tenant: &str,
        budget: &mut ReadBudget<'_>,
    ) -> Result<Option<TenantStatistics>> {
        match &self.base {
            BaseStorage::Memory(base) => Ok(base.tenants.get(tenant).copied()),
            BaseStorage::Paged { directory, .. } => {
                let key = EntryKey::tenant(tenant);
                Ok(directory
                    .lookup(&key, budget, &self.resources.metrics)?
                    .map(|entry| TenantStatistics {
                        document_count: entry.auxiliary_one,
                        total_document_length: entry.auxiliary_two,
                    }))
            }
        }
    }

    fn live_postings(
        &self,
        tenant: &str,
        term: &str,
        overlay: &OverlayData,
        budget: &mut ReadBudget<'_>,
        with_positions: bool,
    ) -> Result<(
        BTreeMap<DocumentKey, TermHit>,
        cognivium_common::MemoryReservation,
    )> {
        let (base_count, base_positions, paged_entry) = match &self.base {
            BaseStorage::Memory(base) => {
                let postings = base.postings.get(&(tenant.to_owned(), term.to_owned()));
                (
                    postings.map_or(0, Vec::len) as u64,
                    postings.map_or(0_u64, |values| {
                        values
                            .iter()
                            .map(|posting| posting.positions.len() as u64)
                            .sum()
                    }),
                    None,
                )
            }
            BaseStorage::Paged { directory, .. } => {
                let key = EntryKey::term(tenant, term);
                let entry = directory.lookup(&key, budget, &self.resources.metrics)?;
                (
                    entry.as_ref().map_or(0, |entry| entry.record_count),
                    entry.as_ref().map_or(0, |entry| entry.auxiliary_two),
                    entry,
                )
            }
        };
        let mut overlay_count = 0_u64;
        let mut overlay_positions = 0_u64;
        for (key, change) in &overlay.changes {
            if key.tenant == tenant
                && let Some(positions) = change
                    .current
                    .as_ref()
                    .and_then(|document| document.terms.get(term))
            {
                overlay_count = overlay_count
                    .checked_add(1)
                    .ok_or_else(|| corrupt("overlay posting count overflow"))?;
                overlay_positions = overlay_positions
                    .checked_add(positions.len() as u64)
                    .ok_or_else(|| corrupt("overlay position count overflow"))?;
            }
        }
        let query_bytes = posting_query_memory(
            base_count
                .checked_add(overlay_count)
                .ok_or_else(|| corrupt("query posting count overflow"))?,
            base_positions
                .checked_add(overlay_positions)
                .ok_or_else(|| corrupt("query position count overflow"))?,
        )?;
        let reservation = self.resources.query_memory.reserve(query_bytes)?;
        let mut values = BTreeMap::new();
        // Keep decoded results private until the entire extent is verified. The old
        // collector checked source commits only after all reads and page checks;
        // defer that error so a later corrupt page or exhausted I/O budget wins.
        let mut future_source = false;
        let mut consume = |posting: DecodedPosting| {
            if posting.source_commit > self.base_watermark.base_seq {
                future_source = true;
                return;
            }
            let key = DocumentKey {
                tenant: tenant.to_owned(),
                id: posting.document_id,
            };
            if !overlay.changes.contains_key(&key) {
                values.insert(key, posting.hit);
            }
        };
        match &self.base {
            BaseStorage::Memory(base) => {
                if let Some(postings) = base.postings.get(&(tenant.to_owned(), term.to_owned())) {
                    for posting in postings {
                        consume(DecodedPosting {
                            document_id: posting.document_id.clone(),
                            source_commit: posting.source_commit,
                            hit: TermHit::from_memory(
                                posting.document_length,
                                &posting.positions,
                                with_positions,
                            ),
                        });
                    }
                }
            }
            BaseStorage::Paged { data, .. } => {
                if let Some(entry) = paged_entry {
                    data.visit_postings(
                        &entry,
                        budget,
                        &self.resources.page_codecs,
                        &self.resources.metrics,
                        with_positions,
                        consume,
                    )?;
                }
            }
        }
        if future_source {
            return Err(corrupt("posting source commit exceeds base watermark"));
        }
        for (key, change) in &overlay.changes {
            if key.tenant != tenant {
                continue;
            }
            if let Some(current) = &change.current
                && let Some(positions) = current.terms.get(term)
            {
                values.insert(
                    key.clone(),
                    TermHit::from_memory(current.length, positions, with_positions),
                );
            }
        }
        Ok((values, reservation))
    }

    fn base_document(
        &self,
        key: &DocumentKey,
        budget: &mut ReadBudget<'_>,
    ) -> Result<Option<IndexedDocument>> {
        match &self.base {
            BaseStorage::Memory(base) => Ok(base.documents.get(key).cloned()),
            BaseStorage::Paged {
                directory, data, ..
            } => {
                let directory_key = EntryKey::document(&key.tenant, &key.id);
                let Some(entry) =
                    directory.lookup(&directory_key, budget, &self.resources.metrics)?
                else {
                    return Ok(None);
                };
                data.document(
                    &directory_key,
                    &entry,
                    budget,
                    &self.resources.page_codecs,
                    &self.resources.metrics,
                )
                .map(Some)
            }
        }
    }
}

impl Index for PagedFullTextIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        IndexWatermark {
            delta_seq: CommitSeq(self.delta_watermark.load(Ordering::Acquire)),
            ..self.base_watermark
        }
    }

    fn search(&self, query: &IndexQuery, budget: &mut ResourceBudget) -> Result<CandidateSet> {
        match query {
            IndexQuery::FullText {
                tenant,
                terms,
                mode,
                limit,
                snapshot,
            } => self.search_full_text(
                tenant.as_str(),
                terms,
                (*mode, *limit),
                None,
                *snapshot,
                budget,
            ),
            _ => Err(StableError::new(
                "UNSUPPORTED_CAPABILITY",
                "paged full-text provider only supports full-text queries",
            )),
        }
    }

    fn search_filtered(
        &self,
        query: &IndexQuery,
        eligibility: &mut dyn cognivium_index_api::CandidateEligibility,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        match query {
            IndexQuery::FullText {
                tenant,
                terms,
                mode,
                limit,
                snapshot,
            } => self.search_full_text(
                tenant.as_str(),
                terms,
                (*mode, *limit),
                Some(eligibility),
                *snapshot,
                budget,
            ),
            _ => Err(StableError::new(
                "UNSUPPORTED_CAPABILITY",
                "full-text query required",
            )),
        }
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        let overlay = self.overlay()?;
        let mut entries = self.base_document_count;
        for change in overlay.changes.values() {
            match (change.base.is_some(), change.current.is_some()) {
                (false, true) => entries = entries.checked_add(1).ok_or_else(count_corrupt)?,
                (true, false) => entries = entries.checked_sub(1).ok_or_else(count_corrupt)?,
                _ => {}
            }
        }
        Ok(IndexStatistics {
            entries,
            bytes: self
                .artifact_bytes
                .saturating_add(memory::overlay_bytes(&overlay)?),
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        if self.config.bm25.k1 <= 0.0
            || !self.config.bm25.k1.is_finite()
            || !self.config.bm25.b.is_finite()
            || self.base_watermark.base_seq != self.base_watermark.delta_seq
        {
            return Err(corrupt("index configuration or base watermark is invalid"));
        }
        if let BaseStorage::Memory(base) = &self.base {
            if base.documents.len() as u64 != self.base_document_count {
                return Err(corrupt("memory base document count is invalid"));
            }
            for (key, document) in &base.documents {
                if document.length == 0
                    || document.source_commit > self.base_watermark.base_seq
                    || ResourceId::parse(key.id.clone()).is_err()
                {
                    return Err(corrupt("memory base document is invalid"));
                }
            }
        }
        let overlay = self.overlay()?;
        let (live_documents, overlay_terms, overlay_positions) =
            overlay_shape(self.base_document_count, &overlay)?;
        if overlay.changes.len() > self.config.bm25.max_overlay_documents as usize
            || live_documents > self.config.bm25.max_documents
            || overlay_terms > self.config.max_overlay_terms
            || overlay_positions > self.config.max_overlay_positions
            || memory::overlay_bytes(&overlay)? > self.config.max_overlay_bytes
            || overlay.watermark < self.base_watermark.base_seq
            || overlay.changes.values().any(|change| {
                change
                    .current
                    .as_ref()
                    .is_some_and(|document| document.source_commit > overlay.watermark)
            })
        {
            return Err(corrupt("overlay shape or watermark is invalid"));
        }
        Ok(())
    }

    fn scrub(&self, budget: &mut ResourceBudget) -> Result<cognivium_index_api::IndexScrubReport> {
        scrub::scrub(self, budget)
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes.load(Ordering::Acquire))
    }
}

impl MutableIndex for PagedFullTextIndex {
    fn apply_memory(&self, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        memory::apply(
            self.resident_bytes.load(Ordering::Acquire),
            &self.config,
            self.analyzer.as_ref(),
            deltas,
        )
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let current = self.overlay()?;
        let mut next = (*current).clone();
        let mut io_budget = ResourceBudget::new(
            usize::MAX,
            self.config.max_apply_io_bytes,
            Deadline::after(Duration::from_secs(30)),
        );
        let _apply_memory = self
            .resources
            .query_memory
            .reserve(memory::query_scratch(&self.config, 1)?)?;
        let mut read_budget = ReadBudget::new(&mut io_budget, self.config.max_apply_io_bytes);
        for delta in deltas {
            if delta.commit_seq < next.watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "paged full-text sequence moved backwards",
                ));
            }
            if delta.operation != DeltaOperation::Noop {
                let key = DocumentKey {
                    tenant: delta.tenant.as_str().to_owned(),
                    id: delta.resource_id.as_str().to_owned(),
                };
                let base = match next.changes.get(&key) {
                    Some(change) => change.base.clone(),
                    None => self.base_document(&key, &mut read_budget)?,
                };
                if base
                    .as_ref()
                    .is_some_and(|document| document.source_commit > self.base_watermark.base_seq)
                {
                    return Err(corrupt(
                        "base document source commit exceeds base watermark",
                    ));
                }
                let current = match delta.operation {
                    DeltaOperation::Upsert => Some(index_document(
                        self.analyzer.as_ref(),
                        delta.text.as_deref().unwrap_or_default(),
                        delta.commit_seq,
                        self.config.bm25.max_positions_per_document,
                    )?),
                    DeltaOperation::Delete => None,
                    DeltaOperation::Noop => unreachable!(),
                };
                next.changes.insert(key, DocumentChange { base, current });
            }
            next.watermark = delta.commit_seq;
        }
        let (live_documents, overlay_terms, overlay_positions) =
            overlay_shape(self.base_document_count, &next)?;
        let overlay_bytes = memory::overlay_bytes(&next)?;
        if next.changes.len() > self.config.bm25.max_overlay_documents as usize
            || live_documents > self.config.bm25.max_documents
            || overlay_terms > self.config.max_overlay_terms
            || overlay_positions > self.config.max_overlay_positions
            || overlay_bytes > self.config.max_overlay_bytes
        {
            return Err(StableError::new(
                "INDEX_DELTA_LIMIT",
                "paged full-text overlay exceeds a configured shape limit",
            ));
        }
        let resident = self
            .base_resident_bytes
            .checked_add(overlay_bytes)
            .ok_or_else(|| corrupt("resident memory count overflow"))?;
        let mut guard = self
            .overlay
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "paged full-text overlay poisoned"))?;
        if guard.watermark != current.watermark {
            return Err(StableError::new(
                "CONCURRENT_INDEX_APPLY",
                "paged full-text overlay changed during apply",
            ));
        }
        *guard = Arc::new(next.clone());
        self.resident_bytes.store(resident, Ordering::Release);
        self.delta_watermark
            .store(next.watermark.0, Ordering::Release);
        Ok(self.watermark())
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.watermark())
    }
}

#[derive(Debug)]
struct Builder {
    descriptor: IndexDescriptor,
    analyzer: Arc<dyn Analyzer>,
    config: PagedFullTextConfig,
    resources: PagedFullTextResources,
    documents: BTreeMap<DocumentKey, IndexedDocument>,
    watermark: CommitSeq,
}

impl IndexBuilder for Builder {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()> {
        let mut documents = self.documents.clone();
        let mut watermark = self.watermark;
        for delta in deltas {
            if delta.commit_seq < watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "paged full-text build sequence moved backwards",
                ));
            }
            let key = DocumentKey {
                tenant: delta.tenant.as_str().to_owned(),
                id: delta.resource_id.as_str().to_owned(),
            };
            match delta.operation {
                DeltaOperation::Upsert => {
                    documents.insert(
                        key,
                        index_document(
                            self.analyzer.as_ref(),
                            delta.text.as_deref().unwrap_or_default(),
                            delta.commit_seq,
                            self.config.bm25.max_positions_per_document,
                        )?,
                    );
                }
                DeltaOperation::Delete => {
                    documents.remove(&key);
                }
                DeltaOperation::Noop => {}
            }
            watermark = delta.commit_seq;
        }
        if documents.len() > self.config.bm25.max_documents as usize {
            return Err(StableError::new(
                "INDEX_BUILD_LIMIT",
                "paged full-text document count exceeds configured limit",
            ));
        }
        self.documents = documents;
        self.watermark = watermark;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
        let base = Arc::new(build_base(self.documents)?);
        let producer = PagedFullTextArtifactProducer::new(
            &base,
            &self.config,
            &self.resources,
            self.descriptor.format,
            self.analyzer.as_ref(),
        )?;
        let artifact_bytes = producer.maximum_total_bytes_value();
        let base_resident_bytes = memory::base_bytes(&base)?;
        let overlay = Arc::new(OverlayData {
            changes: BTreeMap::new(),
            watermark: self.watermark,
        });
        let resident_bytes = base_resident_bytes
            .checked_add(memory::overlay_bytes(&overlay)?)
            .ok_or_else(|| corrupt("buffered index resident memory overflow"))?;
        let checked_entries = base.documents.len() as u64;
        let base_watermark = IndexWatermark {
            base_seq: self.watermark,
            delta_seq: self.watermark,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let index = PagedFullTextIndex {
            descriptor: self.descriptor,
            analyzer: self.analyzer,
            config: self.config,
            resources: self.resources,
            base: BaseStorage::Memory(base),
            base_document_count: checked_entries,
            base_watermark,
            base_resident_bytes,
            artifact_bytes,
            overlay: RwLock::new(overlay),
            delta_watermark: AtomicU64::new(self.watermark.0),
            resident_bytes: AtomicU64::new(resident_bytes),
        };
        index.verify()?;
        Ok(IndexBuildOutput {
            index: Box::new(index),
            artifact_files: BTreeMap::new(),
            artifact_producer: Some(Box::new(producer)),
            verification: IndexVerificationReport {
                checked_files: 3,
                checked_entries,
                exact_samples: u32::try_from(checked_entries).unwrap_or(u32::MAX),
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
        })
    }
}

#[derive(Debug)]
pub struct PagedFullTextIndexProvider {
    id: ProviderId,
    analyzers: Arc<AnalyzerRegistry>,
    resources: PagedFullTextResources,
}

impl PagedFullTextIndexProvider {
    pub fn new(
        id: ProviderId,
        analyzers: Arc<AnalyzerRegistry>,
        resources: PagedFullTextResources,
    ) -> Self {
        Self {
            id,
            analyzers,
            resources,
        }
    }

    pub fn normalize_config(&self, config: &[u8]) -> Result<Vec<u8>> {
        config::parse_config(config).map(|(_, canonical, _)| canonical)
    }

    pub fn metrics_snapshot(&self) -> PagedFullTextMetricsSnapshot {
        self.resources.metrics.snapshot()
    }

    pub fn query_memory_snapshot(&self) -> PagedFullTextQueryMemorySnapshot {
        self.resources.query_memory.snapshot()
    }

    fn validated(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<(PagedFullTextConfig, Arc<dyn Analyzer>)> {
        if descriptor.provider != self.id {
            return Err(StableError::new(
                "PROVIDER_MISMATCH",
                "descriptor provider does not match paged full-text provider",
            ));
        }
        if descriptor.format != (FormatVersion { major: 1, minor: 0 }) {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "paged full-text format version is unsupported",
            ));
        }
        if descriptor.capabilities != self.capabilities() {
            return Err(StableError::new(
                "CAPABILITY_MISMATCH",
                "descriptor capabilities do not match paged full-text provider",
            ));
        }
        let (config, _, digest) = config::parse_config(normalized_config)?;
        if digest != descriptor.config_digest {
            return Err(StableError::new(
                "CONFIG_DIGEST_MISMATCH",
                "paged full-text config does not match descriptor digest",
            ));
        }
        let analyzer = self
            .analyzers
            .analyzer(&cognivium_index_bm25_core::analyzer_id(&config.bm25)?)?;
        Ok((config, analyzer))
    }
}

impl IndexProvider for PagedFullTextIndexProvider {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            queries: BTreeSet::from([QueryCapability::FullText, QueryCapability::Phrase]),
            consistency: ConsistencyCapability::DeltaAware,
            supports_pre_filter: true,
            supports_delete: true,
        }
    }

    fn build_mode(&self) -> IndexBuildMode {
        IndexBuildMode::External
    }

    fn artifact_open_mode(&self) -> ArtifactOpenMode {
        ArtifactOpenMode::VerifiedRange
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        let (config, _, digest) = config::parse_config(config)?;
        self.analyzers
            .analyzer(&cognivium_index_bm25_core::analyzer_id(&config.bm25)?)?;
        Ok(digest)
    }

    fn build_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        deltas: &[IndexDelta],
    ) -> Result<IndexMemoryEstimate> {
        let (config, analyzer) = self.validated(descriptor, normalized_config)?;
        memory::build(&config, analyzer.as_ref(), deltas)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        let (config, analyzer) = self.validated(&descriptor, normalized_config)?;
        Ok(Box::new(Builder {
            descriptor,
            analyzer,
            config,
            resources: self.resources.clone(),
            documents: BTreeMap::new(),
            watermark: CommitSeq(0),
        }))
    }

    fn external_build_plan(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildPlan> {
        let (config, analyzer) = self.validated(descriptor, normalized_config)?;
        plan_for(&config, analyzer.as_ref(), normalized_config, source)
    }

    fn create_external_profiler(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Option<Box<dyn ExternalBuildProfiler>>> {
        let (config, analyzer) = self.validated(descriptor, normalized_config)?;
        Ok(Some(Box::new(PagedFullTextProfiler::new(
            descriptor.provider.clone(),
            descriptor.config_digest.clone(),
            analyzer,
            &config,
        ))))
    }

    fn external_build_plan_with_projection(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
        projection: Option<&ExternalBuildProjection>,
    ) -> Result<ExternalBuildPlan> {
        let (config, analyzer) = self.validated(descriptor, normalized_config)?;
        match projection {
            Some(projection) => profiled_plan_for(
                &config,
                analyzer.as_ref(),
                normalized_config,
                source,
                projection,
                &descriptor.provider,
                &descriptor.config_digest,
            ),
            None => plan_for(&config, analyzer.as_ref(), normalized_config, source),
        }
    }

    fn create_external(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        plan: ExternalBuildPlan,
    ) -> Result<Box<dyn ExternalIndexBuilder>> {
        let (config, analyzer) = self.validated(&descriptor, normalized_config)?;
        Ok(Box::new(PagedExternalBuilder::new(
            config,
            analyzer,
            self.resources.clone(),
            &descriptor,
            plan,
            normalized_config,
        )))
    }

    fn open_range_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        artifact: &ArtifactRangeSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        let (config, _) = self.validated(descriptor, normalized_config)?;
        let directory = artifact
            .files
            .get(DIRECTORY_FILE)
            .ok_or_else(|| corrupt("directory artifact is missing"))?;
        let root_memory = inspect_root_memory(directory.source.as_ref(), &config)?;
        memory::open_range(&config, artifact, root_memory)
    }

    fn open_range(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactRangeSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let (config, analyzer) = self.validated(&descriptor, normalized_config)?;
        validate_binding(&descriptor, &artifact)?;
        let expected = BTreeSet::from([
            META_FILE.to_owned(),
            DIRECTORY_FILE.to_owned(),
            DATA_FILE.to_owned(),
        ]);
        if artifact.files.keys().cloned().collect::<BTreeSet<_>>() != expected {
            return Err(corrupt("artifact file set is invalid"));
        }
        let metadata_file = &artifact.files[META_FILE];
        let metadata_file_bytes = metadata_file.metadata.bytes;
        if metadata_file.metadata.bytes > config::MAX_METADATA_BYTES as u64 {
            return Err(corrupt("metadata exceeds byte limit"));
        }
        let metadata_bytes = read_source_vec(
            metadata_file.source.as_ref(),
            0,
            metadata_file.metadata.bytes as usize,
        )?;
        let metadata: ArtifactMetadata =
            serde_json::from_slice(&metadata_bytes).map_err(|value| corrupt(value.to_string()))?;
        let directory_file = &artifact.files[DIRECTORY_FILE];
        let data_file = &artifact.files[DATA_FILE];
        let directory = DirectoryIndex::open(directory_file.source.clone(), &config)?;
        let data = DataIndex::open(data_file.source.clone(), &config)?;
        if metadata.format != descriptor.format
            || metadata.config != config
            || metadata.analyzer_id != analyzer.analyzer_id()
            || metadata.analyzer_version != analyzer.version()
            || metadata.analyzer_config_digest != analyzer.config_digest()
            || metadata.document_count != data.document_count()
            || metadata.term_count != data.term_count()
            || metadata.directory_entry_count != directory.entry_count()
            || metadata.page_count != data.page_count()
            || metadata.raw_pages.saturating_add(metadata.compressed_pages) != metadata.page_count
            || metadata.directory_bytes != directory.file_bytes()
            || metadata.directory_bytes != directory_file.metadata.bytes
            || metadata.data_bytes != data.file_bytes()
            || metadata.data_bytes != data_file.metadata.bytes
            || metadata.directory_entry_count
                != metadata
                    .document_count
                    .saturating_add(metadata.term_count)
                    .saturating_add(metadata.tenant_count)
        {
            return Err(corrupt("artifact metadata and file shapes disagree"));
        }
        let base_watermark = artifact.manifest.body.seed.watermark;
        let root_bytes = directory.root_memory_bytes();
        let base_resident_bytes = root_bytes.saturating_add(8 * 1024);
        let overlay = Arc::new(OverlayData {
            changes: BTreeMap::new(),
            watermark: base_watermark.base_seq,
        });
        let resident_bytes = base_resident_bytes
            .checked_add(memory::overlay_bytes(&overlay)?)
            .ok_or_else(|| corrupt("range index resident bytes overflow"))?;
        let index = PagedFullTextIndex {
            descriptor,
            analyzer,
            config,
            resources: self.resources.clone(),
            base: BaseStorage::Paged {
                directory,
                data,
                artifact: Box::new(artifact),
            },
            base_document_count: metadata.document_count,
            base_watermark,
            base_resident_bytes,
            artifact_bytes: metadata
                .directory_bytes
                .saturating_add(metadata.data_bytes)
                .saturating_add(metadata_file_bytes),
            overlay: RwLock::new(overlay),
            delta_watermark: AtomicU64::new(base_watermark.base_seq.0),
            resident_bytes: AtomicU64::new(resident_bytes),
        };
        index.verify()?;
        Ok(Box::new(index))
    }
}

fn validate_binding(descriptor: &IndexDescriptor, artifact: &ArtifactRangeSnapshot) -> Result<()> {
    let seed = &artifact.manifest.body.seed;
    if seed.key.index_id != descriptor.id
        || seed.key.generation != descriptor.generation
        || seed.provider != descriptor.provider
        || seed.format != descriptor.format
        || seed.config_digest != descriptor.config_digest
        || seed.descriptor_digest != descriptor_digest(descriptor)?
        || seed.watermark.base_seq != seed.watermark.delta_seq
    {
        Err(StableError::new(
            "ARTIFACT_DESCRIPTOR_MISMATCH",
            "paged full-text artifact is not bound to the descriptor",
        ))
    } else {
        Ok(())
    }
}

fn candidate_set(
    domain: cognivium_types::Domain,
    snapshot: CommitSeq,
    policy_generation: Generation,
    ranked: Vec<(ResourceId, f32)>,
) -> Result<CandidateSet> {
    let mut ids = IdSet::default();
    let scores = ranked
        .into_iter()
        .map(|(id, score)| {
            ids.insert(id.clone());
            ScoredId { id, score }
        })
        .collect();
    let result = CandidateSet {
        domain,
        snapshot,
        ids,
        scores,
        filter_provenance: FilterProvenance {
            filters: vec!["tenant".into()],
            policy_generation,
        },
        authoritative_acl_checked: false,
    };
    result.validate()?;
    Ok(result)
}

fn count_corrupt() -> StableError {
    corrupt("live document count overflow or underflow")
}

fn posting_query_memory(records: u64, positions: u64) -> Result<usize> {
    let record_bytes = records
        .checked_mul((config::MAX_STRING_BYTES + 512) as u64)
        .ok_or_else(|| corrupt("query posting memory overflow"))?;
    let position_bytes = positions
        .checked_mul(4)
        .ok_or_else(|| corrupt("query position memory overflow"))?;
    let bytes = record_bytes
        .checked_add(position_bytes)
        .and_then(|value| value.checked_mul(3))
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| corrupt("query posting memory overflow"))?;
    usize::try_from(bytes).map_err(|_| corrupt("query posting memory exceeds address space"))
}

fn overlay_shape(base_documents: u64, overlay: &OverlayData) -> Result<(u64, u64, u64)> {
    let mut documents = base_documents;
    let mut terms = 0_u64;
    let mut positions = 0_u64;
    for change in overlay.changes.values() {
        match (change.base.is_some(), change.current.is_some()) {
            (false, true) => {
                documents = documents
                    .checked_add(1)
                    .ok_or_else(|| corrupt("live document count overflow"))?;
            }
            (true, false) => {
                documents = documents
                    .checked_sub(1)
                    .ok_or_else(|| corrupt("live document count underflow"))?;
            }
            _ => {}
        }
        if let Some(document) = &change.current {
            terms = terms
                .checked_add(document.terms.len() as u64)
                .ok_or_else(|| corrupt("overlay term count overflow"))?;
            for values in document.terms.values() {
                positions = positions
                    .checked_add(values.len() as u64)
                    .ok_or_else(|| corrupt("overlay position count overflow"))?;
            }
        }
    }
    Ok((documents, terms, positions))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_CORRUPT", message)
}

#[cfg(test)]
mod tests;
