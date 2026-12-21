#![forbid(unsafe_code)]

mod build_memory;
mod codec;
mod config;
mod memory;
mod model;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    Analyzer, AnalyzerRegistry, ArtifactSnapshot, CapabilitySet, ConsistencyCapability,
    DeltaOperation, FormatVersion, FullTextMode, Index, IndexBuildOutput, IndexBuilder, IndexDelta,
    IndexDescriptor, IndexProvider, IndexQuery, IndexStatistics, IndexVerificationReport,
    IndexWatermark, MutableIndex, QueryCapability, descriptor_digest,
};
use cognivium_index_bm25_core::{
    bm25_term_score, candidate_keys, index_document, matches_phrase, normalize_query_terms,
    sort_ranked,
};
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ResourceId, ScoredId,
};
use serde::{Deserialize, Serialize};

pub use config::Bm25Config;

use crate::codec::{build_base, decode, document_statistics, encode_documents, encode_postings};
use crate::config::{analyzer_id, parse_config};
use crate::model::{BaseData, DocumentKey, IndexedDocument, OverlayData, Posting};

const META_FILE: &str = "bm25.meta.json";
const DOCUMENT_FILE: &str = "bm25.documents.bin";
const POSTING_FILE: &str = "bm25.postings.bin";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ArtifactMetadata {
    format: FormatVersion,
    analyzer_id: ProviderId,
    analyzer_version: FormatVersion,
    analyzer_config_digest: Digest,
    k1: f32,
    b: f32,
    document_count: u64,
    posting_term_count: u64,
}

#[derive(Debug)]
pub struct Bm25Index {
    descriptor: IndexDescriptor,
    analyzer: Arc<dyn Analyzer>,
    config: Bm25Config,
    base: Arc<BaseData>,
    base_resident_bytes: u64,
    base_watermark: IndexWatermark,
    overlay: RwLock<OverlayData>,
    artifact_bytes: u64,
    resident_bytes: AtomicU64,
}

impl Bm25Index {
    fn overlay(&self) -> Result<RwLockReadGuard<'_, OverlayData>> {
        self.overlay
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "BM25 overlay lock poisoned"))
    }

    fn candidate_set(
        &self,
        snapshot: CommitSeq,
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
            domain: self.descriptor.domain,
            snapshot,
            ids,
            scores,
            filter_provenance: FilterProvenance {
                filters: vec!["tenant".into()],
                policy_generation: self.base_watermark.policy_generation,
            },
            authoritative_acl_checked: false,
        };
        result.validate()?;
        Ok(result)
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
        let watermark = self.watermark();
        if snapshot != watermark.delta_seq {
            return Err(StableError::new(
                "UNSUPPORTED_SNAPSHOT",
                "BM25 generation only serves its current watermark",
            ));
        }
        if limit == 0 || terms.is_empty() {
            return Err(StableError::new(
                "INVALID_INDEX_QUERY",
                "full-text terms and positive limit are required",
            ));
        }
        if terms.len() > usize::try_from(self.config.max_query_terms).unwrap_or(usize::MAX)
            || terms
                .iter()
                .any(|term| term.is_empty() || term.len() > 4_096)
        {
            return Err(StableError::new(
                "INDEX_QUERY_LIMIT",
                "full-text query terms exceed configured limits",
            ));
        }
        let query_terms = normalize_query_terms(terms, mode);
        let overlay = self.overlay()?;
        let (document_count, total_document_length) =
            live_document_statistics(&self.base, &overlay, tenant)?;
        if document_count == 0 {
            return self.candidate_set(snapshot, Vec::new());
        }
        let document_count = document_count as f32;
        let average_length = total_document_length as f32 / document_count;

        let mut postings_by_term = Vec::with_capacity(query_terms.len());
        let mut io_bytes = 0_u64;
        for term in &query_terms {
            let postings = live_postings(&self.base, &overlay, tenant, term);
            io_bytes = io_bytes
                .checked_add(
                    postings
                        .values()
                        .map(|positions| positions.len() as u64 * 4)
                        .sum::<u64>(),
                )
                .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "postings size overflow"))?;
            postings_by_term.push(postings);
        }
        budget.consume_io(io_bytes)?;

        let candidate_keys = candidate_keys(&postings_by_term, mode);
        budget.consume_candidates(candidate_keys.len())?;
        let mut ranked = Vec::new();
        let mut score_candidate = |key: DocumentKey, id: Option<ResourceId>| -> Result<()> {
            if mode == FullTextMode::Phrase && !matches_phrase(&key, &postings_by_term) {
                return Ok(());
            }
            let document_length = live_document_length(&self.base, &overlay, tenant, &key.id)
                .ok_or_else(|| StableError::new("INDEX_CORRUPT", "candidate document is missing"))?
                as f32;
            let mut score = 0.0_f32;
            for postings in &postings_by_term {
                let Some(positions) = postings.get(&key) else {
                    continue;
                };
                let frequency = positions.len() as f32;
                let document_frequency = postings.len() as f32;
                score += bm25_term_score(
                    document_count,
                    document_frequency,
                    frequency,
                    document_length,
                    average_length,
                    self.config.k1,
                    self.config.b,
                );
            }
            if !score.is_finite() {
                return Err(StableError::new(
                    "INDEX_CORRUPT",
                    "BM25 produced a non-finite score",
                ));
            }
            let id = match id {
                Some(id) => id,
                None => resource_id(&key.id)?,
            };
            ranked.push((id, score));
            Ok(())
        };
        if let Some(filter) = eligibility {
            let tenant_id = cognivium_types::TenantId::parse(tenant)?;
            let candidates = candidate_keys.into_iter().map(|key| {
                Ok((
                    std::borrow::Cow::Owned(ResourceId::parse(key.id.clone())?),
                    key,
                ))
            });
            cognivium_index_api::visit_filtered(
                &tenant_id,
                candidates,
                usize::MAX,
                filter,
                budget,
                |id, key, allowed, _| {
                    if allowed {
                        score_candidate(key, Some(id.into_owned()))?;
                    }
                    Ok(())
                },
            )?;
        } else {
            for key in candidate_keys {
                budget.check_deadline()?;
                score_candidate(key, None)?;
            }
        }
        sort_ranked(&mut ranked);
        ranked.truncate(limit);
        self.candidate_set(snapshot, ranked)
    }
}

impl Index for Bm25Index {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        let delta_seq = self
            .overlay()
            .map_or(self.base_watermark.delta_seq, |overlay| overlay.watermark);
        IndexWatermark {
            delta_seq,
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
                "BM25 provider only supports full-text queries",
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
        let entries = live_document_count(&self.base, &overlay);
        let overlay_bytes = overlay
            .changes
            .iter()
            .map(|(key, document)| {
                key.tenant.len()
                    + key.id.len()
                    + document.as_ref().map_or(0, |document| {
                        document
                            .terms
                            .iter()
                            .map(|(term, positions)| term.len() + positions.len() * 4)
                            .sum::<usize>()
                    })
            })
            .sum::<usize>();
        Ok(IndexStatistics {
            entries: u64::try_from(entries)
                .map_err(|_| StableError::new("INDEX_LIMIT", "document count overflow"))?,
            bytes: self
                .artifact_bytes
                .saturating_add(u64::try_from(overlay_bytes).unwrap_or(u64::MAX)),
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        if self.descriptor.provider.as_str().is_empty()
            || !self.config.k1.is_finite()
            || !self.config.b.is_finite()
            || self.base.documents.len()
                > usize::try_from(self.config.max_documents).unwrap_or(usize::MAX)
        {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "BM25 descriptor or configuration is invalid",
            ));
        }
        let mut position_counts = BTreeMap::<DocumentKey, usize>::new();
        for (key, document) in &self.base.documents {
            if document.length == 0
                || document.length > self.config.max_positions_per_document
                || document.source_commit > self.base_watermark.base_seq
                || ResourceId::parse(key.id.clone()).is_err()
                || cognivium_types::TenantId::parse(key.tenant.clone()).is_err()
            {
                return Err(StableError::new(
                    "INDEX_CORRUPT",
                    "BM25 document table is invalid",
                ));
            }
        }
        for ((tenant, _), postings) in &self.base.postings {
            let mut previous_id: Option<&str> = None;
            for posting in postings {
                if previous_id.is_some_and(|value| value >= posting.document_id.as_str())
                    || posting.positions.is_empty()
                    || posting
                        .positions
                        .windows(2)
                        .any(|values| values[0] >= values[1])
                {
                    return Err(StableError::new(
                        "INDEX_CORRUPT",
                        "BM25 posting ordering is invalid",
                    ));
                }
                let key = DocumentKey {
                    tenant: tenant.clone(),
                    id: posting.document_id.clone(),
                };
                let document = self.base.documents.get(&key).ok_or_else(|| {
                    StableError::new("INDEX_CORRUPT", "BM25 posting references missing document")
                })?;
                if posting
                    .positions
                    .last()
                    .is_some_and(|position| *position >= document.length)
                {
                    return Err(StableError::new(
                        "INDEX_CORRUPT",
                        "BM25 position exceeds document length",
                    ));
                }
                let position_count = position_counts.entry(key).or_default();
                *position_count = position_count
                    .checked_add(posting.positions.len())
                    .ok_or_else(|| {
                        StableError::new("INDEX_CORRUPT", "BM25 position count overflow")
                    })?;
                if *position_count
                    > usize::try_from(self.config.max_positions_per_document).unwrap_or(usize::MAX)
                {
                    return Err(StableError::new(
                        "INDEX_CORRUPT",
                        "BM25 document exceeds position limit",
                    ));
                }
                previous_id = Some(&posting.document_id);
            }
        }
        if self.base.tenant_statistics != document_statistics(&self.base.documents) {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "BM25 tenant statistics do not match the document table",
            ));
        }
        let overlay = self.overlay()?;
        if overlay.changes.len()
            > usize::try_from(self.config.max_overlay_documents).unwrap_or(usize::MAX)
            || overlay.watermark < self.base_watermark.base_seq
            || overlay.changes.values().flatten().any(|document| {
                document.source_commit > overlay.watermark
                    || document
                        .terms
                        .values()
                        .try_fold(0_usize, |total, positions| {
                            total.checked_add(positions.len())
                        })
                        .is_none_or(|count| {
                            count
                                > usize::try_from(self.config.max_positions_per_document)
                                    .unwrap_or(usize::MAX)
                        })
            })
        {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "BM25 overlay exceeds configured limit",
            ));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes.load(Ordering::Acquire))
    }
}

impl MutableIndex for Bm25Index {
    fn apply_memory(&self, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        memory::apply(
            self.resident_bytes.load(Ordering::Acquire),
            self.base_resident_bytes,
            self.analyzer.as_ref(),
            deltas,
        )
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut overlay = self
            .overlay
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "BM25 overlay lock poisoned"))?;
        if deltas
            .iter()
            .all(|delta| delta.operation == DeltaOperation::Noop)
        {
            if deltas
                .iter()
                .any(|delta| delta.commit_seq < overlay.watermark)
            {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "BM25 delta sequence moved backwards",
                ));
            }
            if let Some(last) = deltas.last() {
                overlay.watermark = last.commit_seq;
            }
            drop(overlay);
            return Ok(self.watermark());
        }
        let mut next = overlay.clone();
        for delta in deltas {
            if delta.commit_seq < next.watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "BM25 delta sequence moved backwards",
                ));
            }
            let key = DocumentKey {
                tenant: delta.tenant.as_str().to_owned(),
                id: delta.resource_id.as_str().to_owned(),
            };
            match delta.operation {
                DeltaOperation::Upsert => {
                    let document = index_document(
                        self.analyzer.as_ref(),
                        delta.text.as_deref().unwrap_or_default(),
                        delta.commit_seq,
                        self.config.max_positions_per_document,
                    )?;
                    next.changes.insert(key, Some(document));
                }
                DeltaOperation::Delete => {
                    next.changes.insert(key, None);
                }
                DeltaOperation::Noop => {}
            }
            next.watermark = delta.commit_seq;
        }
        if next.changes.len()
            > usize::try_from(self.config.max_overlay_documents).unwrap_or(usize::MAX)
            || live_document_count(&self.base, &next)
                > usize::try_from(self.config.max_documents).unwrap_or(usize::MAX)
        {
            return Err(StableError::new(
                "INDEX_DELTA_LIMIT",
                "BM25 delta overlay exceeds configured limits",
            ));
        }
        let resident_bytes =
            memory::resident_from_parts(self.base_resident_bytes, memory::overlay_bytes(&next)?)?;
        *overlay = next;
        self.resident_bytes.store(resident_bytes, Ordering::Release);
        drop(overlay);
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
    config: Bm25Config,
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
                    "BM25 build sequence moved backwards",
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
                            self.config.max_positions_per_document,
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
        if documents.len() > usize::try_from(self.config.max_documents).unwrap_or(usize::MAX) {
            return Err(StableError::new(
                "INDEX_BUILD_LIMIT",
                "BM25 document count exceeds configured limit",
            ));
        }
        self.documents = documents;
        self.watermark = watermark;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
        let Self {
            descriptor,
            analyzer,
            config,
            documents,
            watermark,
        } = *self;
        let base = Arc::new(build_base(documents));
        let document_bytes = encode_documents(&base)?;
        let posting_bytes = encode_postings(&base)?;
        let metadata = ArtifactMetadata {
            format: descriptor.format,
            analyzer_id: analyzer.analyzer_id(),
            analyzer_version: analyzer.version(),
            analyzer_config_digest: analyzer.config_digest(),
            k1: config.k1,
            b: config.b,
            document_count: base.documents.len() as u64,
            posting_term_count: base.postings.len() as u64,
        };
        let metadata_bytes = serde_json::to_vec(&metadata)
            .map_err(|value| StableError::new("INDEX_FORMAT", value.to_string()))?;
        let artifact_files = BTreeMap::from([
            (META_FILE.to_owned(), metadata_bytes),
            (DOCUMENT_FILE.to_owned(), document_bytes),
            (POSTING_FILE.to_owned(), posting_bytes),
        ]);
        let artifact_bytes = artifact_files
            .values()
            .map(|bytes| bytes.len() as u64)
            .sum();
        let checked_entries = base.documents.len() as u64;
        let base_watermark = IndexWatermark {
            base_seq: watermark,
            delta_seq: watermark,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let overlay = OverlayData {
            changes: BTreeMap::new(),
            watermark,
        };
        let base_resident_bytes = memory::base_resident(&base)?;
        let resident_bytes =
            memory::resident_from_parts(base_resident_bytes, memory::overlay_bytes(&overlay)?)?;
        let index = Bm25Index {
            descriptor,
            analyzer,
            config,
            base,
            base_resident_bytes,
            base_watermark,
            overlay: RwLock::new(overlay),
            artifact_bytes,
            resident_bytes: AtomicU64::new(resident_bytes),
        };
        index.verify()?;
        Ok(IndexBuildOutput {
            index: Box::new(index),
            artifact_files,
            artifact_producer: None,
            verification: IndexVerificationReport {
                checked_files: 3,
                checked_entries,
                exact_samples: 0,
                recall_at_k: None,
                recall_k: None,
            },
        })
    }
}

#[derive(Debug)]
pub struct Bm25IndexProvider {
    id: ProviderId,
    analyzers: Arc<AnalyzerRegistry>,
}

impl Bm25IndexProvider {
    pub fn new(id: ProviderId, analyzers: Arc<AnalyzerRegistry>) -> Self {
        Self { id, analyzers }
    }

    pub fn normalize_config(&self, config: &[u8]) -> Result<Vec<u8>> {
        parse_config(config).map(|(_, canonical, _)| canonical)
    }

    fn validated(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<(Bm25Config, Arc<dyn Analyzer>)> {
        if descriptor.provider != self.id {
            return Err(StableError::new(
                "PROVIDER_MISMATCH",
                "descriptor provider does not match BM25 provider",
            ));
        }
        if descriptor.format.major != 1 {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "BM25 index format major is unsupported",
            ));
        }
        if descriptor.capabilities != self.capabilities() {
            return Err(StableError::new(
                "CAPABILITY_MISMATCH",
                "descriptor capabilities do not match BM25 provider",
            ));
        }
        let (config, _, digest) = parse_config(normalized_config)?;
        if digest != descriptor.config_digest {
            return Err(StableError::new(
                "CONFIG_DIGEST_MISMATCH",
                "BM25 config does not match descriptor digest",
            ));
        }
        let analyzer = self.analyzers.analyzer(&analyzer_id(&config)?)?;
        Ok((config, analyzer))
    }
}

impl IndexProvider for Bm25IndexProvider {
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

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        let (config, _, digest) = parse_config(config)?;
        self.analyzers.analyzer(&analyzer_id(&config)?)?;
        Ok(digest)
    }

    fn build_planning_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        _deltas: &[IndexDelta],
    ) -> Result<Option<IndexMemoryEstimate>> {
        let (_, analyzer) = self.validated(descriptor, normalized_config)?;
        build_memory::planning(analyzer.as_ref())
    }

    fn build_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        deltas: &[IndexDelta],
    ) -> Result<IndexMemoryEstimate> {
        let (_, analyzer) = self.validated(descriptor, normalized_config)?;
        memory::build(analyzer.as_ref(), deltas)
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
            documents: BTreeMap::new(),
            watermark: CommitSeq(0),
        }))
    }

    fn open(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let (config, analyzer) = self.validated(&descriptor, normalized_config)?;
        let seed = &artifact.manifest.body.seed;
        if seed.key.index_id != descriptor.id
            || seed.key.generation != descriptor.generation
            || seed.provider != descriptor.provider
            || seed.format != descriptor.format
            || seed.config_digest != descriptor.config_digest
            || seed.descriptor_digest != descriptor_digest(&descriptor)?
        {
            return Err(StableError::new(
                "ARTIFACT_DESCRIPTOR_MISMATCH",
                "BM25 artifact is not bound to the requested descriptor",
            ));
        }
        let expected_files = BTreeSet::from([
            META_FILE.to_owned(),
            DOCUMENT_FILE.to_owned(),
            POSTING_FILE.to_owned(),
        ]);
        if artifact.files.keys().cloned().collect::<BTreeSet<_>>() != expected_files {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "BM25 artifact file set is invalid",
            ));
        }
        let metadata: ArtifactMetadata = serde_json::from_slice(
            artifact
                .files
                .get(META_FILE)
                .ok_or_else(|| StableError::new("INDEX_CORRUPT", "BM25 metadata is missing"))?,
        )
        .map_err(|value| StableError::new("INDEX_CORRUPT", value.to_string()))?;
        if metadata.format != descriptor.format
            || metadata.analyzer_id != analyzer.analyzer_id()
            || metadata.analyzer_version != analyzer.version()
            || metadata.analyzer_config_digest != analyzer.config_digest()
            || metadata.k1 != config.k1
            || metadata.b != config.b
        {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "BM25 artifact metadata mismatch",
            ));
        }
        let base = Arc::new(decode(
            artifact.files.get(DOCUMENT_FILE).ok_or_else(|| {
                StableError::new("INDEX_CORRUPT", "BM25 document table is missing")
            })?,
            artifact
                .files
                .get(POSTING_FILE)
                .ok_or_else(|| StableError::new("INDEX_CORRUPT", "BM25 postings are missing"))?,
        )?);
        if metadata.document_count != base.documents.len() as u64
            || metadata.posting_term_count != base.postings.len() as u64
        {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "BM25 artifact counts do not match metadata",
            ));
        }
        let watermark = seed.watermark;
        if watermark.base_seq != watermark.delta_seq {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "BM25 artifact must contain a closed base watermark",
            ));
        }
        let overlay = OverlayData {
            changes: BTreeMap::new(),
            watermark: watermark.delta_seq,
        };
        let base_resident_bytes = memory::base_resident(&base)?;
        let resident_bytes =
            memory::resident_from_parts(base_resident_bytes, memory::overlay_bytes(&overlay)?)?;
        let index = Bm25Index {
            descriptor,
            analyzer,
            config,
            base,
            base_resident_bytes,
            base_watermark: watermark,
            overlay: RwLock::new(overlay),
            artifact_bytes: artifact.manifest.body.total_bytes,
            resident_bytes: AtomicU64::new(resident_bytes),
        };
        index.verify()?;
        Ok(Box::new(index))
    }

    fn open_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        artifact: &ArtifactSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        self.validated(descriptor, normalized_config)?;
        memory::open(artifact)
    }
}

fn live_document_statistics(
    base: &BaseData,
    overlay: &OverlayData,
    tenant: &str,
) -> Result<(u64, u64)> {
    let (mut count, mut total_length) = base
        .tenant_statistics
        .get(tenant)
        .copied()
        .unwrap_or_default();
    for (key, document) in &overlay.changes {
        if key.tenant == tenant {
            if let Some(previous) = base.documents.get(key) {
                count = count.checked_sub(1).ok_or_else(statistics_corrupt)?;
                total_length = total_length
                    .checked_sub(u64::from(previous.length))
                    .ok_or_else(statistics_corrupt)?;
            }
            if let Some(document) = document {
                count = count.checked_add(1).ok_or_else(statistics_corrupt)?;
                total_length = total_length
                    .checked_add(u64::from(document.length))
                    .ok_or_else(statistics_corrupt)?;
            }
        }
    }
    Ok((count, total_length))
}

fn live_document_length(
    base: &BaseData,
    overlay: &OverlayData,
    tenant: &str,
    id: &str,
) -> Option<u32> {
    let key = DocumentKey {
        tenant: tenant.to_owned(),
        id: id.to_owned(),
    };
    match overlay.changes.get(&key) {
        Some(Some(document)) => Some(document.length),
        Some(None) => None,
        None => base.documents.get(&key).map(|document| document.length),
    }
}

fn statistics_corrupt() -> StableError {
    StableError::new(
        "INDEX_CORRUPT",
        "BM25 tenant statistics overflow or underflow",
    )
}

fn live_document_count(base: &BaseData, overlay: &OverlayData) -> usize {
    let mut count = base.documents.len();
    for (key, document) in &overlay.changes {
        if base.documents.contains_key(key) {
            count = count.saturating_sub(1);
        }
        if document.is_some() {
            count = count.saturating_add(1);
        }
    }
    count
}

fn live_postings(
    base: &BaseData,
    overlay: &OverlayData,
    tenant: &str,
    term: &str,
) -> BTreeMap<DocumentKey, Vec<u32>> {
    let mut values = BTreeMap::new();
    if let Some(postings) = base.postings.get(&(tenant.to_owned(), term.to_owned())) {
        for Posting {
            document_id,
            positions,
        } in postings
        {
            let key = DocumentKey {
                tenant: tenant.to_owned(),
                id: document_id.clone(),
            };
            if !overlay.changes.contains_key(&key) {
                values.insert(key, positions.clone());
            }
        }
    }
    for (key, document) in &overlay.changes {
        if key.tenant == tenant
            && let Some(positions) = document
                .as_ref()
                .and_then(|document| document.terms.get(term))
        {
            values.insert(key.clone(), positions.clone());
        }
    }
    values
}

fn resource_id(value: &str) -> Result<ResourceId> {
    ResourceId::parse(value.to_owned())
        .map_err(|_| StableError::new("INDEX_CORRUPT", "BM25 resource ID is invalid"))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_analyzer_unicode::UnicodeAnalyzer;
    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_index_api::{
        AnalyzerLimits, ArtifactKey, ArtifactManifestSeed, ArtifactStore, IndexBuildOutput,
    };
    use cognivium_index_artifact_local::LocalArtifactStore;
    use cognivium_types::{Domain, IndexId, TenantId};

    use super::*;

    fn setup(config: &[u8]) -> (Bm25IndexProvider, IndexDescriptor, Vec<u8>) {
        let analyzers = Arc::new(AnalyzerRegistry::default());
        analyzers
            .register(Arc::new(
                UnicodeAnalyzer::standard(ProviderId::parse("builtin.analyzer.unicode").unwrap())
                    .unwrap(),
            ))
            .unwrap();
        let provider =
            Bm25IndexProvider::new(ProviderId::parse("builtin.bm25").unwrap(), analyzers);
        let normalized = provider.normalize_config(config).unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claims.fulltext").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Claim,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: provider.validate(&normalized).unwrap(),
        };
        (provider, descriptor, normalized)
    }

    fn delta(seq: u64, tenant: &str, id: &str, text: &str) -> IndexDelta {
        IndexDelta {
            commit_seq: CommitSeq(seq),
            tenant: TenantId::parse(tenant).unwrap(),
            resource_id: ResourceId::parse(id).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: Some(text.into()),
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        }
    }

    fn build(
        provider: &Bm25IndexProvider,
        descriptor: IndexDescriptor,
        config: &[u8],
        deltas: &[IndexDelta],
    ) -> IndexBuildOutput {
        let mut builder = provider.create(descriptor, config).unwrap();
        builder.ingest(deltas).unwrap();
        builder.finish().unwrap()
    }

    #[test]
    fn diverse_text_build_ownership_covers_retained_and_encoded_buffers() {
        for count in [0, 1, 4, 32, 288, 1024] {
            let diverse: String = (0..count)
                .map(|i| char::from_u32(0x4e00 + i).unwrap())
                .collect();
            let (provider, descriptor, config) = setup(b"{}");
            let deltas = vec![
                delta(1, &"t".repeat(128), &"a".repeat(128), &diverse),
                delta(2, "tenant-b", "second", &"公开样本".repeat(72)),
                delta(3, "tenant-b", "third", &diverse),
            ];
            let plan = provider
                .build_memory(&descriptor, &config, &deltas)
                .unwrap();
            let output = build(&provider, descriptor, &config, &deltas);
            let actual = output.index.resident_memory_bytes().unwrap();
            let artifacts = cognivium_index_api::memory::artifact_file_map_memory_bytes(
                output
                    .artifact_files
                    .iter()
                    .map(|(k, v)| (k.len(), v.capacity())),
            )
            .unwrap();
            assert!(
                actual <= plan.retained_bytes,
                "{count}: {actual} > {}",
                plan.retained_bytes
            );
            assert!(actual + artifacts <= plan.peak_bytes);
            output.index.verify().unwrap();
        }
    }

    #[test]
    fn older_analyzer_memory_contract_still_covers_distinct_postings() {
        #[derive(Debug)]
        struct Legacy(UnicodeAnalyzer);
        impl Analyzer for Legacy {
            fn analyzer_id(&self) -> ProviderId {
                self.0.analyzer_id()
            }
            fn version(&self) -> FormatVersion {
                self.0.version()
            }
            fn config_digest(&self) -> Digest {
                self.0.config_digest()
            }
            fn analyze(&self, text: &str) -> Result<Vec<cognivium_index_api::AnalyzedToken>> {
                self.0.analyze(text)
            }
            fn analyze_memory(&self, text: &str) -> Result<IndexMemoryEstimate> {
                self.0.analyze_memory(text)
            }
        }
        let (mut provider, descriptor, config) = setup(b"{}");
        let registry = Arc::new(AnalyzerRegistry::default());
        registry
            .register(Arc::new(Legacy(
                UnicodeAnalyzer::standard(ProviderId::parse("builtin.analyzer.unicode").unwrap())
                    .unwrap(),
            )))
            .unwrap();
        provider.analyzers = registry;
        assert!(
            provider
                .build_planning_memory(&descriptor, &config, &[])
                .unwrap()
                .is_none()
        );
        let text: String = (0..288)
            .map(|i| char::from_u32(0x4e00 + i).unwrap())
            .collect();
        let values = [delta(1, "tenant-a", "doc", &text)];
        let plan = provider
            .build_memory(&descriptor, &config, &values)
            .unwrap();
        let output = build(&provider, descriptor, &config, &values);
        assert!(output.index.resident_memory_bytes().unwrap() <= plan.retained_bytes);
    }

    fn budget() -> ResourceBudget {
        ResourceBudget::new(
            1_000,
            16 * 1024 * 1024,
            Deadline::after(Duration::from_secs(1)),
        )
    }

    fn search(
        index: &dyn Index,
        tenant: &str,
        terms: &[&str],
        mode: FullTextMode,
        snapshot: u64,
    ) -> CandidateSet {
        index
            .search(
                &IndexQuery::FullText {
                    tenant: TenantId::parse(tenant).unwrap(),
                    terms: terms.iter().map(|term| (*term).into()).collect(),
                    mode,
                    limit: 100,
                    snapshot: CommitSeq(snapshot),
                },
                &mut budget(),
            )
            .unwrap()
    }

    fn fixture() -> Vec<IndexDelta> {
        vec![
            delta(1, "tenant-a", "doc-1", "rust database database"),
            delta(1, "tenant-a", "doc-2", "rust agent"),
            delta(1, "tenant-a", "doc-3", "knowledge database"),
            delta(1, "tenant-a", "doc-4", "知识数据库"),
            delta(1, "tenant-b", "doc-5", "rust database"),
        ]
    }

    fn exact_ids(
        analyzer: &dyn Analyzer,
        documents: &[IndexDelta],
        tenant: &str,
        terms: &[&str],
        mode: FullTextMode,
    ) -> BTreeSet<String> {
        documents
            .iter()
            .filter(|delta| delta.tenant.as_str() == tenant)
            .filter_map(|delta| {
                let document = index_document(
                    analyzer,
                    delta.text.as_deref().unwrap_or_default(),
                    delta.commit_seq,
                    1_000_000,
                )
                .unwrap();
                let matches = match mode {
                    FullTextMode::Any => {
                        terms.iter().any(|term| document.terms.contains_key(*term))
                    }
                    FullTextMode::All => {
                        terms.iter().all(|term| document.terms.contains_key(*term))
                    }
                    FullTextMode::Phrase => document.terms.get(terms[0]).is_some_and(|starts| {
                        starts.iter().any(|start| {
                            terms.iter().enumerate().skip(1).all(|(offset, term)| {
                                u32::try_from(offset)
                                    .ok()
                                    .and_then(|offset| start.checked_add(offset))
                                    .is_some_and(|position| {
                                        document.terms.get(*term).is_some_and(|positions| {
                                            positions.binary_search(&position).is_ok()
                                        })
                                    })
                            })
                        })
                    }),
                };
                matches.then(|| delta.resource_id.as_str().to_owned())
            })
            .collect()
    }

    #[test]
    fn bm25_any_all_phrase_chinese_tenant_and_stable_ranking() {
        let (provider, descriptor, config) = setup(b"{}");
        let output = build(&provider, descriptor, &config, &fixture());
        let database = search(
            output.index.as_ref(),
            "tenant-a",
            &["database"],
            FullTextMode::Any,
            1,
        );
        assert_eq!(
            database
                .scores
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            vec!["doc-1", "doc-3"]
        );
        assert!(database.scores[0].score > database.scores[1].score);
        let all = search(
            output.index.as_ref(),
            "tenant-a",
            &["rust", "database"],
            FullTextMode::All,
            1,
        );
        assert_eq!(all.ids.len(), 1);
        assert!(all.ids.contains(&ResourceId::parse("doc-1").unwrap()));
        let phrase = search(
            output.index.as_ref(),
            "tenant-a",
            &["rust", "database"],
            FullTextMode::Phrase,
            1,
        );
        assert_eq!(phrase.ids, all.ids);
        let chinese = search(
            output.index.as_ref(),
            "tenant-a",
            &["知", "识", "数", "据"],
            FullTextMode::Phrase,
            1,
        );
        assert!(chinese.ids.contains(&ResourceId::parse("doc-4").unwrap()));
        let other_tenant = search(
            output.index.as_ref(),
            "tenant-b",
            &["database"],
            FullTextMode::Any,
            1,
        );
        assert_eq!(other_tenant.ids.len(), 1);
        assert!(
            other_tenant
                .ids
                .contains(&ResourceId::parse("doc-5").unwrap())
        );
    }

    #[test]
    fn candidate_sets_match_exact_scan_oracle_and_formula_vector() {
        let (provider, descriptor, config) = setup(b"{}");
        let documents = fixture();
        let output = build(&provider, descriptor, &config, &documents);
        let analyzer = provider
            .analyzers
            .analyzer(&ProviderId::parse("builtin.analyzer.unicode").unwrap())
            .unwrap();
        for (terms, mode) in [
            (vec!["rust", "database"], FullTextMode::Any),
            (vec!["rust", "database"], FullTextMode::All),
            (vec!["rust", "database"], FullTextMode::Phrase),
            (vec!["知", "识", "数", "据"], FullTextMode::Phrase),
        ] {
            let actual = search(output.index.as_ref(), "tenant-a", &terms, mode, 1)
                .ids
                .iter()
                .map(|id| id.as_str().to_owned())
                .collect::<BTreeSet<_>>();
            assert_eq!(
                actual,
                exact_ids(analyzer.as_ref(), &documents, "tenant-a", &terms, mode)
            );
        }

        let single = build(
            &provider,
            output.index.descriptor().clone(),
            &config,
            &[delta(1, "tenant-a", "only", "alpha")],
        );
        let score = search(
            single.index.as_ref(),
            "tenant-a",
            &["alpha"],
            FullTextMode::Any,
            1,
        )
        .scores[0]
            .score;
        let expected = (1.0_f32 + 0.5 / 1.5).ln();
        assert!((score - expected).abs() < 0.000_001);
    }

    #[test]
    fn delta_overlay_updates_deletes_is_transactional_and_rejects_history() {
        let config = br#"{"max_overlay_documents":1}"#;
        let (provider, descriptor, config) = setup(config);
        let output = build(
            &provider,
            descriptor,
            &config,
            &[delta(1, "tenant-a", "doc-1", "old database")],
        );
        let replacement = delta(2, "tenant-a", "doc-1", "replacement agent");
        let apply_plan = output
            .index
            .apply_memory(std::slice::from_ref(&replacement))
            .unwrap();
        output.index.apply(&[replacement]).unwrap();
        assert!(output.index.resident_memory_bytes().unwrap() <= apply_plan.retained_bytes);
        assert!(
            search(
                output.index.as_ref(),
                "tenant-a",
                &["database"],
                FullTextMode::Any,
                2
            )
            .ids
            .is_empty()
        );
        assert_eq!(
            output
                .index
                .apply(&[delta(3, "tenant-a", "doc-2", "database")])
                .unwrap_err()
                .code,
            "INDEX_DELTA_LIMIT"
        );
        assert_eq!(output.index.watermark().delta_seq, CommitSeq(2));
        let historical_error = output
            .index
            .search(
                &IndexQuery::FullText {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    terms: vec!["agent".into()],
                    mode: FullTextMode::Any,
                    limit: 10,
                    snapshot: CommitSeq(1),
                },
                &mut budget(),
            )
            .unwrap_err();
        assert_eq!(historical_error.code, "UNSUPPORTED_SNAPSHOT");

        let mut delete = delta(3, "tenant-a", "doc-1", "");
        delete.operation = DeltaOperation::Delete;
        output.index.apply(&[delete]).unwrap();
        assert!(
            search(
                output.index.as_ref(),
                "tenant-a",
                &["agent"],
                FullTextMode::Any,
                3
            )
            .ids
            .is_empty()
        );
    }

    #[test]
    fn artifact_round_trip_is_deterministic_and_query_equivalent() {
        let (provider, descriptor, config) = setup(b"{}");
        let values = fixture();
        let build_plan = provider
            .build_memory(&descriptor, &config, &values)
            .unwrap();
        let output = build(&provider, descriptor.clone(), &config, &values);
        let golden_files = [
            (
                DOCUMENT_FILE,
                181,
                "f7ae34583fcc5663e071006a6f6119007023d84ea114bffaa48cb1d8de23dadb",
            ),
            (
                META_FILE,
                298,
                "4d35b484f414570aa783d20f123746ca4973fc090632da74789d8c4162775d0e",
            ),
            (
                POSTING_FILE,
                746,
                "127986aed6ffee06226f40a36e8e30cdc219529b8366eb7f819f8db797d92345",
            ),
        ];
        for (name, expected_length, expected_digest) in golden_files {
            let bytes = output.artifact_files.get(name).unwrap();
            assert_eq!(bytes.len(), expected_length);
            assert_eq!(Digest::blake3(bytes).value, expected_digest);
        }
        let output_ownership = cognivium_index_api::memory::checked_add(
            output.index.resident_memory_bytes().unwrap(),
            cognivium_index_api::memory::artifact_file_map_memory_bytes(
                output
                    .artifact_files
                    .iter()
                    .map(|(name, bytes)| (name.len(), bytes.capacity())),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(output.index.resident_memory_bytes().unwrap() <= build_plan.retained_bytes);
        assert!(output_ownership <= build_plan.peak_bytes);
        let original = search(
            output.index.as_ref(),
            "tenant-a",
            &["rust", "database"],
            FullTextMode::Any,
            1,
        );
        let watermark = output.index.watermark();
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = store
            .publish(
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
                output.artifact_files.clone(),
            )
            .unwrap();
        let artifact = store
            .open(&manifest.body.seed.key, &manifest.manifest_digest)
            .unwrap();
        let open_plan = provider
            .open_memory(&descriptor, &config, &artifact)
            .unwrap();
        let reopened = provider
            .open(descriptor.clone(), &config, artifact)
            .unwrap();
        assert!(reopened.resident_memory_bytes().unwrap() <= open_plan.retained_bytes);
        let recovered = search(
            reopened.as_ref(),
            "tenant-a",
            &["rust", "database"],
            FullTextMode::Any,
            1,
        );
        assert_eq!(original.scores, recovered.scores);
        reopened.verify().unwrap();

        let reversed = values.into_iter().rev().collect::<Vec<_>>();
        let second = build(&provider, descriptor, &config, &reversed);
        assert_eq!(output.artifact_files, second.artifact_files);
    }

    #[test]
    fn provider_rejects_structurally_corrupt_but_manifest_valid_artifact() {
        let (provider, descriptor, config) = setup(b"{}");
        let mut output = build(&provider, descriptor.clone(), &config, &fixture());
        output.artifact_files.get_mut(DOCUMENT_FILE).unwrap()[0] ^= 0xff;
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = store
            .publish(
                ArtifactManifestSeed {
                    format: descriptor.format,
                    key: ArtifactKey {
                        index_id: descriptor.id.clone(),
                        generation: descriptor.generation,
                    },
                    provider: descriptor.provider.clone(),
                    descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                    config_digest: descriptor.config_digest.clone(),
                    watermark: output.index.watermark(),
                },
                output.artifact_files,
            )
            .unwrap();
        let artifact = store
            .open(&manifest.body.seed.key, &manifest.manifest_digest)
            .unwrap();
        assert_eq!(
            provider
                .open(descriptor, &config, artifact)
                .unwrap_err()
                .code,
            "INDEX_CORRUPT"
        );
    }

    #[test]
    fn config_and_analyzer_limits_fail_closed() {
        let analyzers = Arc::new(AnalyzerRegistry::default());
        analyzers
            .register(Arc::new(
                UnicodeAnalyzer::new(
                    ProviderId::parse("builtin.analyzer.unicode").unwrap(),
                    AnalyzerLimits {
                        max_input_bytes: 4,
                        max_tokens: 100,
                        max_term_bytes: 100,
                    },
                )
                .unwrap(),
            ))
            .unwrap();
        let provider =
            Bm25IndexProvider::new(ProviderId::parse("builtin.bm25").unwrap(), analyzers);
        assert!(provider.validate(br#"{"k1":0}"#).is_err());
        let config = provider.normalize_config(b"{}").unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claims.fulltext").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Claim,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: provider.validate(&config).unwrap(),
        };
        let mut builder = provider.create(descriptor, &config).unwrap();
        assert_eq!(
            builder
                .ingest(&[delta(1, "tenant-a", "doc-1", "too long")])
                .unwrap_err()
                .code,
            "ANALYZER_INPUT_LIMIT"
        );
    }
}
