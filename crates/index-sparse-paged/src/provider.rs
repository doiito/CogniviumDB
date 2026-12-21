use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;
use std::time::Duration;

use crate::query::prepared::Table;
use cognivium_common::{Deadline, Digest, ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add};
use cognivium_index_api::sparse::{PreparedSparse, SparseRankMode, SparseRankStats};
use cognivium_index_api::sparse::{
    SparseDocument, SparseDocumentKey, SparseIndexQuery, SparseMutation,
};
use cognivium_index_api::{
    ArtifactByteSource, ArtifactFile, ArtifactOpenMode, ArtifactRangeFile, ArtifactRangeSnapshot,
    CapabilitySet, ConsistencyCapability, ExternalBuildPlan, ExternalBuildSourceShape,
    ExternalIndexBuilder, Index, IndexBuildMode, IndexBuildOutput, IndexBuilder, IndexDelta,
    IndexDescriptor, IndexIntegrityDepth, IndexProvider, IndexQuery, IndexScrubReport,
    IndexStatistics, IndexVerificationReport, IndexWatermark, MutableIndex, QueryCapability,
    descriptor_digest, scrub_range_artifact,
};
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ScoredId,
};

use crate::config::parse_config;
use crate::{
    BufferedSparseArtifact, PagedSparseBase, PagedSparseConfig, PagedSparseIndex,
    PagedSparseQueryMemory, SPARSE_DOCUMENTS_FILE, SPARSE_META_FILE, SPARSE_POSTINGS_FILE,
    SPARSE_TERMS_FILE, SparseArtifactSources, build_buffered_sparse_artifact,
};

const ADAPTER_RESIDENT_BYTES: u64 = 1_024;

#[derive(Debug, Clone)]
pub struct PagedSparseResources {
    pub query_memory: PagedSparseQueryMemory,
}

impl PagedSparseResources {
    pub fn new(query_memory: SharedMemoryBudget) -> Self {
        Self {
            query_memory: PagedSparseQueryMemory::new(query_memory),
        }
    }

    pub fn isolated(query_memory_bytes: usize) -> Self {
        Self {
            query_memory: PagedSparseQueryMemory::isolated(query_memory_bytes),
        }
    }
}

#[derive(Debug)]
pub struct PagedSparseIndexProvider {
    id: ProviderId,
    resources: PagedSparseResources,
}

impl PagedSparseIndexProvider {
    pub fn new(id: ProviderId, resources: PagedSparseResources) -> Self {
        Self { id, resources }
    }

    pub fn normalize_config(&self, config: &[u8]) -> Result<Vec<u8>> {
        parse_config(config).map(|(_, canonical, _)| canonical)
    }

    fn validated(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<PagedSparseConfig> {
        if descriptor.provider != self.id {
            return Err(StableError::new(
                "PROVIDER_MISMATCH",
                "descriptor provider does not match paged sparse provider",
            ));
        }
        if descriptor.format != crate::PAGED_SPARSE_FORMAT {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "paged sparse index format is unsupported",
            ));
        }
        if descriptor.capabilities != sparse_capabilities() {
            return Err(StableError::new(
                "CAPABILITY_MISMATCH",
                "descriptor capabilities do not match paged sparse provider",
            ));
        }
        let (config, _, digest) = parse_config(normalized_config)?;
        if digest != descriptor.config_digest {
            return Err(StableError::new(
                "CONFIG_DIGEST_MISMATCH",
                "paged sparse config does not match descriptor digest",
            ));
        }
        Ok(config)
    }
}

impl IndexProvider for PagedSparseIndexProvider {
    fn preferred_format(&self) -> cognivium_index_api::FormatVersion {
        crate::PAGED_SPARSE_FORMAT
    }

    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        sparse_capabilities()
    }

    fn artifact_open_mode(&self) -> ArtifactOpenMode {
        ArtifactOpenMode::VerifiedRange
    }

    fn build_mode(&self) -> IndexBuildMode {
        IndexBuildMode::External
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        parse_config(config).map(|(_, _, digest)| digest)
    }

    fn build_sparse_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        documents: &[SparseDocument],
    ) -> Result<IndexMemoryEstimate> {
        let config = self.validated(descriptor, normalized_config)?;
        crate::memory::build(&config, documents)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        let config = self.validated(&descriptor, normalized_config)?;
        Ok(Box::new(SparseBuilder {
            descriptor,
            config,
            resources: self.resources.clone(),
            documents: BTreeMap::new(),
            total_entries: 0,
            watermark: CommitSeq(0),
        }))
    }

    fn external_build_plan(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildPlan> {
        let config = self.validated(descriptor, normalized_config)?;
        let spec = crate::external::run::RunSpec {
            snapshot: source.snapshot,
            config_digest: *blake3::hash(normalized_config).as_bytes(),
            maximum_tenant_bytes: config.build.documents.maximum_tenant_bytes,
            maximum_resource_id_bytes: config.build.documents.maximum_resource_id_bytes,
        };
        crate::external::plan_external(&config, source, spec)
    }

    fn create_external(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        plan: ExternalBuildPlan,
    ) -> Result<Box<dyn ExternalIndexBuilder>> {
        let config = self.validated(&descriptor, normalized_config)?;
        Ok(Box::new(crate::external::SparseExternalBuilder::new(
            descriptor,
            config,
            plan,
            normalized_config,
        )?))
    }

    fn open_range_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        artifact: &ArtifactRangeSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        let config = self.validated(descriptor, normalized_config)?;
        validate_artifact_binding(descriptor, artifact)?;
        validate_file_set(artifact)?;
        let estimate = crate::memory::open(&config)?;
        let cache = sources_from_snapshot(artifact)?.reuse_bytes(config.query);
        IndexMemoryEstimate::new(
            checked_add(estimate.peak_bytes, cache)?,
            checked_add(estimate.retained_bytes, cache)?,
        )
    }

    fn open_range(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactRangeSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let config = self.validated(&descriptor, normalized_config)?;
        validate_artifact_binding(&descriptor, &artifact)?;
        validate_file_set(&artifact)?;
        let watermark = artifact.manifest.body.seed.watermark;
        let sources = sources_from_snapshot(&artifact)?;
        let base = open_base(
            &config,
            &descriptor.config_digest,
            watermark.base_seq,
            sources,
            self.resources.query_memory.clone(),
        )?;
        let index =
            PagedSparseIndex::open(Arc::new(base), config.delta, local_overlay_pool(&config)?)?;
        let output = SparseProviderIndex {
            descriptor,
            config,
            base_watermark: watermark,
            artifact_bytes: artifact.manifest.body.total_bytes,
            owned_source_bytes: 0,
            index,
            artifact: Some(Box::new(artifact)),
            query_memory: self.resources.query_memory.clone(),
        };
        output.verify()?;
        Ok(Box::new(output))
    }
}

#[derive(Debug)]
struct SparseBuilder {
    descriptor: IndexDescriptor,
    config: PagedSparseConfig,
    resources: PagedSparseResources,
    documents: BTreeMap<SparseDocumentKey, SparseDocument>,
    total_entries: u64,
    watermark: CommitSeq,
}

impl IndexBuilder for SparseBuilder {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()> {
        if deltas.is_empty() {
            Ok(())
        } else {
            Err(unsupported("paged sparse builder requires typed documents"))
        }
    }

    fn ingest_sparse(&mut self, documents: &[SparseDocument]) -> Result<()> {
        crate::memory::build(&self.config, documents)?;
        if self.documents.len().saturating_add(documents.len())
            > self.config.build.documents.maximum_entries as usize
        {
            return Err(contract("paged sparse builder exceeds its document limit"));
        }
        let added_entries = documents.iter().try_fold(0_u64, |total, document| {
            total
                .checked_add(document.embedding.entries.len() as u64)
                .ok_or_else(|| contract("paged sparse builder entry count overflows"))
        })?;
        let next_entries = self
            .total_entries
            .checked_add(added_entries)
            .ok_or_else(|| contract("paged sparse builder entry count overflows"))?;
        if next_entries > self.config.build.documents.maximum_total_sparse_entries
            || next_entries > self.config.build.postings.maximum_total_postings
        {
            return Err(contract("paged sparse builder exceeds its entry limit"));
        }
        let mut batch_keys = BTreeSet::new();
        for document in documents {
            if self.documents.contains_key(&document.key) || !batch_keys.insert(&document.key) {
                return Err(contract(
                    "paged sparse builder received a duplicate document",
                ));
            }
        }
        for document in documents {
            self.watermark = self.watermark.max(document.source_commit);
            self.documents
                .insert(document.key.clone(), document.clone());
        }
        self.total_entries = next_entries;
        Ok(())
    }

    fn set_sparse_watermark(&mut self, watermark: CommitSeq) -> Result<()> {
        if watermark < self.watermark {
            return Err(contract(
                "paged sparse snapshot watermark precedes a document source commit",
            ));
        }
        self.watermark = watermark;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
        let documents: Vec<_> = self.documents.into_values().collect();
        let artifact = build_buffered_sparse_artifact(
            &self.config.model,
            self.descriptor.config_digest.clone(),
            self.watermark,
            &documents,
            self.config.build,
        )?;
        let owned_source_bytes = artifact_bytes(&artifact)?;
        let sources = sources_from_buffered(&artifact);
        let base = open_base(
            &self.config,
            &self.descriptor.config_digest,
            self.watermark,
            sources,
            self.resources.query_memory.clone(),
        )?;
        let index = PagedSparseIndex::open(
            Arc::new(base),
            self.config.delta,
            local_overlay_pool(&self.config)?,
        )?;
        let provider_index = SparseProviderIndex {
            descriptor: self.descriptor,
            config: self.config,
            base_watermark: IndexWatermark {
                base_seq: self.watermark,
                delta_seq: self.watermark,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
            artifact_bytes: owned_source_bytes,
            owned_source_bytes,
            index,
            artifact: None,
            query_memory: self.resources.query_memory,
        };
        provider_index.verify()?;
        let checked_entries = documents.len() as u64;
        Ok(IndexBuildOutput {
            index: Box::new(provider_index),
            artifact_files: buffered_files(artifact),
            artifact_producer: None,
            verification: IndexVerificationReport {
                checked_files: 4,
                checked_entries,
                exact_samples: u32::try_from(checked_entries).unwrap_or(u32::MAX),
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
        })
    }
}

#[derive(Debug)]
struct SparseProviderIndex {
    descriptor: IndexDescriptor,
    config: PagedSparseConfig,
    base_watermark: IndexWatermark,
    artifact_bytes: u64,
    owned_source_bytes: u64,
    index: PagedSparseIndex,
    artifact: Option<Box<ArtifactRangeSnapshot>>,
    query_memory: PagedSparseQueryMemory,
}

impl SparseProviderIndex {
    fn complete_watermark(&self) -> IndexWatermark {
        IndexWatermark {
            delta_seq: self.index.published_watermark(),
            ..self.base_watermark
        }
    }

    fn owned_memory_bytes(&self) -> Result<u64> {
        checked_add(
            self.index.resident_memory_bytes()?,
            self.adapter_memory_bytes()?,
        )
    }

    fn adapter_memory_bytes(&self) -> Result<u64> {
        checked_add(
            self.owned_source_bytes,
            checked_add(
                ADAPTER_RESIDENT_BYTES,
                self.config.model.cloned_memory_bytes()?,
            )?,
        )
    }
}

impl SparseProviderIndex {
    fn scored_candidates(
        &self,
        query: &SparseIndexQuery,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        let hits = self.index.search_with_eligibility(
            &query.tenant,
            &query.embedding,
            query.limit as usize,
            query.snapshot,
            eligibility,
            budget,
        )?;
        self.candidates(query, hits)
    }

    fn candidates(
        &self,
        query: &SparseIndexQuery,
        hits: Vec<cognivium_index_sparse_core::SparseSearchHit>,
    ) -> Result<CandidateSet> {
        let mut ids = IdSet::default();
        let scores = hits
            .into_iter()
            .map(|hit| {
                ids.insert(hit.resource_id.clone());
                ScoredId {
                    id: hit.resource_id,
                    score: hit.score,
                }
            })
            .collect();
        let result = CandidateSet {
            domain: self.descriptor.domain,
            snapshot: query.snapshot,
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
}

#[derive(Debug)]
struct Projection<'a> {
    index: &'a SparseProviderIndex,
    table: Table,
}

impl PreparedSparse for Projection<'_> {
    fn retained_bytes(&self) -> usize {
        self.table.bytes()
    }
    fn search(
        &self,
        query: &SparseIndexQuery,
        mode: SparseRankMode,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        budget: &mut ResourceBudget,
    ) -> Result<(CandidateSet, SparseRankStats)> {
        let check = || {
            if self.index.index.published_watermark() != query.snapshot {
                return Err(StableError::new(
                    "SPARSE_SNAPSHOT_UNAVAILABLE",
                    "prepared index watermark changed",
                ));
            }
            Ok(())
        };
        check()?;
        let (hits, stats) =
            self.table
                .search(self.index.index.base(), query, mode, eligibility, budget)?;
        let candidates = self.index.candidates(query, hits)?;
        check()?;
        budget.check_deadline()?;
        Ok((candidates, stats))
    }
}

impl Index for SparseProviderIndex {
    fn prepare_sparse<'a>(
        &'a self,
        query: &SparseIndexQuery,
        budget: &mut ResourceBudget,
    ) -> Result<Box<dyn PreparedSparse + 'a>> {
        let table = self.index.prepare_terms(query, budget)?;
        Ok(Box::new(Projection { index: self, table }))
    }

    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        self.complete_watermark()
    }

    fn search(&self, _query: &IndexQuery, _budget: &mut ResourceBudget) -> Result<CandidateSet> {
        Err(unsupported(
            "paged sparse provider requires a typed sparse query",
        ))
    }

    fn search_sparse(
        &self,
        query: &SparseIndexQuery,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        self.scored_candidates(query, None, budget)
    }

    fn search_sparse_filtered(
        &self,
        query: &SparseIndexQuery,
        eligibility: &mut dyn cognivium_index_api::CandidateEligibility,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        self.scored_candidates(query, Some(eligibility), budget)
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        let overlay = self.index.statistics()?;
        Ok(IndexStatistics {
            entries: overlay.effective_documents,
            bytes: self
                .artifact_bytes
                .saturating_add(self.owned_memory_bytes()?),
            watermark: self.complete_watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        self.config.validate()?;
        if self.descriptor.capabilities != sparse_capabilities()
            || self.descriptor.format != crate::PAGED_SPARSE_FORMAT
            || self.index.identity() != &self.config.model
            || self.index.base_watermark() != self.base_watermark.base_seq
            || self.base_watermark.base_seq > self.index.published_watermark()
        {
            return Err(corrupt("paged sparse provider invariants are invalid"));
        }
        self.index.verify()
    }

    fn scrub(&self, budget: &mut ResourceBudget) -> Result<IndexScrubReport> {
        budget.check_deadline()?;
        self.verify()?;
        let Some(artifact) = &self.artifact else {
            let statistics = self.statistics()?;
            return Ok(IndexScrubReport {
                depth: IndexIntegrityDepth::Structural,
                checked_files: 0,
                checked_entries: statistics.entries,
                checked_pages: 0,
                checked_bytes: 0,
            });
        };
        let report = {
            let _memory = self
                .query_memory
                .reserve(self.config.scrub_buffer_bytes as usize)?;
            scrub_range_artifact(artifact, budget, self.config.scrub_buffer_bytes as usize)?
        };
        let semantic = self.index.semantic_scrub(budget)?;
        Ok(IndexScrubReport {
            depth: IndexIntegrityDepth::FullArtifact,
            checked_files: report.checked_files,
            checked_entries: semantic.checked_entries,
            checked_pages: semantic.checked_pages,
            checked_bytes: report
                .checked_bytes
                .checked_add(semantic.checked_bytes)
                .ok_or_else(|| corrupt("paged sparse scrub byte count overflows"))?,
        })
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        self.owned_memory_bytes()
    }
}

impl MutableIndex for SparseProviderIndex {
    fn apply(&self, _deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        Err(unsupported(
            "paged sparse provider requires typed sparse mutations",
        ))
    }

    fn apply_sparse_memory(
        &self,
        commit_seq: CommitSeq,
        mutations: &[SparseMutation],
    ) -> Result<IndexMemoryEstimate> {
        let expected = self
            .index
            .published_watermark()
            .0
            .checked_add(1)
            .map(CommitSeq)
            .ok_or_else(|| contract("paged sparse watermark overflows"))?;
        if commit_seq != expected {
            return Err(contract("paged sparse commit is not contiguous"));
        }
        let estimate = crate::memory::apply(&self.index, mutations)?;
        let additional = self.adapter_memory_bytes()?;
        IndexMemoryEstimate::new(
            checked_add(estimate.peak_bytes, additional)?,
            checked_add(estimate.retained_bytes, additional)?,
        )
    }

    fn apply_sparse(
        &self,
        commit_seq: CommitSeq,
        mutations: &[SparseMutation],
        budget: &mut ResourceBudget,
    ) -> Result<IndexWatermark> {
        self.index.apply_batch(commit_seq, mutations, budget)?;
        Ok(self.complete_watermark())
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.complete_watermark())
    }
}

#[derive(Debug)]
struct OwnedBytesSource(Vec<u8>);

impl ArtifactByteSource for OwnedBytesSource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = usize::try_from(offset).map_err(|_| io::ErrorKind::InvalidInput)?;
        let end = start
            .checked_add(output.len())
            .ok_or(io::ErrorKind::InvalidInput)?;
        output.copy_from_slice(self.0.get(start..end).ok_or(io::ErrorKind::UnexpectedEof)?);
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "owned-memory"
    }
}

fn sparse_capabilities() -> CapabilitySet {
    CapabilitySet {
        queries: BTreeSet::from([QueryCapability::LearnedSparse]),
        consistency: ConsistencyCapability::DeltaAware,
        supports_pre_filter: false,
        supports_delete: true,
    }
}

fn validate_artifact_binding(
    descriptor: &IndexDescriptor,
    artifact: &ArtifactRangeSnapshot,
) -> Result<()> {
    let seed = &artifact.manifest.body.seed;
    if seed.key.index_id != descriptor.id
        || seed.key.generation != descriptor.generation
        || seed.provider != descriptor.provider
        || seed.format != descriptor.format
        || seed.config_digest != descriptor.config_digest
        || seed.descriptor_digest != descriptor_digest(descriptor)?
        || seed.watermark.base_seq != seed.watermark.delta_seq
    {
        return Err(StableError::new(
            "ARTIFACT_DESCRIPTOR_MISMATCH",
            "paged sparse artifact is not bound to the descriptor",
        ));
    }
    Ok(())
}

fn validate_file_set(artifact: &ArtifactRangeSnapshot) -> Result<()> {
    let expected = BTreeSet::from([
        SPARSE_META_FILE.to_owned(),
        SPARSE_TERMS_FILE.to_owned(),
        SPARSE_POSTINGS_FILE.to_owned(),
        SPARSE_DOCUMENTS_FILE.to_owned(),
    ]);
    let body = serde_json::to_vec(&artifact.manifest.body)
        .map_err(|error| corrupt(format!("artifact manifest is invalid: {error}")))?;
    if Digest::blake3(&body) != artifact.manifest.manifest_digest
        || artifact.files.keys().cloned().collect::<BTreeSet<_>>() != expected
        || artifact
            .manifest
            .body
            .files
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>()
            != expected
    {
        return Err(corrupt("paged sparse artifact file set is invalid"));
    }
    let total = artifact
        .manifest
        .body
        .files
        .values()
        .try_fold(0_u64, |sum, file| {
            sum.checked_add(file.bytes)
                .ok_or_else(|| corrupt("paged sparse manifest byte count overflows"))
        })?;
    if total != artifact.manifest.body.total_bytes
        || artifact
            .files
            .iter()
            .any(|(name, file)| artifact.manifest.body.files.get(name) != Some(&file.metadata))
    {
        return Err(corrupt("paged sparse artifact manifest binding is invalid"));
    }
    Ok(())
}

fn sources_from_snapshot(artifact: &ArtifactRangeSnapshot) -> Result<SparseArtifactSources> {
    Ok(SparseArtifactSources {
        meta: artifact_file(artifact, SPARSE_META_FILE)?,
        terms: artifact_file(artifact, SPARSE_TERMS_FILE)?,
        postings: artifact_file(artifact, SPARSE_POSTINGS_FILE)?,
        documents: artifact_file(artifact, SPARSE_DOCUMENTS_FILE)?,
    })
}

fn artifact_file(artifact: &ArtifactRangeSnapshot, name: &str) -> Result<ArtifactRangeFile> {
    artifact
        .files
        .get(name)
        .cloned()
        .ok_or_else(|| corrupt(format!("paged sparse artifact is missing {name}")))
}

fn sources_from_buffered(artifact: &BufferedSparseArtifact) -> SparseArtifactSources {
    SparseArtifactSources {
        meta: owned_file(&artifact.meta),
        terms: owned_file(&artifact.term_directory),
        postings: owned_file(&artifact.postings),
        documents: owned_file(&artifact.documents),
    }
}

fn owned_file(bytes: &[u8]) -> ArtifactRangeFile {
    ArtifactRangeFile::new(
        ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(bytes),
        },
        Arc::new(OwnedBytesSource(bytes.to_vec())),
    )
}

fn buffered_files(artifact: BufferedSparseArtifact) -> BTreeMap<String, Vec<u8>> {
    BTreeMap::from([
        (SPARSE_META_FILE.to_owned(), artifact.meta),
        (SPARSE_TERMS_FILE.to_owned(), artifact.term_directory),
        (SPARSE_POSTINGS_FILE.to_owned(), artifact.postings),
        (SPARSE_DOCUMENTS_FILE.to_owned(), artifact.documents),
    ])
}

fn artifact_bytes(artifact: &BufferedSparseArtifact) -> Result<u64> {
    [
        artifact.meta.len(),
        artifact.term_directory.len(),
        artifact.postings.len(),
        artifact.documents.len(),
    ]
    .into_iter()
    .try_fold(0_u64, |total, bytes| {
        total
            .checked_add(bytes as u64)
            .ok_or_else(|| contract("paged sparse artifact size overflows"))
    })
}

fn open_base(
    config: &PagedSparseConfig,
    config_digest: &Digest,
    watermark: CommitSeq,
    sources: SparseArtifactSources,
    query_memory: PagedSparseQueryMemory,
) -> Result<PagedSparseBase> {
    let mut budget = ResourceBudget::new(
        0,
        config.maximum_open_io_bytes,
        Deadline::after(Duration::from_millis(config.open_deadline_millis)),
    );
    PagedSparseBase::open(
        sources,
        &config.model,
        config_digest,
        watermark,
        config.query,
        query_memory,
        &mut budget,
    )
}

fn local_overlay_pool(config: &PagedSparseConfig) -> Result<SharedMemoryBudget> {
    let bytes = usize::try_from(config.overlay_pool_bytes)
        .map_err(|_| contract("paged sparse overlay pool exceeds this architecture"))?;
    Ok(SharedMemoryBudget::new(bytes))
}

fn unsupported(message: impl Into<String>) -> StableError {
    StableError::new("UNSUPPORTED_CAPABILITY", message)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("SPARSE_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_CORRUPT", message)
}
