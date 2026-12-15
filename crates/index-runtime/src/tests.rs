use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::sparse::{
    SparseDocument, SparseEmbedding, SparseIndexQuery, SparseInferenceUsage, SparseModelIdentity,
    SparseMutation, SparseOutputTransform,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactKey, ArtifactManifest,
    ArtifactManifestBody, ArtifactManifestSeed, ArtifactOpenMode, ArtifactQuarantineReceipt,
    ArtifactRangeFile, ArtifactRangeSnapshot, ArtifactSnapshot, ArtifactStore, ArtifactSweepReport,
    CapabilitySet, ConsistencyCapability, DeltaOperation, ExternalBuildPlan, ExternalBuildReceipt,
    ExternalBuildSourceShape, ExternalIndexBuildOutput, ExternalIndexBuilder,
    ExternalPublishedArtifacts, FormatVersion, Index, IndexBuildMode, IndexBuildOutput,
    IndexBuilder, IndexDelta, IndexDeltaSource, IndexDescriptor, IndexIntegrityDepth,
    IndexProvider, IndexQuery, IndexScrubReport, IndexStatistics, IndexVerificationReport,
    IndexWatermark, MutableIndex, descriptor_digest,
};
use cognivium_types::{
    CandidateSet, CommitSeq, Domain, FilterProvenance, Generation, IdSet, IndexId, ProviderId,
    ResourceId, TenantId,
};

use super::IndexMemoryRuntime;

#[derive(Debug)]
struct SpyIndex {
    descriptor: IndexDescriptor,
    resident: AtomicU64,
    watermark: AtomicU64,
    apply_calls: Arc<AtomicU64>,
    scrub_calls: Arc<AtomicU64>,
    apply_plan: IndexMemoryEstimate,
    apply_result_bytes: u64,
}

impl Index for SpyIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        watermark(self.watermark.load(Ordering::Relaxed))
    }

    fn search(&self, _query: &IndexQuery, _budget: &mut ResourceBudget) -> Result<CandidateSet> {
        Ok(CandidateSet {
            domain: Domain::Claim,
            snapshot: CommitSeq(self.watermark.load(Ordering::Relaxed)),
            ids: IdSet::default(),
            scores: Vec::new(),
            filter_provenance: FilterProvenance::default(),
            authoritative_acl_checked: false,
        })
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        Ok(IndexStatistics {
            entries: 0,
            bytes: self.resident.load(Ordering::Relaxed),
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        Ok(())
    }

    fn scrub(&self, budget: &mut ResourceBudget) -> Result<IndexScrubReport> {
        budget.consume_io(7)?;
        self.scrub_calls.fetch_add(1, Ordering::Relaxed);
        Ok(IndexScrubReport {
            depth: IndexIntegrityDepth::FullArtifact,
            checked_files: 2,
            checked_entries: 3,
            checked_pages: 5,
            checked_bytes: 7,
        })
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident.load(Ordering::Relaxed))
    }

    fn search_sparse(
        &self,
        query: &SparseIndexQuery,
        _budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        Ok(CandidateSet {
            domain: self.descriptor.domain,
            snapshot: query.snapshot,
            ids: IdSet::default(),
            scores: Vec::new(),
            filter_provenance: FilterProvenance::default(),
            authoritative_acl_checked: false,
        })
    }
}

impl MutableIndex for SpyIndex {
    fn apply_memory(&self, _deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        Ok(self.apply_plan)
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        self.apply_calls.fetch_add(1, Ordering::Relaxed);
        self.resident
            .store(self.apply_result_bytes, Ordering::Relaxed);
        if let Some(last) = deltas.last() {
            self.watermark.store(last.commit_seq.0, Ordering::Relaxed);
        }
        Ok(self.watermark())
    }

    fn apply_sparse_memory(
        &self,
        _commit_seq: CommitSeq,
        _mutations: &[SparseMutation],
    ) -> Result<IndexMemoryEstimate> {
        Ok(self.apply_plan)
    }

    fn apply_sparse(
        &self,
        commit_seq: CommitSeq,
        _mutations: &[SparseMutation],
        _budget: &mut ResourceBudget,
    ) -> Result<IndexWatermark> {
        self.apply_calls.fetch_add(1, Ordering::Relaxed);
        self.resident
            .store(self.apply_result_bytes, Ordering::Relaxed);
        self.watermark.store(commit_seq.0, Ordering::Relaxed);
        Ok(self.watermark())
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.watermark())
    }
}

#[derive(Debug)]
struct SpyBuilder {
    index: Option<SpyIndex>,
    artifacts: bool,
}

impl IndexBuilder for SpyBuilder {
    fn ingest(&mut self, _deltas: &[IndexDelta]) -> Result<()> {
        Ok(())
    }

    fn ingest_sparse(&mut self, _documents: &[SparseDocument]) -> Result<()> {
        Ok(())
    }

    fn set_sparse_watermark(&mut self, watermark: CommitSeq) -> Result<()> {
        self.index
            .as_ref()
            .unwrap()
            .watermark
            .store(watermark.0, Ordering::Relaxed);
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<IndexBuildOutput> {
        Ok(IndexBuildOutput {
            index: Box::new(self.index.take().unwrap()),
            artifact_files: if self.artifacts {
                BTreeMap::from([("index.bin".into(), vec![7; 64])])
            } else {
                BTreeMap::new()
            },
            artifact_producer: None,
            verification: IndexVerificationReport::default(),
        })
    }
}

#[derive(Debug)]
struct SpyProvider {
    id: ProviderId,
    plan: IndexMemoryEstimate,
    actual: u64,
    apply_plan: IndexMemoryEstimate,
    apply_result_bytes: u64,
    artifacts: bool,
    create_calls: Arc<AtomicU64>,
    open_calls: Arc<AtomicU64>,
    apply_calls: Arc<AtomicU64>,
    scrub_calls: Arc<AtomicU64>,
}

impl SpyProvider {
    fn index(&self, descriptor: IndexDescriptor) -> SpyIndex {
        SpyIndex {
            descriptor,
            resident: AtomicU64::new(self.actual),
            watermark: AtomicU64::new(0),
            apply_calls: self.apply_calls.clone(),
            scrub_calls: self.scrub_calls.clone(),
            apply_plan: self.apply_plan,
            apply_result_bytes: self.apply_result_bytes,
        }
    }
}

impl IndexProvider for SpyProvider {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        capabilities()
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        Ok(Digest::blake3(config))
    }

    fn build_memory(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
        _deltas: &[IndexDelta],
    ) -> Result<IndexMemoryEstimate> {
        Ok(self.plan)
    }

    fn build_sparse_memory(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
        _documents: &[SparseDocument],
    ) -> Result<IndexMemoryEstimate> {
        Ok(self.plan)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        _normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        self.create_calls.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(SpyBuilder {
            index: Some(self.index(descriptor)),
            artifacts: self.artifacts,
        }))
    }

    fn open_memory(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
        _artifact: &ArtifactSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        Ok(self.plan)
    }

    fn open(
        &self,
        descriptor: IndexDescriptor,
        _normalized_config: &[u8],
        _artifact: ArtifactSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        self.open_calls.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(self.index(descriptor)))
    }
}

fn provider(plan: IndexMemoryEstimate, actual: u64) -> SpyProvider {
    SpyProvider {
        id: ProviderId::parse("test.memory").unwrap(),
        plan,
        actual,
        apply_plan: IndexMemoryEstimate::new(400, 200).unwrap(),
        apply_result_bytes: 200,
        artifacts: false,
        create_calls: Arc::new(AtomicU64::new(0)),
        open_calls: Arc::new(AtomicU64::new(0)),
        apply_calls: Arc::new(AtomicU64::new(0)),
        scrub_calls: Arc::new(AtomicU64::new(0)),
    }
}

fn capabilities() -> CapabilitySet {
    CapabilitySet {
        queries: BTreeSet::new(),
        consistency: ConsistencyCapability::Synchronous,
        supports_pre_filter: false,
        supports_delete: true,
    }
}

fn descriptor(provider: &SpyProvider) -> IndexDescriptor {
    IndexDescriptor {
        id: IndexId::parse("test-index").unwrap(),
        provider: provider.id.clone(),
        domain: Domain::Claim,
        capabilities: capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: Digest::blake3(b"{}"),
    }
}

fn delta(sequence: u64) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(sequence),
        tenant: TenantId::parse("tenant").unwrap(),
        resource_id: ResourceId::parse("resource").unwrap(),
        operation: DeltaOperation::Noop,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn watermark(sequence: u64) -> IndexWatermark {
    IndexWatermark {
        base_seq: CommitSeq(0),
        delta_seq: CommitSeq(sequence),
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    }
}

fn sparse_query(sequence: u64) -> SparseIndexQuery {
    SparseIndexQuery {
        tenant: TenantId::parse("tenant").unwrap(),
        embedding: SparseEmbedding {
            identity: SparseModelIdentity {
                provider_id: ProviderId::parse("test.memory").unwrap(),
                format: FormatVersion { major: 1, minor: 0 },
                revision: "fixture-v1".into(),
                model_digest: Digest::blake3(b"model"),
                tokenizer_digest: Digest::blake3(b"tokenizer"),
                vocabulary_digest: Digest::blake3(b"vocabulary"),
                pipeline_digest: Digest::blake3(b"fixture-pipeline"),
                vocabulary_size: 8,
                output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
            },
            entries: Vec::new(),
            usage: SparseInferenceUsage::default(),
        },
        limit: 1,
        snapshot: CommitSeq(sequence),
    }
}

fn artifact(descriptor: &IndexDescriptor) -> ArtifactSnapshot {
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let body = ArtifactManifestBody {
        seed: ArtifactManifestSeed {
            format: descriptor.format,
            key,
            provider: descriptor.provider.clone(),
            descriptor_digest: Digest::blake3(b"descriptor"),
            config_digest: descriptor.config_digest.clone(),
            watermark: watermark(0),
        },
        files: BTreeMap::new(),
        total_bytes: 0,
    };
    ArtifactSnapshot::new(
        ArtifactManifest {
            body,
            manifest_digest: Digest::blake3(b"manifest"),
        },
        BTreeMap::new(),
    )
}

#[derive(Debug)]
struct EmptyArtifactSource;

impl ArtifactByteSource for EmptyArtifactSource {
    fn len(&self) -> u64 {
        0
    }

    fn read_exact_at(&self, _: u64, output: &mut [u8]) -> std::io::Result<()> {
        if output.is_empty() {
            Ok(())
        } else {
            Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "empty artifact source",
            ))
        }
    }
}

fn range_artifact(descriptor: &IndexDescriptor) -> ArtifactRangeSnapshot {
    let eager = artifact(descriptor);
    ArtifactRangeSnapshot::new(
        eager.manifest,
        BTreeMap::from([(
            "index.bin".into(),
            ArtifactRangeFile::new(
                ArtifactFile {
                    bytes: 0,
                    digest: Digest::blake3(&[]),
                },
                Arc::new(EmptyArtifactSource),
            ),
        )]),
    )
}

#[derive(Debug)]
struct RangeSpyProvider {
    inner: SpyProvider,
}

impl IndexProvider for RangeSpyProvider {
    fn provider_id(&self) -> ProviderId {
        self.inner.provider_id()
    }

    fn capabilities(&self) -> CapabilitySet {
        self.inner.capabilities()
    }

    fn artifact_open_mode(&self) -> ArtifactOpenMode {
        ArtifactOpenMode::VerifiedRange
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        self.inner.validate(config)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        self.inner.create(descriptor, normalized_config)
    }

    fn open_range_memory(
        &self,
        _: &IndexDescriptor,
        _: &[u8],
        _: &ArtifactRangeSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        Ok(self.inner.plan)
    }

    fn open_range(
        &self,
        descriptor: IndexDescriptor,
        _: &[u8],
        _: ArtifactRangeSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        self.inner.open_calls.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(self.inner.index(descriptor)))
    }
}

#[test]
fn build_admission_precedes_provider_allocation_and_parent_rolls_back() {
    let parent = SharedMemoryBudget::new(1_012);
    let runtime = IndexMemoryRuntime::new(parent.child(1_012));
    let provider = provider(IndexMemoryEstimate::retained(500), 500);
    let competitor = parent.reserve(1).unwrap();
    let error = runtime
        .build(&provider, descriptor(&provider), b"{}", &[delta(1)])
        .unwrap_err();
    assert_eq!(error.code, "INDEX_MEMORY");
    assert!(error.retryable);
    assert_eq!(provider.create_calls.load(Ordering::Relaxed), 0);
    assert_eq!(runtime.snapshot().memory.used, 0);
    assert_eq!(parent.usage().used, 1);
    assert_eq!(runtime.snapshot().rejections, 1);
    drop(competitor);
}

#[test]
fn open_admission_precedes_provider_decode() {
    let runtime = IndexMemoryRuntime::isolated(1_011);
    let provider = provider(IndexMemoryEstimate::retained(500), 500);
    let descriptor = descriptor(&provider);
    let error = runtime
        .open(&provider, descriptor.clone(), b"{}", artifact(&descriptor))
        .unwrap_err();
    assert_eq!(error.code, "INDEX_MEMORY");
    assert_eq!(provider.open_calls.load(Ordering::Relaxed), 0);
    assert_eq!(runtime.snapshot().memory.used, 0);
}

#[test]
fn open_charge_is_shared_by_arc_clones_and_released_by_the_last_owner() {
    let parent = SharedMemoryBudget::new(4_096);
    let runtime = IndexMemoryRuntime::new(parent.child(4_096));
    let provider = provider(IndexMemoryEstimate::new(600, 300).unwrap(), 250);
    let handle = runtime
        .open(
            &provider,
            descriptor(&provider),
            b"{}",
            artifact(&descriptor(&provider)),
        )
        .unwrap();
    let used = runtime.snapshot().memory.used;
    assert_eq!(used, 250 + 512);
    assert_eq!(parent.usage().used, used);
    assert_eq!(provider.open_calls.load(Ordering::Relaxed), 1);
    let clone = handle.clone();
    drop(handle);
    assert_eq!(runtime.snapshot().memory.used, used);
    drop(clone);
    assert_eq!(runtime.snapshot().memory.used, 0);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn governed_handle_preserves_provider_scrub_depth_report_and_budget() {
    let runtime = IndexMemoryRuntime::isolated(4_096);
    let provider = provider(IndexMemoryEstimate::retained(100), 100);
    let handle = runtime
        .build(&provider, descriptor(&provider), b"{}", &[delta(0)])
        .unwrap()
        .into_non_persistent()
        .unwrap()
        .0;
    let mut budget = ResourceBudget::new(1, 7, Deadline::after(Duration::from_secs(1)));
    let report = handle.scrub(&mut budget).unwrap();
    assert_eq!(report.depth, IndexIntegrityDepth::FullArtifact);
    assert_eq!(report.checked_files, 2);
    assert_eq!(report.checked_pages, 5);
    assert_eq!(budget.remaining_io_bytes(), 0);
    assert_eq!(provider.scrub_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn range_open_requires_explicit_modes_and_admits_before_provider_decode() {
    let runtime = IndexMemoryRuntime::isolated(1_012);
    let eager = provider(IndexMemoryEstimate::retained(500), 500);
    let eager_descriptor = descriptor(&eager);
    assert_eq!(
        runtime
            .open_range(
                &eager,
                eager_descriptor.clone(),
                b"{}",
                range_artifact(&eager_descriptor),
            )
            .unwrap_err()
            .code,
        "INDEX_ARTIFACT_OPEN_MODE"
    );

    let range = RangeSpyProvider {
        inner: provider(IndexMemoryEstimate::retained(500), 500),
    };
    let range_descriptor = descriptor(&range.inner);
    assert_eq!(
        runtime
            .open(
                &range,
                range_descriptor.clone(),
                b"{}",
                artifact(&range_descriptor),
            )
            .unwrap_err()
            .code,
        "INDEX_ARTIFACT_OPEN_MODE"
    );
    let constrained = IndexMemoryRuntime::isolated(1_011);
    assert_eq!(
        constrained
            .open_range(
                &range,
                range_descriptor.clone(),
                b"{}",
                range_artifact(&range_descriptor),
            )
            .unwrap_err()
            .code,
        "INDEX_MEMORY"
    );
    assert_eq!(range.inner.open_calls.load(Ordering::Relaxed), 0);

    let handle = runtime
        .open_range(
            &range,
            range_descriptor.clone(),
            b"{}",
            range_artifact(&range_descriptor),
        )
        .unwrap();
    assert_eq!(range.inner.open_calls.load(Ordering::Relaxed), 1);
    assert_eq!(runtime.snapshot().open_admissions, 1);
    assert_eq!(runtime.snapshot().memory.used, 1_012);
    drop(handle);
    assert_eq!(runtime.snapshot().memory.used, 0);
}

#[test]
fn apply_rejection_happens_before_mutation_and_preserves_the_old_charge() {
    let runtime = IndexMemoryRuntime::isolated(850);
    let provider = provider(IndexMemoryEstimate::retained(100), 100);
    let handle = runtime
        .build(&provider, descriptor(&provider), b"{}", &[delta(0)])
        .unwrap()
        .into_non_persistent()
        .unwrap()
        .0;
    assert_eq!(runtime.snapshot().memory.used, 612);
    let error = handle.apply(&[delta(1)]).unwrap_err();
    assert_eq!(error.code, "INDEX_MEMORY");
    assert_eq!(provider.apply_calls.load(Ordering::Relaxed), 0);
    assert_eq!(handle.watermark().delta_seq, CommitSeq(0));
    assert_eq!(runtime.snapshot().memory.used, 612);
    assert_eq!(runtime.snapshot().rejections, 1);
}

#[test]
fn typed_sparse_build_query_and_apply_preserve_runtime_governance() {
    let runtime = IndexMemoryRuntime::isolated(4_096);
    let provider = provider(IndexMemoryEstimate::retained(100), 100);
    let handle = runtime
        .build_sparse(&provider, descriptor(&provider), b"{}", &[], CommitSeq(0))
        .unwrap()
        .into_non_persistent()
        .unwrap()
        .0;
    assert_eq!(provider.create_calls.load(Ordering::Relaxed), 1);
    let mut query_budget = ResourceBudget::new(1, 0, Deadline::after(Duration::from_secs(1)));
    assert_eq!(
        handle
            .search_sparse(&sparse_query(0), &mut query_budget)
            .unwrap()
            .snapshot,
        CommitSeq(0)
    );
    let mut apply_budget = ResourceBudget::new(1, 0, Deadline::after(Duration::from_secs(1)));
    assert_eq!(
        handle
            .apply_sparse(CommitSeq(1), &[SparseMutation::noop()], &mut apply_budget)
            .unwrap()
            .delta_seq,
        CommitSeq(1)
    );
    assert_eq!(provider.apply_calls.load(Ordering::Relaxed), 1);
    assert_eq!(runtime.snapshot().apply_admissions, 1);
    assert_eq!(runtime.snapshot().memory.used, 200 + 512);
}

#[test]
fn provider_underreport_is_rejected_and_never_leaks_a_reservation() {
    let runtime = IndexMemoryRuntime::isolated(4_096);
    let provider = provider(IndexMemoryEstimate::retained(99), 100);
    let error = runtime
        .build(&provider, descriptor(&provider), b"{}", &[delta(0)])
        .unwrap_err();
    assert_eq!(error.code, "INDEX_MEMORY_CONTRACT");
    assert_eq!(runtime.snapshot().contract_violations, 1);
    assert_eq!(runtime.snapshot().memory.used, 0);
}

#[derive(Debug)]
struct ObservingStore {
    runtime: IndexMemoryRuntime,
    observed_used: AtomicU64,
}

impl ArtifactStore for ObservingStore {
    fn publish(
        &self,
        seed: ArtifactManifestSeed,
        files: BTreeMap<String, Vec<u8>>,
    ) -> Result<ArtifactManifest> {
        self.observed_used.store(
            u64::try_from(self.runtime.snapshot().memory.used).unwrap(),
            Ordering::Relaxed,
        );
        let entries = files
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
        Ok(ArtifactManifest {
            body: ArtifactManifestBody {
                seed,
                files: entries,
                total_bytes: files.values().map(|bytes| bytes.len() as u64).sum(),
            },
            manifest_digest: Digest::blake3(b"published"),
        })
    }

    fn open(&self, _key: &ArtifactKey, _expected_manifest: &Digest) -> Result<ArtifactSnapshot> {
        Err(StableError::new("UNUSED", "unused"))
    }

    fn contains(&self, _key: &ArtifactKey) -> Result<bool> {
        Ok(false)
    }

    fn quarantine(&self, _key: &ArtifactKey, _reason: &str) -> Result<ArtifactQuarantineReceipt> {
        Err(StableError::new("UNUSED", "unused"))
    }

    fn sweep_quarantine(
        &self,
        _before_unix_millis: u64,
        _limit: u32,
    ) -> Result<ArtifactSweepReport> {
        Err(StableError::new("UNUSED", "unused"))
    }
}

#[test]
fn artifact_buffers_remain_charged_until_publish_consumes_them() {
    let runtime = IndexMemoryRuntime::isolated(4_096);
    let mut provider = provider(IndexMemoryEstimate::new(1_024, 100).unwrap(), 100);
    provider.artifacts = true;
    let descriptor = descriptor(&provider);
    let seed = artifact(&descriptor).manifest.body.seed;
    let store = ObservingStore {
        runtime: runtime.clone(),
        observed_used: AtomicU64::new(0),
    };
    let published = runtime
        .build(&provider, descriptor, b"{}", &[delta(0)])
        .unwrap()
        .publish(&store, seed)
        .unwrap();
    assert_eq!(published.manifest.body.total_bytes, 64);
    assert!(store.observed_used.load(Ordering::Relaxed) >= 64);
    assert_eq!(runtime.snapshot().memory.used, 0);
}

#[test]
fn ephemeral_fallback_discards_artifacts_and_releases_on_last_owner() {
    let runtime = IndexMemoryRuntime::isolated(4_096);
    let mut provider = provider(IndexMemoryEstimate::new(1_024, 100).unwrap(), 100);
    provider.artifacts = true;
    let handle = runtime
        .build(&provider, descriptor(&provider), b"{}", &[delta(0)])
        .unwrap()
        .into_ephemeral()
        .unwrap()
        .0;
    assert_eq!(runtime.snapshot().memory.used, 100 + 512);
    let clone = handle.clone();
    drop(handle);
    assert_eq!(runtime.snapshot().memory.used, 100 + 512);
    drop(clone);
    assert_eq!(runtime.snapshot().memory.used, 0);
}

#[derive(Debug)]
struct ExternalSpyProvider {
    inner: SpyProvider,
    plan: ExternalBuildPlan,
    external_creates: Arc<AtomicU64>,
}

impl IndexProvider for ExternalSpyProvider {
    fn provider_id(&self) -> ProviderId {
        self.inner.provider_id()
    }

    fn capabilities(&self) -> CapabilitySet {
        self.inner.capabilities()
    }

    fn build_mode(&self) -> IndexBuildMode {
        IndexBuildMode::External
    }

    fn artifact_open_mode(&self) -> ArtifactOpenMode {
        ArtifactOpenMode::VerifiedRange
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        self.inner.validate(config)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        self.inner.create(descriptor, normalized_config)
    }

    fn external_build_plan(
        &self,
        _: &IndexDescriptor,
        _: &[u8],
        _: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildPlan> {
        Ok(self.plan)
    }

    fn create_external(
        &self,
        _: IndexDescriptor,
        _: &[u8],
        _: ExternalBuildPlan,
    ) -> Result<Box<dyn ExternalIndexBuilder>> {
        self.external_creates.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(UnusedExternalBuilder))
    }
}

#[derive(Debug)]
struct UnusedExternalBuilder;

impl ExternalIndexBuilder for UnusedExternalBuilder {
    fn build(
        self: Box<Self>,
        _: IndexWatermark,
        _: &mut dyn IndexDeltaSource,
        _: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        Err(StableError::new(
            "UNUSED_EXTERNAL_BUILDER",
            "the observing store owns this test boundary",
        ))
    }
}

#[derive(Debug)]
struct VecDeltaSource {
    shape: ExternalBuildSourceShape,
    values: std::vec::IntoIter<IndexDelta>,
}

impl IndexDeltaSource for VecDeltaSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Ok(self.values.next())
    }
}

#[derive(Debug)]
struct ExternalObservingStore {
    runtime: IndexMemoryRuntime,
    observed_used: AtomicU64,
    calls: AtomicU64,
}

impl ArtifactStore for ExternalObservingStore {
    fn publish(
        &self,
        _: ArtifactManifestSeed,
        _: BTreeMap<String, Vec<u8>>,
    ) -> Result<ArtifactManifest> {
        Err(StableError::new("UNUSED", "unused"))
    }

    fn publish_external(
        &self,
        seed: ArtifactManifestSeed,
        source: &mut dyn IndexDeltaSource,
        plan: ExternalBuildPlan,
        _: Box<dyn ExternalIndexBuilder>,
    ) -> Result<ExternalPublishedArtifacts> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.observed_used.store(
            self.runtime.snapshot().memory.used as u64,
            Ordering::Relaxed,
        );
        let shape = source.shape();
        let mut records = 0_u64;
        let mut bytes = 0_u64;
        while let Some(delta) = source.next()? {
            records += 1;
            bytes += cognivium_index_api::memory::index_delta_memory_bytes(&delta)?;
        }
        let file = ArtifactFile {
            bytes: 1,
            digest: Digest::blake3(b"x"),
        };
        let manifest = ArtifactManifest {
            body: ArtifactManifestBody {
                seed: seed.clone(),
                files: BTreeMap::from([("index.bin".into(), file)]),
                total_bytes: 1,
            },
            manifest_digest: Digest::blake3(b"manifest"),
        };
        let output = ExternalIndexBuildOutput {
            watermark: seed.watermark,
            verification: IndexVerificationReport {
                checked_files: 1,
                checked_entries: records,
                exact_samples: records as u32,
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
            receipt: ExternalBuildReceipt {
                source_snapshot: shape.snapshot,
                source_records: records,
                source_bytes: bytes,
                output_records: records,
                spill_runs: 0,
                merge_passes: 0,
                scratch_peak_bytes: 0,
                scratch_peak_entries: 0,
                final_bytes: 1,
                final_file_count: plan.final_file_count,
                run_chain_digest: Digest::blake3(b"runs"),
            },
        };
        Ok(ExternalPublishedArtifacts {
            manifest,
            workspace: cognivium_index_api::ExternalWorkspaceUsage {
                workspace_peak_bytes: 1,
                final_write_calls: 1,
                final_written_bytes: 1,
                ..Default::default()
            },
            output,
        })
    }

    fn open(&self, _: &ArtifactKey, _: &Digest) -> Result<ArtifactSnapshot> {
        Err(StableError::new("UNUSED", "unused"))
    }

    fn contains(&self, _: &ArtifactKey) -> Result<bool> {
        Ok(false)
    }

    fn quarantine(&self, _: &ArtifactKey, _: &str) -> Result<ArtifactQuarantineReceipt> {
        Err(StableError::new("UNUSED", "unused"))
    }

    fn sweep_quarantine(&self, _: u64, _: u32) -> Result<ArtifactSweepReport> {
        Err(StableError::new("UNUSED", "unused"))
    }
}

fn external_plan() -> ExternalBuildPlan {
    ExternalBuildPlan {
        memory: IndexMemoryEstimate::new(1_024, 0).unwrap(),
        run_memory_bytes: 512,
        maximum_scratch_bytes: 1_024,
        maximum_workspace_bytes: 2_048,
        maximum_scratch_entries: 1,
        maximum_final_bytes: 1_024,
        final_file_count: 1,
        fan_in: 2,
        maximum_runs: 1,
        maximum_merge_passes: 1,
    }
}

fn external_provider() -> ExternalSpyProvider {
    ExternalSpyProvider {
        inner: provider(IndexMemoryEstimate::retained(1), 1),
        plan: external_plan(),
        external_creates: Arc::new(AtomicU64::new(0)),
    }
}

fn external_source() -> VecDeltaSource {
    let value = delta(7);
    let bytes = cognivium_index_api::memory::index_delta_memory_bytes(&value).unwrap();
    VecDeltaSource {
        shape: ExternalBuildSourceShape {
            snapshot: CommitSeq(7),
            maximum_records: 1,
            maximum_input_bytes: bytes,
            maximum_record_bytes: bytes,
            maximum_text_bytes: 0,
        },
        values: vec![value].into_iter(),
    }
}

fn external_seed(descriptor: &IndexDescriptor) -> ArtifactManifestSeed {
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
            base_seq: CommitSeq(7),
            delta_seq: CommitSeq(7),
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
    }
}

#[test]
fn external_profile_memory_rejects_before_work_and_releases_on_unwind() {
    let calls = AtomicU64::new(0);
    let runtime = IndexMemoryRuntime::isolated(1_024);
    let error = runtime
        .profile_external_source(IndexMemoryEstimate::new(513, 0).unwrap(), || {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.code, "INDEX_MEMORY");
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(runtime.snapshot().external_profile_rejections, 1);
    assert_eq!(runtime.snapshot().memory.used, 0);

    let runtime = IndexMemoryRuntime::isolated(2_048);
    let observed = runtime.clone();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = runtime.profile_external_source(
            IndexMemoryEstimate::new(1_024, 0).unwrap(),
            || -> Result<()> {
                assert_eq!(observed.snapshot().memory.used, 1_536);
                panic!("profile panic")
            },
        );
    }));
    assert!(panic.is_err());
    assert_eq!(runtime.snapshot().external_profile_admissions, 1);
    assert_eq!(runtime.snapshot().memory.used, 0);
}

#[test]
fn source_account_and_provider_peak_compete_at_the_original_parent_boundary() {
    for limit in [2_047, 2_048] {
        let parent = SharedMemoryBudget::new(limit);
        let original = parent.child(4_096);
        let runtime = IndexMemoryRuntime::new(original.clone());
        let source = runtime.source_memory_budget().clone();
        assert!(source.shares_account(&original) && source.charges_to(&parent));
        let decoded = source.reserve(512).unwrap();
        let called = AtomicU64::new(0);
        let result =
            runtime.profile_external_source(IndexMemoryEstimate::new(1_024, 0).unwrap(), || {
                called.fetch_add(1, Ordering::Relaxed);
                assert_eq!(parent.usage().used, 2_048);
                assert_eq!(original.usage().used, 2_048);
                Ok(())
            });
        assert_eq!(result.is_ok(), limit == 2_048);
        assert_eq!(called.load(Ordering::Relaxed), u64::from(limit == 2_048));
        assert_eq!(parent.usage().used, 512);
        assert_eq!(original.usage().used, 512);
        drop(decoded);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(runtime.snapshot().memory.used, 0);
    }
}

#[test]
fn external_build_is_admitted_through_publication_and_releases_operation_memory() {
    let runtime = IndexMemoryRuntime::isolated(2_048);
    let provider = external_provider();
    let descriptor = descriptor(&provider.inner);
    let seed = external_seed(&descriptor);
    let store = ExternalObservingStore {
        runtime: runtime.clone(),
        observed_used: AtomicU64::new(0),
        calls: AtomicU64::new(0),
    };
    let mut source = external_source();
    let published = runtime
        .build_external_and_publish(&provider, descriptor, b"{}", &store, seed, &mut source)
        .unwrap();
    assert_eq!(published.output.receipt.source_records, 1);
    assert_eq!(store.calls.load(Ordering::Relaxed), 1);
    assert_eq!(store.observed_used.load(Ordering::Relaxed), 1_536);
    assert_eq!(runtime.snapshot().memory.used, 0);
    assert_eq!(runtime.snapshot().build_admissions, 1);
    assert_eq!(runtime.snapshot().external_build_admissions, 1);
    assert_eq!(runtime.snapshot().external_build_rejections, 0);
    let metrics = runtime.snapshot().external_build;
    assert_eq!(metrics.successful_builds, 1);
    assert_eq!(metrics.rejected_builds, 0);
    assert_eq!(metrics.source_records_total, 1);
    assert_eq!(metrics.source_pull_calls_total, 2);
    assert_eq!(metrics.source_pull_records_total, 1);
    assert_eq!(metrics.source_pull_errors_total, 0);
    assert!(metrics.source_bytes_total > 0);
    assert_eq!(metrics.output_records_total, 1);
    assert_eq!(metrics.spill_runs_total, 0);
    assert_eq!(metrics.merge_passes_total, 0);
    assert_eq!(metrics.final_files_total, 1);
    assert_eq!(metrics.final_bytes_total, 1);
    assert_eq!(metrics.scratch_peak_bytes_max, 0);
    assert_eq!(metrics.scratch_peak_entries_max, 0);
    assert_eq!(metrics.scratch_write_calls_total, 0);
    assert_eq!(metrics.scratch_written_bytes_total, 0);
    assert_eq!(metrics.scratch_open_calls_total, 0);
    assert_eq!(metrics.scratch_read_calls_total, 0);
    assert_eq!(metrics.scratch_read_bytes_total, 0);
    assert_eq!(metrics.scratch_remove_calls_total, 0);
    assert_eq!(metrics.final_write_calls_total, 1);
}

#[test]
fn external_build_memory_and_binding_reject_before_provider_or_store_mutation() {
    let provider = external_provider();
    let descriptor = descriptor(&provider.inner);
    let store_runtime = IndexMemoryRuntime::isolated(2_048);
    let store = ExternalObservingStore {
        runtime: store_runtime,
        observed_used: AtomicU64::new(0),
        calls: AtomicU64::new(0),
    };

    let runtime = IndexMemoryRuntime::isolated(1_535);
    let mut source = external_source();
    assert_eq!(
        runtime
            .build_external_and_publish(
                &provider,
                descriptor.clone(),
                b"{}",
                &store,
                external_seed(&descriptor),
                &mut source,
            )
            .unwrap_err()
            .code,
        "INDEX_MEMORY"
    );
    assert_eq!(provider.external_creates.load(Ordering::Relaxed), 0);
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
    assert_eq!(runtime.snapshot().memory.used, 0);

    let runtime = IndexMemoryRuntime::isolated(2_048);
    let mut source = external_source();
    let mut wrong_seed = external_seed(&descriptor);
    wrong_seed.config_digest = Digest::blake3(b"wrong");
    assert_eq!(
        runtime
            .build_external_and_publish(
                &provider,
                descriptor,
                b"{}",
                &store,
                wrong_seed,
                &mut source,
            )
            .unwrap_err()
            .code,
        "INDEX_EXTERNAL_BUILD_BINDING"
    );
    assert_eq!(provider.external_creates.load(Ordering::Relaxed), 0);
    assert_eq!(store.calls.load(Ordering::Relaxed), 0);
    assert_eq!(runtime.snapshot().external_build_rejections, 1);
    let metrics = runtime.snapshot().external_build;
    assert_eq!(metrics.successful_builds, 0);
    assert_eq!(metrics.rejected_builds, 1);
    assert_eq!(metrics.source_records_total, 0);
}

#[test]
fn failed_external_source_preserves_work_without_publishing_a_success_receipt() {
    struct FailingSource(VecDeltaSource, bool);
    impl IndexDeltaSource for FailingSource {
        fn shape(&self) -> ExternalBuildSourceShape {
            self.0.shape()
        }
        fn next(&mut self) -> Result<Option<IndexDelta>> {
            if self.1 {
                return Err(StableError::new("DEADLINE_EXCEEDED", "source failed"));
            }
            self.1 = true;
            self.0.next()
        }
    }
    let runtime = IndexMemoryRuntime::isolated(2_048);
    let provider = external_provider();
    let descriptor = descriptor(&provider.inner);
    let seed = external_seed(&descriptor);
    let store = ExternalObservingStore {
        runtime: runtime.clone(),
        observed_used: AtomicU64::new(0),
        calls: AtomicU64::new(0),
    };
    let error = runtime
        .build_external_and_publish(
            &provider,
            descriptor,
            b"{}",
            &store,
            seed,
            &mut FailingSource(external_source(), false),
        )
        .unwrap_err();
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
    assert_eq!(runtime.snapshot().memory.used, 0);
    let metrics = runtime.snapshot().external_build;
    assert_eq!(metrics.successful_builds, 0);
    assert_eq!(metrics.rejected_builds, 1);
    assert_eq!(metrics.source_records_total, 0);
    assert_eq!(metrics.source_pull_calls_total, 2);
    assert_eq!(metrics.source_pull_records_total, 1);
    assert_eq!(metrics.source_pull_errors_total, 1);
    assert_eq!(metrics.source_pull_deadline_errors_total, 1);
}
