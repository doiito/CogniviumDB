#![forbid(unsafe_code)]

mod artifact_build;
mod artifact_scrub;
mod artifact_source;
mod eligibility;
mod external_build;
pub mod memory;
pub mod partitioning;
pub mod quantization;
mod quarantine_preparation;
mod quarantine_sweep;
mod reclamation_claim;
mod reclamation_recovery;
pub mod segmented_quantization;
pub mod sparse;
mod tracked_workspace;
mod workspace_publish;

pub use artifact_build::{
    ArtifactBuildSink, ArtifactFileEmitter, ArtifactReadWriteSeek, ArtifactSeekableFileEmitter,
    ArtifactSetProducer, VerifiedArtifactCopyEmitter,
};
pub use artifact_scrub::{ArtifactScrubReport, scrub_range_artifact};
pub use artifact_source::{
    ArtifactBufferedCursor, ArtifactByteSource, ArtifactOpenMode, ArtifactRangeFile,
    ArtifactRangeReuse, ArtifactRangeSnapshot, ArtifactSourceCursor, ArtifactSourceUsage,
};
pub use eligibility::{ELIGIBILITY_BATCH_SIZE, visit_filtered};
pub use external_build::{
    ArtifactBuildWorkspace, ExternalBuildPlan, ExternalBuildProfiler, ExternalBuildProjection,
    ExternalBuildReceipt, ExternalBuildSourceShape, ExternalIndexBuildOutput, ExternalIndexBuilder,
    ExternalPublishedArtifacts, ExternalWorkspaceUsage, IndexBuildMode, IndexDeltaSource,
    ScratchArtifact, ScratchId,
};
pub use quarantine_preparation::ArtifactQuarantinePreparation;
pub use quarantine_sweep::{ArtifactQuarantineSweep, ArtifactSweepProgress};
pub use reclamation_claim::{ArtifactReclamationAvailability, ArtifactReclamationClaim};
pub use reclamation_recovery::{ArtifactReclamationOutcome, ArtifactReclamationRecovery};
pub use tracked_workspace::{ArtifactWorkspaceUsage, TrackedArtifactBuildWorkspace};
pub use workspace_publish::{
    ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan, ArtifactWorkspaceProducer,
    ArtifactWorkspacePublishedArtifacts, ArtifactWorkspaceReceipt, ArtifactWorkspaceVerification,
};

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{GraphAnalyticsQuery, GraphAnalyticsResponse};
pub use cognivium_scalar::{OrderedNumber, OrderedScalar, lexical_prefix_upper_bound};
use cognivium_types::{
    CandidateSet, CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId,
};
pub use cognivium_vector_metric::{
    PortableExactKernel, VectorMetric, VectorMetricKernel, VectorMetricRegistry, VectorMetricSpec,
    VectorNormalization, exact_distance as exact_vector_distance, exact_distance_le_bytes,
    lorentz_to_poincare, poincare_to_lorentz, prepare_query_vector, prepare_stored_vector,
    validate_normalization, validate_persisted_vector, validate_persisted_vector_le_bytes,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum QueryCapability {
    Exact,
    Range,
    Prefix,
    FullText,
    Phrase,
    VectorKnn,
    VectorRerank,
    GraphExpand,
    GraphAnalytics,
    Temporal,
    RelationshipSeek,
    NumericRange,
    LearnedSparse,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConsistencyCapability {
    Synchronous,
    DeltaAware,
    EventuallyConsistent,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FullTextMode {
    Any,
    All,
    Phrase,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapabilitySet {
    pub queries: BTreeSet<QueryCapability>,
    pub consistency: ConsistencyCapability,
    pub supports_pre_filter: bool,
    pub supports_delete: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct FormatVersion {
    pub major: u16,
    pub minor: u16,
}

impl FormatVersion {
    /// Opt-in strict configuration decoding without changing unrelated wires.
    pub fn deserialize_strict<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            major: u16,
            minor: u16,
        }
        let fields = Fields::deserialize(deserializer)?;
        Ok(Self {
            major: fields.major,
            minor: fields.minor,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndexDescriptor {
    pub id: IndexId,
    pub provider: ProviderId,
    pub domain: Domain,
    pub capabilities: CapabilitySet,
    pub format: FormatVersion,
    pub generation: Generation,
    pub config_digest: Digest,
}

pub fn descriptor_digest(descriptor: &IndexDescriptor) -> Result<Digest> {
    serde_json::to_vec(descriptor)
        .map(|bytes| Digest::blake3(&bytes))
        .map_err(|value| StableError::new("INDEX_DESCRIPTOR_FORMAT", value.to_string()))
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndexWatermark {
    pub base_seq: CommitSeq,
    pub delta_seq: CommitSeq,
    pub schema_generation: Generation,
    pub policy_generation: Generation,
}

#[derive(Debug, Clone)]
pub enum IndexQuery {
    Exact {
        tenant: TenantId,
        field: String,
        value: String,
        snapshot: CommitSeq,
    },
    Range {
        tenant: TenantId,
        field: String,
        lower: Option<OrderedScalar>,
        upper: Option<OrderedScalar>,
        include_lower: bool,
        include_upper: bool,
        limit: usize,
        snapshot: CommitSeq,
    },
    Prefix {
        tenant: TenantId,
        field: String,
        prefix: String,
        limit: usize,
        snapshot: CommitSeq,
    },
    Temporal {
        tenant: TenantId,
        valid_at: i64,
        limit: usize,
        snapshot: CommitSeq,
    },
    FullText {
        tenant: TenantId,
        terms: Vec<String>,
        mode: FullTextMode,
        limit: usize,
        snapshot: CommitSeq,
    },
    VectorKnn {
        tenant: TenantId,
        vector: Vec<f32>,
        limit: usize,
        snapshot: CommitSeq,
    },
    VectorRerank {
        tenant: TenantId,
        vector: Vec<f32>,
        candidates: Vec<ResourceId>,
        limit: usize,
        snapshot: CommitSeq,
    },
    GraphExpand {
        tenant: TenantId,
        seeds: Vec<ResourceId>,
        relationship_types: BTreeSet<String>,
        max_hops: u8,
        limit: usize,
        valid_at: i64,
        snapshot: CommitSeq,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphEdgeDelta {
    pub source: ResourceId,
    pub destination: Option<ResourceId>,
    pub relationship_type: String,
    pub valid_from: i64,
    pub valid_to: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct IndexDelta {
    pub commit_seq: CommitSeq,
    pub tenant: TenantId,
    pub resource_id: ResourceId,
    pub operation: DeltaOperation,
    pub fields: BTreeMap<String, String>,
    pub ordered_fields: BTreeMap<String, OrderedScalar>,
    pub text: Option<String>,
    pub vector: Option<Vec<f32>>,
    /// Logical vector presence immediately before this delta. Persistent
    /// vector providers use this precondition to update exact cardinality
    /// without issuing an unbounded base lookup.
    pub prior_vector_presence: Option<bool>,
    pub links: Vec<ResourceId>,
    pub graph: Option<GraphEdgeDelta>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeltaOperation {
    Upsert,
    Delete,
    Noop,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexStatistics {
    pub entries: u64,
    pub bytes: u64,
    pub watermark: IndexWatermark,
}

/// Strength of the integrity evidence produced by an index scrub.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IndexIntegrityDepth {
    /// Provider-owned in-memory structures and already-opened metadata were
    /// checked, but persistent artifact bytes were not exhaustively read.
    Structural,
    /// Every provider artifact is covered by a bounded, budgeted deep scan.
    FullArtifact,
}

/// Stable, provider-neutral evidence returned by an administrative scrub.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndexScrubReport {
    pub depth: IndexIntegrityDepth,
    pub checked_files: u32,
    pub checked_entries: u64,
    pub checked_pages: u64,
    pub checked_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ArtifactKey {
    pub index_id: IndexId,
    pub generation: Generation,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactFile {
    pub bytes: u64,
    pub digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactManifestSeed {
    pub format: FormatVersion,
    pub key: ArtifactKey,
    pub provider: ProviderId,
    pub descriptor_digest: Digest,
    pub config_digest: Digest,
    pub watermark: IndexWatermark,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactManifestBody {
    pub seed: ArtifactManifestSeed,
    pub files: BTreeMap<String, ArtifactFile>,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactManifest {
    pub body: ArtifactManifestBody,
    pub manifest_digest: Digest,
}

#[derive(Debug, Clone)]
pub struct ArtifactSnapshot {
    pub manifest: ArtifactManifest,
    pub files: BTreeMap<String, Vec<u8>>,
    _memory_owner: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
}

impl ArtifactSnapshot {
    pub fn new(manifest: ArtifactManifest, files: BTreeMap<String, Vec<u8>>) -> Self {
        Self {
            manifest,
            files,
            _memory_owner: None,
        }
    }

    pub fn with_memory_owner<T>(
        manifest: ArtifactManifest,
        files: BTreeMap<String, Vec<u8>>,
        memory_owner: T,
    ) -> Self
    where
        T: std::fmt::Debug + Send + Sync + 'static,
    {
        Self {
            manifest,
            files,
            _memory_owner: Some(Arc::new(memory_owner)),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactQuarantineReceipt {
    pub moved_bytes: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactSweepReport {
    pub scanned: u32,
    pub purged: u32,
    pub purged_bytes: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct AnalyzerLimits {
    pub max_input_bytes: u64,
    pub max_tokens: u32,
    pub max_term_bytes: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AnalyzedToken {
    pub term: String,
    pub position: u32,
    pub start_offset: u32,
    pub end_offset: u32,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct AnalyzerOutputShape {
    pub token_count: u64,
    /// Sum of UTF-8 term bytes across all emitted tokens, including duplicates.
    pub token_term_bytes: u64,
    pub maximum_term_bytes: u64,
    /// Safe upper bound for distinct normalized terms in this input.
    pub distinct_term_count_upper_bound: u64,
    /// Safe upper bound for UTF-8 bytes of those distinct normalized terms.
    pub distinct_term_bytes_upper_bound: u64,
}

impl AnalyzerOutputShape {
    pub fn validate(self) -> Result<Self> {
        let empty = self.token_count == 0;
        if empty
            != (self.token_term_bytes == 0
                && self.maximum_term_bytes == 0
                && self.distinct_term_count_upper_bound == 0
                && self.distinct_term_bytes_upper_bound == 0)
            || (!empty
                && (self.distinct_term_count_upper_bound == 0
                    || self.distinct_term_bytes_upper_bound == 0))
            || self.maximum_term_bytes > self.token_term_bytes
            || self.distinct_term_count_upper_bound > self.token_count
            || self.distinct_term_bytes_upper_bound > self.token_term_bytes
            || self.maximum_term_bytes > self.distinct_term_bytes_upper_bound
        {
            return Err(StableError::new(
                "ANALYZER_OUTPUT_SHAPE",
                "analyzer output shape is inconsistent",
            ));
        }
        Ok(self)
    }
}

pub trait Analyzer: Send + Sync + std::fmt::Debug {
    fn analyzer_id(&self) -> ProviderId;
    fn version(&self) -> FormatVersion;
    fn config_digest(&self) -> Digest;
    fn analyze(&self, text: &str) -> Result<Vec<AnalyzedToken>>;

    fn analyze_output_shape(&self, _text: &str) -> Result<AnalyzerOutputShape> {
        Err(memory::contract_required("analyzer output shape"))
    }

    fn output_shape_memory_bound(&self) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("analyzer output shape memory"))
    }

    fn analyze_memory(&self, _text: &str) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("analyzer"))
    }

    /// Returns a monotonic memory upper bound for any accepted input whose
    /// UTF-8 byte length does not exceed `maximum_input_bytes`.
    fn analyze_memory_bound(
        &self,
        _maximum_input_bytes: u64,
    ) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("analyzer bound"))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorPoint {
    pub tenant: TenantId,
    pub resource_id: ResourceId,
    pub vector: Vec<f32>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VectorMemoryInput {
    pub point_count: u64,
    pub tenant_bytes: u64,
    pub resource_id_bytes: u64,
    pub vector_elements: u64,
}

impl VectorMemoryInput {
    pub fn from_points(points: &[VectorPoint]) -> Result<Self> {
        let mut value = Self::default();
        for point in points {
            value.point_count = value
                .point_count
                .checked_add(1)
                .ok_or_else(|| memory::contract("vector point count overflow"))?;
            value.tenant_bytes = value
                .tenant_bytes
                .checked_add(memory::to_u64(point.tenant.as_str().len())?)
                .ok_or_else(|| memory::contract("vector tenant bytes overflow"))?;
            value.resource_id_bytes = value
                .resource_id_bytes
                .checked_add(memory::to_u64(point.resource_id.as_str().len())?)
                .ok_or_else(|| memory::contract("vector resource bytes overflow"))?;
            value.vector_elements = value
                .vector_elements
                .checked_add(memory::to_u64(point.vector.len())?)
                .ok_or_else(|| memory::contract("vector element count overflow"))?;
        }
        Ok(value)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct VectorBuildSpec {
    pub dimension: u32,
    pub metric: VectorMetric,
    #[serde(default = "canonical_vector_curvature")]
    pub curvature: f64,
    #[serde(default)]
    pub normalization: VectorNormalization,
    pub max_neighbors: u16,
    pub max_layers: u8,
    pub build_seed: u64,
}

impl VectorBuildSpec {
    pub fn metric_spec(self) -> Result<VectorMetricSpec> {
        VectorMetricSpec::new(self.metric, self.curvature).map_err(metric_error)
    }

    pub fn validate_normalization(self) -> Result<()> {
        cognivium_vector_metric::validate_normalization(self.metric_spec()?, self.normalization)
            .map_err(metric_error)
    }

    pub fn prepare_stored_vector<'a>(
        self,
        vector: &'a [f32],
    ) -> Result<std::borrow::Cow<'a, [f32]>> {
        self.validate_dimension(vector)?;
        cognivium_vector_metric::prepare_stored_vector(
            self.metric_spec()?,
            self.normalization,
            vector,
        )
        .map_err(metric_error)
    }

    pub fn prepare_query_vector<'a>(
        self,
        vector: &'a [f32],
    ) -> Result<std::borrow::Cow<'a, [f32]>> {
        self.validate_dimension(vector)?;
        cognivium_vector_metric::prepare_query_vector(
            self.metric_spec()?,
            self.normalization,
            vector,
        )
        .map_err(metric_error)
    }

    pub fn validate_stored_vector(self, vector: &[f32]) -> Result<()> {
        self.validate_dimension(vector)?;
        cognivium_vector_metric::validate_persisted_vector(
            self.metric_spec()?,
            self.normalization,
            vector,
        )
        .map_err(metric_error)
    }

    fn validate_dimension(self, vector: &[f32]) -> Result<()> {
        if vector.len() != usize::try_from(self.dimension).unwrap_or(usize::MAX) {
            Err(StableError::new(
                "VECTOR_DIMENSION_MISMATCH",
                "vector dimension does not match build spec",
            ))
        } else {
            Ok(())
        }
    }
}

const fn canonical_vector_curvature() -> f64 {
    1.0
}

pub trait VectorCandidateIndex: Send + Sync + std::fmt::Debug {
    fn search(
        &self,
        tenant: &TenantId,
        query: &[f32],
        max_visits: u32,
        limit: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<ResourceId>>;
    fn search_filtered(
        &self,
        _tenant: &TenantId,
        _query: &[f32],
        _max_visits: u32,
        _limit: u32,
        _eligibility: &mut dyn CandidateEligibility,
        _budget: &mut ResourceBudget,
    ) -> Result<Vec<ResourceId>> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "vector algorithm does not implement candidate eligibility",
        ))
    }

    fn point_count(&self) -> u64;
    fn vector_digest(&self, tenant: &TenantId, resource_id: &ResourceId) -> Result<Option<Digest>>;
    fn verify(&self) -> Result<()>;

    fn resident_memory_bytes(&self) -> Result<u64> {
        Err(memory::contract_required("vector candidate index"))
    }
}

pub trait VectorAlgorithm: Send + Sync + std::fmt::Debug {
    fn algorithm_id(&self) -> ProviderId;
    fn version(&self) -> FormatVersion;
    fn validate(&self, spec: &VectorBuildSpec) -> Result<()>;
    fn build_memory(
        &self,
        _spec: &VectorBuildSpec,
        _input: VectorMemoryInput,
    ) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("vector algorithm build"))
    }
    /// Upper bound for the same input when the caller has every identity.
    /// Include every vector-bearing upsert, even when later superseded or
    /// deleted. Providers without a key-dependent shape keep the coarse plan.
    fn build_memory_with_keys<'a>(
        &self,
        spec: &VectorBuildSpec,
        input: VectorMemoryInput,
        _keys: &mut dyn Iterator<Item = (&'a TenantId, &'a ResourceId)>,
    ) -> Result<memory::IndexMemoryEstimate> {
        self.build_memory(spec, input)
    }
    fn build(&self, spec: &VectorBuildSpec, points: &[VectorPoint]) -> Result<Vec<u8>>;
    fn open_memory(
        &self,
        _spec: &VectorBuildSpec,
        _artifact: &[u8],
    ) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("vector algorithm open"))
    }
    fn open(
        &self,
        spec: &VectorBuildSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn VectorCandidateIndex>>;
}

#[derive(Default)]
pub struct VectorAlgorithmRegistry {
    algorithms: RwLock<BTreeMap<ProviderId, Arc<dyn VectorAlgorithm>>>,
}

impl std::fmt::Debug for VectorAlgorithmRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.algorithms.read().map_or(0, |values| values.len());
        formatter
            .debug_struct("VectorAlgorithmRegistry")
            .field("algorithm_count", &count)
            .finish()
    }
}

impl VectorAlgorithmRegistry {
    pub fn register(&self, algorithm: Arc<dyn VectorAlgorithm>) -> Result<()> {
        let id = algorithm.algorithm_id();
        let mut algorithms = self.algorithms.write().map_err(|_| {
            StableError::new("LOCK_POISONED", "vector algorithm registry lock poisoned")
        })?;
        if algorithms.contains_key(&id) {
            return Err(StableError::new(
                "DUPLICATE_VECTOR_ALGORITHM",
                format!("vector algorithm {} is already registered", id.as_str()),
            ));
        }
        algorithms.insert(id, algorithm);
        Ok(())
    }

    pub fn algorithm(&self, id: &ProviderId) -> Result<Arc<dyn VectorAlgorithm>> {
        self.algorithms
            .read()
            .map_err(|_| {
                StableError::new("LOCK_POISONED", "vector algorithm registry lock poisoned")
            })?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("VECTOR_ALGORITHM_UNAVAILABLE", id.as_str()))
    }
}

pub fn vector_distance(metric: VectorMetric, left: &[f32], right: &[f32]) -> Result<f32> {
    vector_distance_with_spec(VectorMetricSpec::canonical(metric), left, right)
}

pub fn vector_distance_with_spec(
    spec: VectorMetricSpec,
    left: &[f32],
    right: &[f32],
) -> Result<f32> {
    spec.validate().map_err(metric_error)?;
    if left.is_empty()
        || left.len() != right.len()
        || left.iter().chain(right).any(|value| !value.is_finite())
    {
        return Err(StableError::new(
            "INVALID_VECTOR",
            "vectors must have equal positive dimensions and finite values",
        ));
    }
    if spec.metric == VectorMetric::Cosine {
        let (mut dot, mut left_norm, mut right_norm) = (0.0_f32, 0.0_f32, 0.0_f32);
        for (left, right) in left.iter().zip(right) {
            dot += left * right;
            left_norm += left * left;
            right_norm += right * right;
        }
        let divisor = left_norm.sqrt() * right_norm.sqrt();
        if !divisor.is_finite() || divisor <= f32::EPSILON {
            return Err(StableError::new(
                "INVALID_VECTOR",
                "cosine vectors must have a finite non-zero norm",
            ));
        }
        let distance = 1.0 - dot / divisor;
        return distance
            .is_finite()
            .then(|| distance.clamp(0.0, 2.0))
            .ok_or_else(|| StableError::new("INVALID_VECTOR", "cosine distance is non-finite"));
    }
    if spec.metric == VectorMetric::L2 {
        let squared = left
            .iter()
            .zip(right)
            .try_fold(0.0_f32, |total, (left, right)| {
                let difference = left - right;
                let next = total + difference * difference;
                next.is_finite().then_some(next)
            })
            .ok_or_else(|| StableError::new("INVALID_VECTOR", "L2 distance is non-finite"))?;
        let distance = squared.sqrt();
        return distance
            .is_finite()
            .then_some(distance)
            .ok_or_else(|| StableError::new("INVALID_VECTOR", "L2 distance is non-finite"));
    }
    if matches!(
        spec.metric,
        VectorMetric::L2Squared | VectorMetric::InnerProduct
    ) {
        let distance = cognivium_vector_metric::exact_distance(spec, left, right)
            .map_err(metric_error)? as f32;
        return distance.is_finite().then_some(distance).ok_or_else(|| {
            StableError::new(
                "INVALID_VECTOR",
                "distance exceeds the f32 index score range",
            )
        });
    }
    let distance =
        cognivium_vector_metric::exact_distance(spec, left, right).map_err(metric_error)?;
    let distance = distance as f32;
    if distance.is_finite() {
        Ok(distance)
    } else {
        Err(StableError::new(
            "INVALID_VECTOR",
            "distance exceeds the f32 index score range",
        ))
    }
}

pub fn vector_score_with_spec(spec: VectorMetricSpec, left: &[f32], right: &[f32]) -> Result<f32> {
    let distance = vector_distance_with_spec(spec, left, right)?;
    Ok(if spec.metric == VectorMetric::Cosine {
        1.0 - distance
    } else {
        -distance
    })
}

fn metric_error(error: cognivium_vector_metric::MetricError) -> StableError {
    StableError::new(error.code, error.message)
}

#[derive(Default)]
pub struct AnalyzerRegistry {
    analyzers: RwLock<BTreeMap<ProviderId, Arc<dyn Analyzer>>>,
}

impl std::fmt::Debug for AnalyzerRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.analyzers.read().map_or(0, |values| values.len());
        formatter
            .debug_struct("AnalyzerRegistry")
            .field("analyzer_count", &count)
            .finish()
    }
}

impl AnalyzerRegistry {
    pub fn register(&self, analyzer: Arc<dyn Analyzer>) -> Result<()> {
        let id = analyzer.analyzer_id();
        let mut analyzers = self
            .analyzers
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "analyzer registry lock poisoned"))?;
        if analyzers.insert(id.clone(), analyzer).is_some() {
            return Err(StableError::new(
                "DUPLICATE_ANALYZER",
                format!("analyzer {} is already registered", id.as_str()),
            ));
        }
        Ok(())
    }

    pub fn analyzer(&self, id: &ProviderId) -> Result<Arc<dyn Analyzer>> {
        self.analyzers
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "analyzer registry lock poisoned"))?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("ANALYZER_UNAVAILABLE", id.as_str()))
    }
}

pub trait ArtifactStore: Send + Sync + std::fmt::Debug {
    fn publish(
        &self,
        seed: ArtifactManifestSeed,
        files: BTreeMap<String, Vec<u8>>,
    ) -> Result<ArtifactManifest>;

    fn publish_streaming(
        &self,
        _seed: ArtifactManifestSeed,
        _producer: Box<dyn ArtifactSetProducer>,
    ) -> Result<ArtifactManifest> {
        Err(StableError::new(
            "ARTIFACT_STREAMING_UNSUPPORTED",
            "artifact store does not support streaming publication",
        ))
    }

    fn publish_external(
        &self,
        _seed: ArtifactManifestSeed,
        _source: &mut dyn IndexDeltaSource,
        _plan: ExternalBuildPlan,
        _builder: Box<dyn ExternalIndexBuilder>,
    ) -> Result<ExternalPublishedArtifacts> {
        Err(StableError::new(
            "ARTIFACT_EXTERNAL_BUILD_UNSUPPORTED",
            "artifact store does not support external index builds",
        ))
    }

    fn publish_workspace(
        &self,
        _seed: ArtifactManifestSeed,
        _producer: Box<dyn ArtifactWorkspaceProducer>,
    ) -> Result<ArtifactWorkspacePublishedArtifacts> {
        Err(StableError::new(
            "ARTIFACT_WORKSPACE_UNSUPPORTED",
            "artifact store does not support governed workspace publication",
        ))
    }

    /// Plans the additional, simultaneously retained memory for explicitly
    /// batched final-file durability. Callers must add it to their frozen
    /// build peak and use the same parent account when executing publication.
    fn workspace_sync_memory_bytes(
        &self,
        _plan: ArtifactWorkspacePlan,
        _participants: usize,
    ) -> Result<usize> {
        Err(StableError::new(
            "ARTIFACT_WORKSPACE_SYNC_UNSUPPORTED",
            "artifact store does not support bounded workspace durability",
        ))
    }

    /// Opt-in publication: every final file must complete durability before
    /// Manifest/install. Uses the caller's original memory and write-I/O
    /// account/absolute deadline; never silently falls back to another policy.
    fn publish_workspace_with_sync(
        &self,
        _seed: ArtifactManifestSeed,
        _producer: Box<dyn ArtifactWorkspaceProducer>,
        _memory: &cognivium_common::SharedMemoryBudget,
        _participants: usize,
    ) -> Result<ArtifactWorkspacePublishedArtifacts> {
        Err(StableError::new(
            "ARTIFACT_WORKSPACE_SYNC_UNSUPPORTED",
            "artifact store does not support bounded workspace durability",
        ))
    }

    fn open(&self, key: &ArtifactKey, expected_manifest: &Digest) -> Result<ArtifactSnapshot>;

    fn open_range(
        &self,
        _key: &ArtifactKey,
        _expected_manifest: &Digest,
    ) -> Result<ArtifactRangeSnapshot> {
        Err(StableError::new(
            "ARTIFACT_RANGE_UNSUPPORTED",
            "artifact store does not support verified range snapshots",
        ))
    }

    fn contains(&self, key: &ArtifactKey) -> Result<bool>;

    /// Metadata-only presence under the caller's original cumulative budget.
    /// Unknown stores must not silently fall back to an ungoverned check.
    fn contains_with_budget(
        &self,
        _key: &ArtifactKey,
        _budget: &mut ResourceBudget,
    ) -> Result<bool> {
        Err(StableError::new(
            "ARTIFACT_PRESENCE_UNSUPPORTED",
            "artifact store does not support budgeted presence checks",
        ))
    }

    fn quarantine(&self, key: &ArtifactKey, reason: &str) -> Result<ArtifactQuarantineReceipt>;

    /// Reserves cleanup ownership before publication, without filesystem I/O.
    fn prepare_quarantine(
        &self,
        _key: &ArtifactKey,
    ) -> Result<Box<dyn ArtifactQuarantinePreparation + '_>> {
        Err(StableError::new(
            "ARTIFACT_QUARANTINE_PREPARATION_UNSUPPORTED",
            "artifact store does not support prepaid quarantine",
        ))
    }

    /// Acquires exclusive physical protection and validates the exact bound
    /// Manifest identity under the caller's cumulative budget and deadline.
    fn claim_reclamation(
        &self,
        _key: &ArtifactKey,
        _expected_manifest: &Digest,
        _budget: &mut ResourceBudget,
    ) -> Result<Box<dyn ArtifactReclamationClaim + '_>> {
        Err(StableError::new(
            "ARTIFACT_RECLAMATION_UNSUPPORTED",
            "artifact store does not support bound exclusive reclamation claims",
        ))
    }

    /// Read-only, nonblocking observation of exact bound identity and physical
    /// protection. It reserves no future right; mutation must acquire a claim.
    fn probe_reclamation(
        &self,
        _key: &ArtifactKey,
        _expected_manifest: &Digest,
        _budget: &mut ResourceBudget,
    ) -> Result<ArtifactReclamationAvailability> {
        Err(StableError::new(
            "ARTIFACT_RECLAMATION_PROBE_UNSUPPORTED",
            "artifact store does not support readonly reclamation observation",
        ))
    }

    /// Protects one interrupted publication by its complete frozen seed.
    /// The caller must separately prove it has no durable Catalog reference.
    /// This certifies physical identity only, never Ready or publication proof.
    fn claim_interrupted_publication(
        &self,
        _seed: &ArtifactManifestSeed,
        _budget: &mut ResourceBudget,
    ) -> Result<Box<dyn ArtifactReclamationClaim + '_>> {
        Err(StableError::new(
            "ARTIFACT_PUBLICATION_RECOVERY_UNSUPPORTED",
            "artifact store does not support exact interrupted publication claims",
        ))
    }

    fn sweep_quarantine(&self, before_unix_millis: u64, limit: u32) -> Result<ArtifactSweepReport>;

    /// Creates a charged lifecycle owner. Unsupported adapters must not fall
    /// back to ungoverned traversal or pretend a partial sweep is complete.
    fn begin_quarantine_sweep<'a>(
        &'a self,
        _before_unix_millis: u64,
        _limit: u32,
        _budget: &mut ResourceBudget,
    ) -> Result<Box<dyn ArtifactQuarantineSweep + 'a>> {
        Err(StableError::new(
            "ARTIFACT_QUARANTINE_SWEEP_UNSUPPORTED",
            "artifact store does not support bounded quarantine sweeps",
        ))
    }

    /// Creates an independently owned cursor with the same bounded sweep
    /// semantics. Retained handles must share the original resource domains;
    /// ownership never extends or replaces a captured operation account.
    fn begin_owned_quarantine_sweep(
        &self,
        _before_unix_millis: u64,
        _limit: u32,
        _budget: &mut ResourceBudget,
    ) -> Result<Box<dyn ArtifactQuarantineSweep + 'static>> {
        Err(StableError::new(
            "ARTIFACT_OWNED_QUARANTINE_SWEEP_UNSUPPORTED",
            "artifact store does not support owned bounded quarantine sweeps",
        ))
    }

    /// Single root traversal with bounded batches and busy deferral before
    /// mutation. Ordering is within batches, not globally oldest-first. A late
    /// root error may leave a valid durable prefix, observable via progress.
    fn begin_background_quarantine_sweep(
        &self,
        _before_unix_millis: u64,
        _batch_limit: u32,
        _budget: &mut ResourceBudget,
    ) -> Result<Box<dyn ArtifactQuarantineSweep + 'static>> {
        Err(StableError::new(
            "ARTIFACT_BACKGROUND_QUARANTINE_SWEEP_UNSUPPORTED",
            "artifact store does not support background quarantine cycles",
        ))
    }

    /// Establishes protected two-parent durability before classifying absent
    /// sources. The budget remains exclusively borrowed until the owner drops.
    fn begin_reclamation_recovery<'a>(
        &'a self,
        _budget: &'a mut ResourceBudget,
    ) -> Result<Box<dyn ArtifactReclamationRecovery + 'a>> {
        Err(StableError::new(
            "ARTIFACT_RECLAMATION_RECOVERY_UNSUPPORTED",
            "artifact store does not support protected reclamation recovery",
        ))
    }
}

/// Request-owned candidate eligibility. Errors abort the entire query; false
/// excludes a result without pruning vector-navigation nodes. Implementations
/// must charge their reads/work to the supplied original provider budget.
pub trait CandidateEligibility {
    fn allows(
        &mut self,
        tenant: &TenantId,
        id: &ResourceId,
        budget: &mut ResourceBudget,
    ) -> Result<bool>;

    /// Opt in only when decisions can be made before the provider processes
    /// any of the accepted rows. Ordinary mutable callbacks remain scalar.
    fn supports_batch(&self) -> bool {
        false
    }

    /// Bit i is set iff ids[i] is eligible. A failure rejects the whole query.
    /// Implementations must debit the original shared budget. Providers only
    /// supply nonempty batches of at most ELIGIBILITY_BATCH_SIZE candidates.
    fn allows_batch(
        &mut self,
        _tenant: &TenantId,
        _ids: &[&ResourceId],
        _budget: &mut ResourceBudget,
    ) -> Result<u32> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "candidate filter has no batch implementation",
        ))
    }
}

pub trait Index: Send + Sync + std::fmt::Debug {
    fn descriptor(&self) -> &IndexDescriptor;
    fn watermark(&self) -> IndexWatermark;
    fn search(&self, query: &IndexQuery, budget: &mut ResourceBudget) -> Result<CandidateSet>;
    /// Candidate eligibility is evaluated before provider Top-K truncation.
    /// Unsupported providers fail explicitly, never silently post-filter.
    fn search_filtered(
        &self,
        _query: &IndexQuery,
        _eligibility: &mut dyn CandidateEligibility,
        _budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "provider does not implement candidate eligibility",
        ))
    }

    fn statistics(&self) -> Result<IndexStatistics>;
    fn verify(&self) -> Result<()>;

    /// Returns the first source commit that invalidated a derived generation.
    /// Authoritative and incrementally maintained indexes return `None`.
    fn stale_since(&self) -> Option<CommitSeq> {
        None
    }

    fn graph_analytics(
        &self,
        _query: &GraphAnalyticsQuery,
        _budget: &mut ResourceBudget,
    ) -> Result<GraphAnalyticsResponse> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "index does not support graph analytics",
        ))
    }

    /// Executes a learned-sparse query without encoding vocabulary ordinals or
    /// weights into the generic string-field query representation.
    fn search_sparse(
        &self,
        _query: &sparse::SparseIndexQuery,
        _budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "index does not support learned-sparse search",
        ))
    }

    /// Apply business eligibility before selecting sparse top-K. Never emulate
    /// this by filtering an already truncated page.
    fn search_sparse_filtered(
        &self,
        _query: &sparse::SparseIndexQuery,
        _eligibility: &mut dyn CandidateEligibility,
        _budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "index does not support filtered sparse search",
        ))
    }

    /// Prepare a fixed term set at the current snapshot. Implementations
    /// that cannot maintain an isolated derived representation must refuse.
    fn prepare_sparse<'a>(
        &'a self,
        _query: &sparse::SparseIndexQuery,
        _budget: &mut ResourceBudget,
    ) -> Result<Box<dyn sparse::PreparedSparse + 'a>> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "index does not support sparse preparation",
        ))
    }

    /// Performs an administrative integrity scan under the caller's shared
    /// deadline and I/O budget. Persistent providers should override this to
    /// return [`IndexIntegrityDepth::FullArtifact`] after reading all artifact
    /// bytes and validating their semantic links.
    fn scrub(&self, budget: &mut ResourceBudget) -> Result<IndexScrubReport> {
        budget.check_deadline()?;
        self.verify()?;
        let statistics = self.statistics()?;
        Ok(IndexScrubReport {
            depth: IndexIntegrityDepth::Structural,
            checked_files: 0,
            checked_entries: statistics.entries,
            checked_pages: 0,
            checked_bytes: 0,
        })
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Err(memory::contract_required("index"))
    }
}

pub trait MutableIndex: Index {
    fn apply_memory(&self, _deltas: &[IndexDelta]) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("mutable index"))
    }
    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark>;
    fn apply_sparse_memory(
        &self,
        _commit_seq: CommitSeq,
        _mutations: &[sparse::SparseMutation],
    ) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("mutable sparse index"))
    }
    /// Applies one atomic, commit-ordered learned-sparse delta batch.
    fn apply_sparse(
        &self,
        _commit_seq: CommitSeq,
        _mutations: &[sparse::SparseMutation],
        _budget: &mut ResourceBudget,
    ) -> Result<IndexWatermark> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "mutable index does not support learned-sparse deltas",
        ))
    }
    fn flush(&self) -> Result<IndexWatermark>;
}

pub trait IndexBuilder: Send {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()>;
    /// Ingests typed learned-sparse documents for providers advertising
    /// [`QueryCapability::LearnedSparse`].
    fn ingest_sparse(&mut self, _documents: &[sparse::SparseDocument]) -> Result<()> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "index builder does not support learned-sparse documents",
        ))
    }
    /// Freezes the authority snapshot represented by a typed sparse build.
    /// Document source commits may be older than this watermark, including for
    /// an empty generation, so deriving it from the maximum document commit is
    /// not sufficient.
    fn set_sparse_watermark(&mut self, _watermark: CommitSeq) -> Result<()> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "index builder does not support a learned-sparse snapshot watermark",
        ))
    }
    fn finish(self: Box<Self>) -> Result<IndexBuildOutput>;
}

#[derive(Debug)]
pub struct IndexBuildOutput {
    pub index: Box<dyn MutableIndex>,
    pub artifact_files: BTreeMap<String, Vec<u8>>,
    pub artifact_producer: Option<Box<dyn ArtifactSetProducer>>,
    pub verification: IndexVerificationReport,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct IndexVerificationReport {
    pub checked_files: u32,
    pub checked_entries: u64,
    pub exact_samples: u32,
    pub recall_at_k: Option<f32>,
    pub recall_k: Option<u32>,
}

pub trait IndexProvider: Send + Sync {
    fn provider_id(&self) -> ProviderId;
    fn capabilities(&self) -> CapabilitySet;
    /// Format selected for newly built generations. Existing generations may
    /// remain readable through `capabilities_for_format`.
    fn preferred_format(&self) -> FormatVersion {
        FormatVersion { major: 1, minor: 0 }
    }
    /// Capabilities durably encoded in a descriptor for one artifact format.
    fn capabilities_for_format(&self, format: FormatVersion) -> Result<CapabilitySet> {
        if format != self.preferred_format() {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "index provider does not support the requested artifact format",
            ));
        }
        Ok(self.capabilities())
    }
    fn build_mode(&self) -> IndexBuildMode {
        IndexBuildMode::Buffered
    }
    fn artifact_open_mode(&self) -> ArtifactOpenMode {
        ArtifactOpenMode::Eager
    }
    fn validate(&self, config: &[u8]) -> Result<Digest>;
    /// Temporary memory needed to calculate the buffered build plan.
    /// The runtime reserves this from its existing parent before planning.
    fn build_planning_memory(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
        _deltas: &[IndexDelta],
    ) -> Result<Option<memory::IndexMemoryEstimate>> {
        Ok(None)
    }
    fn build_memory(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
        _deltas: &[IndexDelta],
    ) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("index provider build"))
    }
    fn build_sparse_memory(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
        _documents: &[sparse::SparseDocument],
    ) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("sparse index provider build"))
    }
    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>>;

    fn external_build_plan(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
        _source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildPlan> {
        Err(StableError::new(
            "UNSUPPORTED_EXTERNAL_BUILD",
            "provider does not support external index builds",
        ))
    }

    fn create_external_profiler(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
    ) -> Result<Option<Box<dyn ExternalBuildProfiler>>> {
        Ok(None)
    }

    fn external_build_plan_with_projection(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
        projection: Option<&ExternalBuildProjection>,
    ) -> Result<ExternalBuildPlan> {
        if projection.is_some() {
            return Err(StableError::new(
                "UNSUPPORTED_EXTERNAL_PROJECTION",
                "provider does not support profiled external build plans",
            ));
        }
        self.external_build_plan(descriptor, normalized_config, source)
    }

    fn create_external(
        &self,
        _descriptor: IndexDescriptor,
        _normalized_config: &[u8],
        _plan: ExternalBuildPlan,
    ) -> Result<Box<dyn ExternalIndexBuilder>> {
        Err(StableError::new(
            "UNSUPPORTED_EXTERNAL_BUILD",
            "provider does not support external index builds",
        ))
    }

    fn open(
        &self,
        _descriptor: IndexDescriptor,
        _normalized_config: &[u8],
        _artifact: ArtifactSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        Err(StableError::new(
            "UNSUPPORTED_PERSISTENCE",
            "provider does not support persistent artifacts",
        ))
    }

    fn open_memory(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
        _artifact: &ArtifactSnapshot,
    ) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("index provider open"))
    }

    fn open_range(
        &self,
        _descriptor: IndexDescriptor,
        _normalized_config: &[u8],
        _artifact: ArtifactRangeSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        Err(StableError::new(
            "UNSUPPORTED_RANGE_PERSISTENCE",
            "provider does not support verified range artifacts",
        ))
    }

    fn open_range_memory(
        &self,
        _descriptor: &IndexDescriptor,
        _normalized_config: &[u8],
        _artifact: &ArtifactRangeSnapshot,
    ) -> Result<memory::IndexMemoryEstimate> {
        Err(memory::contract_required("index provider range open"))
    }
}

#[derive(Default)]
pub struct IndexRegistry {
    providers: RwLock<BTreeMap<ProviderId, Arc<dyn IndexProvider>>>,
}

impl std::fmt::Debug for IndexRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.providers.read().map_or(0, |providers| providers.len());
        formatter
            .debug_struct("IndexRegistry")
            .field("provider_count", &count)
            .finish()
    }
}

impl IndexRegistry {
    pub fn register(&self, provider: Arc<dyn IndexProvider>) -> Result<()> {
        let id = provider.provider_id();
        let mut providers = self
            .providers
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "index registry lock poisoned"))?;
        if providers.insert(id.clone(), provider).is_some() {
            return Err(StableError::new(
                "DUPLICATE_PROVIDER",
                format!("provider {} is already registered", id.as_str()),
            ));
        }
        Ok(())
    }

    pub fn provider(&self, id: &ProviderId) -> Result<Arc<dyn IndexProvider>> {
        self.providers
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "index registry lock poisoned"))?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("PROVIDER_UNAVAILABLE", id.as_str()))
    }

    pub fn provider_ids(&self) -> Result<Vec<ProviderId>> {
        Ok(self
            .providers
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "index registry lock poisoned"))?
            .keys()
            .cloned()
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;

    use super::*;

    #[derive(Debug)]
    struct StubAnalyzer(ProviderId);

    impl Analyzer for StubAnalyzer {
        fn analyzer_id(&self) -> ProviderId {
            self.0.clone()
        }

        fn version(&self) -> FormatVersion {
            FormatVersion { major: 1, minor: 0 }
        }

        fn config_digest(&self) -> Digest {
            Digest::blake3(b"stub")
        }

        fn analyze(&self, _text: &str) -> Result<Vec<AnalyzedToken>> {
            Ok(Vec::new())
        }
    }

    struct StubProvider(ProviderId);
    impl IndexProvider for StubProvider {
        fn provider_id(&self) -> ProviderId {
            self.0.clone()
        }
        fn capabilities(&self) -> CapabilitySet {
            CapabilitySet {
                queries: BTreeSet::new(),
                consistency: ConsistencyCapability::Synchronous,
                supports_pre_filter: false,
                supports_delete: false,
            }
        }
        fn validate(&self, config: &[u8]) -> Result<Digest> {
            Ok(Digest::blake3(config))
        }
        fn create(
            &self,
            _descriptor: IndexDescriptor,
            _normalized_config: &[u8],
        ) -> Result<Box<dyn IndexBuilder>> {
            Err(StableError::new("NOT_IMPLEMENTED", "stub"))
        }
    }

    #[derive(Debug)]
    struct SparseDefaultIndex(IndexDescriptor);

    impl Index for SparseDefaultIndex {
        fn descriptor(&self) -> &IndexDescriptor {
            &self.0
        }

        fn watermark(&self) -> IndexWatermark {
            IndexWatermark {
                base_seq: CommitSeq(1),
                delta_seq: CommitSeq(1),
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            }
        }

        fn search(
            &self,
            _query: &IndexQuery,
            _budget: &mut ResourceBudget,
        ) -> Result<CandidateSet> {
            Err(StableError::new("UNSUPPORTED_CAPABILITY", "stub"))
        }

        fn statistics(&self) -> Result<IndexStatistics> {
            Ok(IndexStatistics {
                entries: 0,
                bytes: 0,
                watermark: self.watermark(),
            })
        }

        fn verify(&self) -> Result<()> {
            Ok(())
        }
    }

    impl MutableIndex for SparseDefaultIndex {
        fn apply(&self, _deltas: &[IndexDelta]) -> Result<IndexWatermark> {
            Ok(self.watermark())
        }

        fn flush(&self) -> Result<IndexWatermark> {
            Ok(self.watermark())
        }
    }

    struct SparseDefaultBuilder;

    impl IndexBuilder for SparseDefaultBuilder {
        fn ingest(&mut self, _deltas: &[IndexDelta]) -> Result<()> {
            Ok(())
        }

        fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
            Err(StableError::new("NOT_IMPLEMENTED", "stub"))
        }
    }

    fn sparse_default_descriptor() -> IndexDescriptor {
        IndexDescriptor {
            id: IndexId::parse("sparse-default").unwrap(),
            provider: ProviderId::parse("sparse-default").unwrap(),
            domain: Domain::Resource,
            capabilities: CapabilitySet {
                queries: BTreeSet::new(),
                consistency: ConsistencyCapability::Synchronous,
                supports_pre_filter: false,
                supports_delete: false,
            },
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: Digest::blake3(b"config"),
        }
    }

    #[test]
    fn registry_rejects_duplicate_provider_ids() {
        let registry = IndexRegistry::default();
        let id = ProviderId::parse("test.provider").unwrap();
        registry
            .register(Arc::new(StubProvider(id.clone())))
            .unwrap();
        assert!(registry.register(Arc::new(StubProvider(id))).is_err());
    }

    #[test]
    fn learned_sparse_spi_defaults_fail_closed() {
        let index = SparseDefaultIndex(sparse_default_descriptor());
        let identity = sparse::SparseModelIdentity {
            provider_id: ProviderId::parse("sparse-default").unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            revision: "fixture-v1".into(),
            model_digest: Digest::blake3(b"model"),
            tokenizer_digest: Digest::blake3(b"tokenizer"),
            vocabulary_digest: Digest::blake3(b"vocabulary"),
            pipeline_digest: Digest::blake3(b"fixture-pipeline"),
            vocabulary_size: 8,
            output_transform: sparse::SparseOutputTransform::SpladeMaxLog1pRelu,
        };
        let query = sparse::SparseIndexQuery {
            tenant: TenantId::parse("tenant-a").unwrap(),
            embedding: sparse::SparseEmbedding {
                identity,
                entries: Vec::new(),
                usage: sparse::SparseInferenceUsage::default(),
            },
            limit: 1,
            snapshot: CommitSeq(1),
        };
        let mut budget = ResourceBudget::new(1, 0, Deadline::after(Duration::from_secs(1)));
        assert_eq!(
            index.search_sparse(&query, &mut budget).unwrap_err().code,
            "UNSUPPORTED_CAPABILITY"
        );
        assert_eq!(
            index
                .apply_sparse(CommitSeq(2), &[], &mut budget)
                .unwrap_err()
                .code,
            "UNSUPPORTED_CAPABILITY"
        );
        assert_eq!(
            SparseDefaultBuilder.ingest_sparse(&[]).unwrap_err().code,
            "UNSUPPORTED_CAPABILITY"
        );
    }

    #[test]
    fn analyzer_registry_rejects_duplicate_ids_and_missing_lookup() {
        let registry = AnalyzerRegistry::default();
        let id = ProviderId::parse("test.analyzer").unwrap();
        registry
            .register(Arc::new(StubAnalyzer(id.clone())))
            .unwrap();
        assert_eq!(registry.analyzer(&id).unwrap().analyzer_id(), id);
        assert_eq!(
            registry
                .register(Arc::new(StubAnalyzer(id)))
                .unwrap_err()
                .code,
            "DUPLICATE_ANALYZER"
        );
        assert_eq!(
            registry
                .analyzer(&ProviderId::parse("missing").unwrap())
                .unwrap_err()
                .code,
            "ANALYZER_UNAVAILABLE"
        );
    }

    #[test]
    fn analyzer_output_shape_rejects_distinct_underreport_and_empty_mismatch() {
        AnalyzerOutputShape {
            token_count: 3,
            token_term_bytes: 12,
            maximum_term_bytes: 6,
            distinct_term_count_upper_bound: 2,
            distinct_term_bytes_upper_bound: 9,
        }
        .validate()
        .unwrap();
        for invalid in [
            AnalyzerOutputShape {
                token_count: 1,
                token_term_bytes: 4,
                maximum_term_bytes: 4,
                distinct_term_count_upper_bound: 0,
                distinct_term_bytes_upper_bound: 0,
            },
            AnalyzerOutputShape {
                token_count: 2,
                token_term_bytes: 4,
                maximum_term_bytes: 3,
                distinct_term_count_upper_bound: 1,
                distinct_term_bytes_upper_bound: 2,
            },
            AnalyzerOutputShape {
                token_count: 0,
                token_term_bytes: 0,
                maximum_term_bytes: 0,
                distinct_term_count_upper_bound: 1,
                distinct_term_bytes_upper_bound: 1,
            },
        ] {
            assert_eq!(
                invalid.validate().unwrap_err().code,
                "ANALYZER_OUTPUT_SHAPE"
            );
        }
    }

    #[test]
    fn vector_distance_has_stable_metric_and_numeric_guards() {
        assert_eq!(
            vector_distance(VectorMetric::Cosine, &[1.0, 0.0], &[1.0, 0.0]).unwrap(),
            0.0
        );
        assert_eq!(
            vector_distance(VectorMetric::Cosine, &[1.0, 0.0], &[-1.0, 0.0]).unwrap(),
            2.0
        );
        assert_eq!(
            vector_distance(VectorMetric::L2, &[0.0, 0.0], &[3.0, 4.0]).unwrap(),
            5.0
        );
        assert_eq!(
            vector_distance(VectorMetric::L2Squared, &[0.0, 0.0], &[3.0, 4.0]).unwrap(),
            25.0
        );
        assert_eq!(
            vector_distance(VectorMetric::InnerProduct, &[1.0, 2.0], &[4.0, 6.0]).unwrap(),
            -16.0
        );
        assert_eq!(
            vector_score_with_spec(
                VectorMetricSpec::canonical(VectorMetric::InnerProduct),
                &[1.0, 2.0],
                &[4.0, 6.0],
            )
            .unwrap(),
            16.0
        );
        assert_eq!(
            vector_distance(VectorMetric::L2, &[f32::MAX], &[-f32::MAX])
                .unwrap_err()
                .code,
            "INVALID_VECTOR"
        );
        assert_eq!(
            vector_distance(VectorMetric::Cosine, &[0.0], &[0.0])
                .unwrap_err()
                .code,
            "INVALID_VECTOR"
        );
    }
}
