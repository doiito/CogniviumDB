use cognivium_common::Digest;
use cognivium_types::{CommitSeq, Generation, ProviderId, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct AlgorithmDescriptor {
    pub id: ProviderId,
    pub major: u16,
    pub minor: u16,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct PageRankConfig {
    pub damping: f64,
    pub tolerance: f64,
    pub max_iterations: u32,
}

impl Default for PageRankConfig {
    fn default() -> Self {
        Self {
            damping: 0.85,
            tolerance: 1.0e-10,
            max_iterations: 256,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct SeedWeight {
    pub ordinal: u32,
    pub weight: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PersonalizedPageRankRequest {
    pub config: PageRankConfig,
    pub seeds: Vec<SeedWeight>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct CommunityConfig {
    pub resolution: f64,
    pub tolerance: f64,
    pub max_local_passes: u32,
    pub max_levels: u16,
    pub seed: u64,
}

impl Default for CommunityConfig {
    fn default() -> Self {
        Self {
            resolution: 1.0,
            tolerance: 1.0e-10,
            max_local_passes: 64,
            max_levels: 32,
            seed: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CentralityKind {
    InDegree,
    OutDegree,
    TotalDegree,
    HarmonicCloseness,
    Betweenness,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CentralityMode {
    Exact,
    Sampled { sample_count: u32, seed: u64 },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SimilarityMetric {
    Jaccard,
    Cosine,
    AdamicAdar,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct SimilarityPair {
    pub left: u32,
    pub right: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SimilarityRequest {
    pub metric: SimilarityMetric,
    pub pairs: Vec<SimilarityPair>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "algorithm", rename_all = "snake_case")]
pub enum AnalyticsRequest {
    PageRank(PageRankConfig),
    PersonalizedPageRank(PersonalizedPageRankRequest),
    WeaklyConnectedComponents,
    Louvain(CommunityConfig),
    Leiden(CommunityConfig),
    Centrality {
        kind: CentralityKind,
        mode: CentralityMode,
    },
    Similarity(SimilarityRequest),
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct Score {
    pub ordinal: u32,
    pub value: f64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct Membership {
    pub ordinal: u32,
    pub community: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", content = "values", rename_all = "snake_case")]
pub enum AnalyticsOutput {
    Scores(Vec<Score>),
    Memberships(Vec<Membership>),
    Similarities(Vec<f64>),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct KernelExecution {
    pub output: AnalyticsOutput,
    pub iterations: u32,
    pub converged: bool,
    pub approximate: bool,
    pub processed_vertices: u64,
    pub processed_edges: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExecutionMetadata {
    pub algorithm: AlgorithmDescriptor,
    pub source_snapshot: CommitSeq,
    pub source_generation: Generation,
    pub config_digest: Digest,
    pub seed: Option<u64>,
    pub iterations: u32,
    pub converged: bool,
    pub approximate: bool,
    pub processed_vertices: u64,
    pub processed_edges: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GraphAnalyticsQuery {
    pub tenant: TenantId,
    pub job_id: String,
    pub offset: u64,
    pub limit: u32,
    pub expected_source_snapshot: Option<CommitSeq>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AnalyticsResultRow {
    Score {
        vertex: ResourceId,
        value: f64,
    },
    Membership {
        vertex: ResourceId,
        community: ResourceId,
    },
    Similarity {
        left: ResourceId,
        right: ResourceId,
        value: f64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GraphAnalyticsResponse {
    pub result_generation: Generation,
    pub metadata: ExecutionMetadata,
    pub rows: Vec<AnalyticsResultRow>,
    pub next_offset: Option<u64>,
    pub stale: bool,
}
