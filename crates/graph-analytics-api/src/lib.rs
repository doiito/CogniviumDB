#![forbid(unsafe_code)]

mod graph;
mod model;
mod registry;

pub use graph::{GraphProjection, GraphVertex};
pub use model::{
    AlgorithmDescriptor, AnalyticsOutput, AnalyticsRequest, AnalyticsResultRow, CentralityKind,
    CentralityMode, CommunityConfig, ExecutionMetadata, GraphAnalyticsQuery,
    GraphAnalyticsResponse, KernelExecution, Membership, PageRankConfig,
    PersonalizedPageRankRequest, Score, SeedWeight, SimilarityMetric, SimilarityPair,
    SimilarityRequest,
};
pub use registry::{GraphAnalyticsKernel, GraphAnalyticsRegistry};
