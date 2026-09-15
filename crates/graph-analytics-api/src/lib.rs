#![forbid(unsafe_code)]

mod access;
mod graph;
mod model;
mod registry;
mod sink;

pub use access::{
    AdjacencySlice, AdjacencyVisitor, GraphAccess, GraphDirection, GraphNeighborBatch,
    GraphOrdinalRange, GraphReadBudget, GraphReadReceipt,
};
pub use graph::{GraphProjection, GraphVertex};
pub use model::{
    AlgorithmDescriptor, AnalyticsOutput, AnalyticsRequest, AnalyticsResultRow, CentralityKind,
    CentralityMode, CommunityConfig, ExecutionMetadata, GraphAnalyticsQuery,
    GraphAnalyticsResponse, KernelExecution, Membership, PageRankConfig,
    PersonalizedPageRankRequest, Score, SeedWeight, SimilarityMetric, SimilarityPair,
    SimilarityRequest,
};
pub use registry::{GraphAnalyticsKernel, GraphAnalyticsRegistry};
pub use sink::{
    ResultSink, ResultSinkReceipt, ResultStreamDeclaration, ResultStreamKind, SimilarityResult,
};
