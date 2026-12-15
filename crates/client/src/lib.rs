#![forbid(unsafe_code)]

mod client;
mod config;
mod endpoint;
mod error;
mod grpc;
mod grpc_codec;
mod operations;
mod query_audit_read;
mod request_context;
mod retention_catch_up;
mod retention_contract;
mod retention_endpoint;
mod retention_read;
mod retention_reclamation;
mod retention_scrub;
mod retention_write;
mod schema_page;
mod semantic_export;
mod semantic_page;
mod tls;
mod transport;

pub use client::{ApiResponse, Client, RequestOptions};
pub use config::{ClientConfig, ClientConfigBuilder};
pub use endpoint::{Endpoint, HttpMethod};
pub use error::{ClientError, GrpcServerError, GrpcStatus, ServerError, TransportFailure};
pub use grpc::{GrpcPageStream, GrpcQueryClient};
pub use grpc_codec::{
    GRPC_QUERY_PROTO_SHA256, GrpcClientOptions, GrpcQueryExecution, GrpcQueryPage,
    GrpcStreamOptions,
};
pub use query_audit_read::{
    QueryAuditEvent, QueryAuditPage, QueryAuditPublication, QueryAuditReadEntry,
    QueryAuditReadPage, QueryAuditReadRequest, QueryAuditRuleStamp,
};
pub use request_context::RequestContext;
pub use retention_catch_up::{
    RetentionCatchUpCancelled, RetentionCatchUpRequest, RetentionCatchUpResponse,
    RetentionCatchUpSessionId, RetentionCatchUpSessionRequest, RetentionCatchUpSessionResponse,
    RetentionCatchUpSessionSwitchRequest,
};
pub use retention_read::{
    RetentionCatalogContinuation, RetentionGenerationMetadata, RetentionGenerationsRequest,
    RetentionGenerationsResponse, RetentionHealthResponse, RetentionLifecycleState,
    RetentionReadRequest, RetentionReadRuntimePhase, encode_retention_continuation,
};
pub use retention_reclamation::{
    RetentionDiscardFailedRequest, RetentionReclaimRequest, RetentionReclamationContinuation,
    RetentionReclamationDisposition, RetentionReclamationPlanRequest,
    RetentionReclamationPlanResponse, RetentionReclamationPlanRow, RetentionTerminalHttpResponse,
    RetentionTerminalKind, RetentionTerminalProgress, RetentionTerminalResponse,
    encode_retention_reclamation_continuation,
};
pub use retention_scrub::{
    RetentionInspectionLimits, RetentionScrubRequest, RetentionScrubResponse, RetentionScrubScope,
};
pub use retention_write::{
    RetentionBuildIoProgress, RetentionBuildProgressResponse, RetentionBuildRequest,
    RetentionFailRequest, RetentionRegisterRequest, RetentionSwitchBody, RetentionSwitchLimits,
    RetentionWriteResponse,
};
pub use schema_page::{SchemaCatalogKind, SchemaCatalogPage, SchemaPageRequest};
pub use semantic_export::{SemanticExport, SemanticExportFormat, SemanticExportOptions};
pub use semantic_page::{
    ProjectionRowsPage, ProjectionRowsPageRequest, SemanticDerivedPage, SemanticDerivedPageRequest,
};
pub use transport::{
    Transport, TransportFuture, TransportHeader, TransportRequest, TransportResponse,
};

pub const PROTOCOL_VERSION: &str = "1";
pub const PROTOCOL_VERSION_HEADER: &str = "x-cognivium-protocol-version";
