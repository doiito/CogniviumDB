#![forbid(unsafe_code)]

mod client;
mod config;
mod endpoint;
mod error;
mod operations;
mod retention_catch_up;
mod retention_contract;
mod retention_endpoint;
mod retention_read;
mod retention_reclamation;
mod retention_scrub;
mod retention_write;
mod semantic_export;
mod tls;
mod transport;

pub use client::{ApiResponse, Client, RequestOptions};
pub use config::{ClientConfig, ClientConfigBuilder};
pub use endpoint::{Endpoint, HttpMethod};
pub use error::{ClientError, ServerError, TransportFailure};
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
pub use semantic_export::{SemanticExport, SemanticExportFormat, SemanticExportOptions};
pub use transport::{
    Transport, TransportFuture, TransportHeader, TransportRequest, TransportResponse,
};

pub const PROTOCOL_VERSION: &str = "1";
pub const PROTOCOL_VERSION_HEADER: &str = "x-cognivium-protocol-version";
