#![forbid(unsafe_code)]

mod client;
mod config;
mod error;
mod headers;
mod mirror;
mod repair_extent;

pub use client::{EncodedReplicationPage, RemoteSourceStatus, ReplicationHttpClient};
pub use config::{ReplicationHttpConfig, ReplicationHttpConfigBuilder};
pub use error::{ReplicationHttpError, ServerFailure, TransportFailure};
pub use mirror::ReplicationMirrorError;
pub use repair_extent::{
    HttpGenerationRepairExtentSource, MAX_REPAIR_REQUEST_BYTES, MAX_REPAIR_TIMEOUT_MILLIS,
    REPAIR_BODY_DIGEST_HEADER, REPAIR_EXTENT_CONTENT_TYPE, REPAIR_REQUEST_DIGEST_HEADER,
    RepairExtentWireRequest,
};

pub const PROTOCOL_VERSION: &str = "1";
pub const PROTOCOL_VERSION_HEADER: &str = "x-cognivium-protocol-version";
