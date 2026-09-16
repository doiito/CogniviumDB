#![forbid(unsafe_code)]

mod client;
mod config;
mod error;
mod headers;
mod mirror;

pub use client::{EncodedReplicationPage, RemoteSourceStatus, ReplicationHttpClient};
pub use config::{ReplicationHttpConfig, ReplicationHttpConfigBuilder};
pub use error::{ReplicationHttpError, ServerFailure, TransportFailure};
pub use mirror::ReplicationMirrorError;

pub const PROTOCOL_VERSION: &str = "1";
pub const PROTOCOL_VERSION_HEADER: &str = "x-cognivium-protocol-version";
