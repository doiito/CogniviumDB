#![forbid(unsafe_code)]

mod admission;
mod governance;
mod json_frame;
mod lifetime;
mod memory_feedback_adjudication;
mod query_audit_read;
mod retention_catch_up;
mod retention_contract;
mod retention_read;
mod retention_reclamation;
mod retention_scrub;
mod retention_switch;
mod retention_write;

#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;

pub mod adapter;
pub mod approval;
pub mod audit;
pub mod capabilities;
pub mod config;
pub mod framing;
pub mod server;
pub mod validation;

pub use adapter::CogniviumAdapter;
pub use capabilities::{CapabilityCatalog, MCP_PROTOCOL_REVISION};
pub use config::{Cli, McpConfig};
pub use framing::BoundedLineReader;
pub use json_frame::StrictJsonLineReader;
pub use lifetime::ConnectionLifetime;
pub use server::CogniviumMcpServer;
