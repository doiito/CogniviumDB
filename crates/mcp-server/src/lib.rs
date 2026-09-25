#![forbid(unsafe_code)]

pub mod adapter;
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
pub use server::CogniviumMcpServer;
