#![forbid(unsafe_code)]

pub mod api;
pub mod engine;
pub mod error;
pub mod model;
pub mod retrieval;
pub mod wal;

pub use engine::{Database, DatabaseConfig};
pub use error::{Error, Result};
