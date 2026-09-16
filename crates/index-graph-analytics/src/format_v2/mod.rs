mod bytes;
pub(crate) mod envelope;
pub(crate) mod extent;
pub(crate) mod file;
pub(crate) mod page;
pub(crate) mod results;
pub(crate) mod topology;
pub(crate) mod vertices;
pub(crate) mod weighted;

use cognivium_common::StableError;

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_V2_CORRUPT", message)
}

pub(crate) fn incompatible(message: impl Into<String>) -> StableError {
    StableError::new("INCOMPATIBLE_FORMAT", message)
}

pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}
