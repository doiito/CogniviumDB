//! Algorithm-independent identity encoding for the four logical retention tables.
//! Page layout, trees, compression and file locations do not belong to this module.

mod key;
mod record;
#[doc(hidden)]
pub mod wire;

pub use key::{
    RetentionKey, RetentionTable, encode_relationship_prefix, encode_schedule_deadline_prefix,
    encode_tenant_prefix,
};
pub use record::{ChunkValue, ClaimValue, EvidenceValue, RetentionRecord, ScheduleValue};

use cognivium_common::StableError;

pub const MAX_STRING_BYTES: usize = 4_096;
pub const MAX_KEY_BYTES: usize = 32 * 1_024;
pub const MAX_VALUE_BYTES: usize = 16 * 1_024;

// Preserve the established observable error codes during the module migration.
fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_LIMIT", message)
}

#[cfg(test)]
mod tests;
