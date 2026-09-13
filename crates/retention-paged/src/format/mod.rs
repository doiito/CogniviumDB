mod bytes;
mod data;
mod data_reader;
mod key;
mod page;
mod record;
mod tree_build;
mod tree_file;
mod tree_node;
mod tree_reader;
mod tree_scrub;

pub use data::{
    DataConfig, DataHeader, DataPageLocator, DataPlan, DataStreamEmitter, inspect_data_header,
    plan_data,
};
pub use data_reader::{
    DataIndex, DataReadLimits, DataReadReceipt, DataReadSession, MAX_COALESCED_DATA_BYTES,
    MAX_COALESCED_DATA_PAGES,
};
pub use key::{RetentionKey, RetentionTable};
pub(crate) use key::{
    encode_relationship_prefix, encode_schedule_deadline_prefix, encode_tenant_prefix,
};
pub use page::{DecodedPage, PageLimits, decode_page, encode_page};
pub use record::{ChunkValue, ClaimValue, EvidenceValue, RetentionRecord, ScheduleValue};
pub use tree_file::{
    TreeConfig, TreeHeader, TreePlan, TreeStreamEmitter, inspect_tree_header, plan_tree,
};
pub use tree_node::{NodeLimits, RouteEntry, TreeNode, decode_tree_node, encode_tree_node};
pub use tree_reader::{
    TreeIndex, TreeLeafCursor, TreeReadLimits, TreeReadReceipt, TreeReadSession,
};
pub use tree_scrub::{
    RetentionFilePairScrubReport, RetentionScrubConfig, scrub_retention_files,
    scrub_retention_files_with_visitor,
};

use cognivium_common::StableError;

pub const MAX_STRING_BYTES: usize = 4_096;
pub const MAX_KEY_BYTES: usize = 32 * 1_024;
pub const MAX_VALUE_BYTES: usize = 16 * 1_024;

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_LIMIT", message)
}

#[cfg(test)]
mod data_reader_tests;
#[cfg(test)]
mod data_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tree_file_tests;
#[cfg(test)]
mod tree_node_tests;
#[cfg(test)]
mod tree_reader_tests;
#[cfg(test)]
mod tree_scrub_tests;
