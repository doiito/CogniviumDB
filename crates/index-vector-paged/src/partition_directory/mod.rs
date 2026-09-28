//! Immutable `(tenant, partition ordinal)` routing for locality-ordered vector data.

mod file;
mod format;
mod plan;
mod reader;
mod scrub;
mod writer;

use std::cmp::Ordering;

use cognivium_common::{Result, StableError};
use cognivium_types::TenantId;

pub use file::{
    PARTITION_DIRECTORY_FILE_HEADER_BYTES, PartitionDirectoryFileHeader,
    PartitionDirectoryFileIdentity, PartitionDirectoryFileSummary,
    build_empty_partition_directory_file, decode_partition_directory_file_header,
    encode_partition_directory_file_header, inspect_partition_directory_file_header,
};
pub use format::{
    EncodedPartitionDirectoryNode, PartitionDirectoryChild, PartitionDirectoryNode,
    PartitionDirectoryNodeEntry, PartitionDirectoryNodeKind, decode_partition_directory_node,
    encode_partition_directory_internal, encode_partition_directory_leaf,
};
pub use plan::{
    PartitionDirectoryBuildPlan, PartitionDirectoryBuildShape, plan_partition_directory_build,
};
pub use reader::{
    PartitionDirectoryIndex, PartitionDirectoryMetrics, PartitionDirectoryMetricsSnapshot,
};
pub use scrub::PartitionDirectoryStructuralScrubReport;
pub(crate) use scrub::structural_scrub_memory_upper_bound as partition_directory_scrub_memory_upper_bound;
pub use writer::{
    PartitionDirectoryStreamOutput, PartitionDirectoryStreamWriter, build_partition_directory_file,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PartitionDirectoryKey {
    pub tenant: TenantId,
    pub partition_ordinal: u32,
}

impl PartitionDirectoryKey {
    pub fn new(tenant: TenantId, partition_ordinal: u32) -> Self {
        Self {
            tenant,
            partition_ordinal,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.tenant.as_str().len() > crate::config::MAX_STRING_BYTES {
            return Err(limit(
                "partition-directory tenant exceeds the configured string limit",
            ));
        }
        Ok(())
    }
}

impl Ord for PartitionDirectoryKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.tenant
            .as_str()
            .cmp(other.tenant.as_str())
            .then_with(|| self.partition_ordinal.cmp(&other.partition_ordinal))
    }
}

impl PartialOrd for PartitionDirectoryKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionRange {
    pub record_count: u64,
    pub fp32_offset: u64,
    pub fp32_bytes: u64,
    pub fp32_page_count: u32,
    pub fp32_first_page_crc32: u32,
    pub quant_offset: u64,
    pub quant_bytes: u64,
    pub quant_page_count: u32,
    pub quant_first_page_crc32: u32,
}

impl PartitionRange {
    pub fn validate(
        self,
        key: &PartitionDirectoryKey,
        identity: PartitionDirectoryFileIdentity,
    ) -> Result<Self> {
        key.validate()?;
        let fp32_end = self
            .fp32_offset
            .checked_add(self.fp32_bytes)
            .ok_or_else(|| corrupt("partition-directory FP32 range overflows"))?;
        let quant_end = self
            .quant_offset
            .checked_add(self.quant_bytes)
            .ok_or_else(|| corrupt("partition-directory quantized range overflows"))?;
        if key.partition_ordinal >= identity.partition_count
            || self.record_count == 0
            || self.fp32_bytes == 0
            || self.fp32_page_count == 0
            || self.quant_bytes == 0
            || self.quant_page_count == 0
            || self.fp32_offset < u64::from(identity.fp32_data_header_bytes)
            || self.quant_offset < u64::from(identity.quant_data_header_bytes)
            || fp32_end > identity.fp32_data_file_bytes
            || quant_end > identity.quant_data_file_bytes
        {
            return Err(corrupt(
                "partition-directory range is outside its bound data file",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDirectoryRecord {
    pub key: PartitionDirectoryKey,
    pub range: PartitionRange,
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_DIRECTORY_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_DIRECTORY_LIMIT", message)
}

#[cfg(test)]
mod tests;
