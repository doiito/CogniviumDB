use cognivium_common::{Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOperation {
    Put,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalRow {
    pub resource_id: ResourceId,
    pub commit_seq: CommitSeq,
    pub type_url: String,
    pub schema_version: u32,
    pub operation: RowOperation,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnarLimits {
    pub row_group_rows: usize,
    pub max_rows: usize,
    pub max_row_groups: usize,
    pub max_cached_row_groups: usize,
    pub max_cached_row_group_bytes: usize,
    pub max_row_group_bytes: usize,
    pub max_resource_id_bytes: usize,
    pub max_type_url_bytes: usize,
    pub max_payload_bytes: usize,
    pub max_total_payload_bytes: usize,
    pub max_segment_bytes: usize,
}

impl Default for ColumnarLimits {
    fn default() -> Self {
        Self {
            row_group_rows: 2_048,
            max_rows: 10_000_000,
            max_row_groups: 100_000,
            max_cached_row_groups: 64,
            max_cached_row_group_bytes: 64 * 1024 * 1024,
            max_row_group_bytes: 128 * 1024 * 1024,
            max_resource_id_bytes: 4_096,
            max_type_url_bytes: 4_096,
            max_payload_bytes: 64 * 1024 * 1024,
            max_total_payload_bytes: 8 * 1024 * 1024 * 1024,
            max_segment_bytes: 16 * 1024 * 1024 * 1024,
        }
    }
}

impl ColumnarLimits {
    pub fn validate(&self) -> Result<()> {
        if self.row_group_rows == 0
            || self.row_group_rows > u32::MAX as usize
            || self.max_rows == 0
            || self.max_row_groups == 0
            || self.max_cached_row_groups == 0
            || self.max_cached_row_groups > self.max_row_groups
            || self.max_cached_row_group_bytes == 0
            || self.max_cached_row_group_bytes > self.max_segment_bytes
            || self.max_row_group_bytes == 0
            || self.max_row_group_bytes > self.max_segment_bytes
            || self.max_resource_id_bytes == 0
            || self.max_type_url_bytes == 0
            || self.max_payload_bytes == 0
            || self.max_total_payload_bytes == 0
            || self.max_segment_bytes == 0
            || self.max_payload_bytes > self.max_total_payload_bytes
        {
            return Err(StableError::new(
                "INVALID_COLUMNAR_LIMITS",
                "columnar segment resource limits are invalid",
            ));
        }
        Ok(())
    }

    pub fn validate_row(&self, row: &PhysicalRow) -> Result<()> {
        if row.resource_id.as_str().len() > self.max_resource_id_bytes
            || row.type_url.trim().is_empty()
            || row.type_url.len() > self.max_type_url_bytes
            || row.schema_version == 0
            || row.payload.len() > self.max_payload_bytes
            || row.operation == RowOperation::Delete && !row.payload.is_empty()
        {
            return Err(StableError::new(
                "INVALID_COLUMNAR_ROW",
                "columnar row identity, type, schema, operation or payload is invalid",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GroupMetadata {
    pub offset: usize,
    pub length: usize,
    pub first_row: usize,
    pub row_count: usize,
    pub min_commit: CommitSeq,
    pub max_commit: CommitSeq,
    pub min_id: String,
    pub max_id: String,
}
