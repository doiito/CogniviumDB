use std::ops::Range;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_page_codec::CompressionProbeKey;
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOperation {
    Put,
    Delete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadCompression {
    Raw,
    AdaptiveZstdLevel1,
    AdaptiveLz4Fast,
    Adaptive { codec_id: u16, codec_version: u16 },
}

impl PayloadCompression {
    pub const fn adaptive(codec_id: u16, codec_version: u16) -> Self {
        Self::Adaptive {
            codec_id,
            codec_version,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PointFilterPolicy {
    #[default]
    Off,
    Algorithm {
        id: u16,
        version: u16,
    },
}

impl PointFilterPolicy {
    pub const fn blocked_bloom12() -> Self {
        Self::Algorithm { id: 1, version: 1 }
    }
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
pub struct RowHeader {
    pub resource_id: ResourceId,
    pub commit_seq: CommitSeq,
    pub type_url: String,
    pub schema_version: u32,
    pub operation: RowOperation,
}

impl From<&PhysicalRow> for RowHeader {
    fn from(row: &PhysicalRow) -> Self {
        Self {
            resource_id: row.resource_id.clone(),
            commit_seq: row.commit_seq,
            type_url: row.type_url.clone(),
            schema_version: row.schema_version,
            operation: row.operation,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnarLimits {
    pub row_group_rows: usize,
    pub max_rows: usize,
    pub max_row_groups: usize,
    pub max_cached_row_groups: usize,
    pub max_cached_row_group_bytes: usize,
    pub point_filter: PointFilterPolicy,
    pub max_point_filter_bytes: usize,
    pub max_filter_cache_entries: usize,
    pub max_filter_cache_bytes: usize,
    pub max_row_group_bytes: usize,
    pub max_decoded_row_group_bytes: usize,
    pub max_column_bytes: usize,
    pub max_columns_per_group: usize,
    pub payload_page_bytes: usize,
    pub payload_compression: PayloadCompression,
    pub payload_compression_probe: CompressionProbeKey,
    pub max_page_expansion_ratio: usize,
    pub max_read_extent_bytes: usize,
    pub max_payload_pages_per_group: usize,
    pub max_lazy_materializations_per_batch: usize,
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
            point_filter: PointFilterPolicy::Off,
            max_point_filter_bytes: 64 * 1024,
            max_filter_cache_entries: 16 * 1024,
            max_filter_cache_bytes: 16 * 1024 * 1024,
            max_row_group_bytes: 128 * 1024 * 1024,
            max_decoded_row_group_bytes: 128 * 1024 * 1024,
            max_column_bytes: 128 * 1024 * 1024,
            max_columns_per_group: 1_024,
            payload_page_bytes: 32 * 1024,
            payload_compression: PayloadCompression::Raw,
            payload_compression_probe: CompressionProbeKey::sampled_correlation(),
            max_page_expansion_ratio: 1_024,
            max_read_extent_bytes: 1024 * 1024,
            max_payload_pages_per_group: 65_536,
            max_lazy_materializations_per_batch: 65_536,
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
        let minimum_decoded_row = self
            .max_resource_id_bytes
            .checked_add(self.max_type_url_bytes)
            .and_then(|bytes| bytes.checked_add(self.max_payload_bytes))
            .and_then(|bytes| bytes.checked_add(96 + 256));
        if matches!(
            self.payload_compression,
            PayloadCompression::Adaptive { codec_id: 0, .. }
                | PayloadCompression::Adaptive {
                    codec_version: 0,
                    ..
                }
        ) {
            return Err(StableError::new(
                "INVALID_COLUMNAR_LIMITS",
                "payload codec ID and version must be non-zero",
            ));
        }
        if self.payload_compression_probe.id == 0 || self.payload_compression_probe.version == 0 {
            return Err(StableError::new(
                "INVALID_COLUMNAR_LIMITS",
                "payload compression probe ID and version must be non-zero",
            ));
        }
        if matches!(
            self.point_filter,
            PointFilterPolicy::Algorithm { id: 0, .. }
                | PointFilterPolicy::Algorithm { version: 0, .. }
        ) || self.max_point_filter_bytes == 0
            || self.max_point_filter_bytes > cognivium_membership::MAX_ENCODED_BYTES
        {
            return Err(StableError::new(
                "INVALID_COLUMNAR_LIMITS",
                "point filter identity or partition bound is invalid",
            ));
        }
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
            || self.max_decoded_row_group_bytes == 0
            || minimum_decoded_row.is_none_or(|minimum| self.max_decoded_row_group_bytes < minimum)
            || self.max_column_bytes == 0
            || self.max_columns_per_group < 9
            || self.max_columns_per_group > u32::MAX as usize
            || self.payload_page_bytes == 0
            || self.payload_page_bytes > self.max_column_bytes
            || self.max_page_expansion_ratio == 0
            || self.max_page_expansion_ratio > 4_096
            || self.max_read_extent_bytes < self.payload_page_bytes
            || self.max_read_extent_bytes > 4 * 1024 * 1024
            || self.max_payload_pages_per_group == 0
            || self.max_lazy_materializations_per_batch == 0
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

/// Validated non-key fields, held while a source caller checks temporary rows.
#[derive(Debug)]
pub(crate) struct GroupMetadataFields {
    pub offset: usize,
    pub length: usize,
    pub first_row: usize,
    pub row_count: usize,
    pub decoded_estimated_bytes: usize,
    pub governed_header_memory: Option<crate::cursor_memory::HeaderMemoryPlan>,
    pub min_commit: CommitSeq,
    pub max_commit: CommitSeq,
    pub unique_resource_ids: bool,
    pub storage: GroupStorage,
}

impl GroupMetadataFields {
    #[inline]
    pub(crate) fn into_metadata(
        self,
        homogeneous_put_type: Option<Box<str>>,
        source_schema_summary: crate::source_schema_summary::SourceSchemaSummary,
    ) -> GroupMetadata<()> {
        GroupMetadata {
            offset: self.offset,
            length: self.length,
            first_row: self.first_row,
            row_count: self.row_count,
            decoded_estimated_bytes: self.decoded_estimated_bytes,
            governed_header_memory: self.governed_header_memory,
            min_commit: self.min_commit,
            max_commit: self.max_commit,
            fences: (),
            unique_resource_ids: self.unique_resource_ids,
            homogeneous_put_type,
            source_schema_summary,
            storage: self.storage,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(Clone))]
pub(crate) struct OwnedFenceStrings {
    pub min_id: String,
    pub max_id: String,
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(Clone))]
pub(crate) struct GroupMetadata<K = crate::fence_directory::FenceBounds> {
    pub offset: usize,
    pub length: usize,
    pub first_row: usize,
    pub row_count: usize,
    pub decoded_estimated_bytes: usize,
    /// Validated metadata-only header allocation plan; V2 has no such port.
    pub governed_header_memory: Option<crate::cursor_memory::HeaderMemoryPlan>,
    pub min_commit: CommitSeq,
    pub max_commit: CommitSeq,
    pub fences: K,
    pub unique_resource_ids: bool,
    pub homogeneous_put_type: Option<Box<str>>,
    pub source_schema_summary: crate::source_schema_summary::SourceSchemaSummary,
    pub storage: GroupStorage,
}

impl GroupMetadata {
    #[inline]
    pub(crate) fn min_id(&self) -> crate::fence_directory::FenceKey<'_> {
        self.fences.min()
    }
    #[inline]
    pub(crate) fn max_id(&self) -> crate::fence_directory::FenceKey<'_> {
        self.fences.max()
    }
}

impl<K> GroupMetadata<K> {
    #[inline]
    pub(crate) fn with_fences<F>(self, fences: F) -> GroupMetadata<F> {
        self.map_fences_with(|old| {
            drop(old);
            (fences, ())
        })
        .0
    }

    #[inline]
    pub(crate) fn map_fences_with<F, T>(
        self,
        operation: impl FnOnce(K) -> (F, T),
    ) -> (GroupMetadata<F>, T) {
        let Self {
            offset,
            length,
            first_row,
            row_count,
            decoded_estimated_bytes,
            governed_header_memory,
            min_commit,
            max_commit,
            fences: old,
            unique_resource_ids,
            homogeneous_put_type,
            source_schema_summary,
            storage,
        } = self;
        let (fences, result) = operation(old);
        let metadata = GroupMetadata {
            offset,
            length,
            first_row,
            row_count,
            decoded_estimated_bytes,
            governed_header_memory,
            min_commit,
            max_commit,
            fences,
            unique_resource_ids,
            homogeneous_put_type,
            source_schema_summary,
            storage,
        };
        (metadata, result)
    }
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(Clone))]
pub(crate) enum GroupStorage {
    V2,
    V3(Box<V3GroupLayout>),
}

impl GroupStorage {
    #[cfg(test)]
    pub(crate) fn v3_column_count(&self) -> Option<usize> {
        match self {
            Self::V2 => None,
            Self::V3(layout) => Some(layout.columns.len()),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(Clone))]
pub(crate) struct V3GroupLayout {
    pub columns: Box<[V3ColumnLocation]>,
    pub payload_pages: Arc<crate::page_directory::PageDirectory>,
    pub payload_logical_bytes: usize,
    pub membership_digest: Option<[u8; 32]>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct V3ColumnLocation {
    pub column_id: u16,
    pub codec_id: u16,
    pub flags: u32,
    pub range: Range<usize>,
    pub logical_values: usize,
    pub logical_bytes: usize,
    pub crc32: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct V3PayloadPage {
    pub logical_range: Range<usize>,
    pub physical_range: Range<usize>,
    pub encoded_crc32: u32,
    pub decoded_crc32: u32,
    pub codec_id: u16,
    pub codec_version: u16,
}
