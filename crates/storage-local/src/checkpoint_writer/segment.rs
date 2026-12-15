//! Base partitioning and encoder limits shared by both physical file owners.
use std::io::{Read, Seek, Write};
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{
    ColumnCodecRegistry, PhysicalRow, RowGroupCachePool, SegmentEncodeStats, SortedSegmentEncoder,
};
use cognivium_types::ResourceId;

use super::{base_limits, row_estimated_bytes};
use crate::{config::LocalStorageConfig, limit};

#[derive(Debug)]
pub(crate) struct BaseSegment<S: Read + Write + Seek> {
    encoder: SortedSegmentEncoder<S>,
    last_resource: Option<ResourceId>,
}

impl<S: Read + Write + Seek> BaseSegment<S> {
    pub(crate) fn new(
        sink: S,
        config: &LocalStorageConfig,
        cache: &RowGroupCachePool,
        codecs: &Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        Ok(Self {
            encoder: SortedSegmentEncoder::with_sink_at_and_codecs_and_memory(
                sink,
                0,
                base_limits(config),
                codecs.clone(),
                cache.encode_memory_pool(),
            )?,
            last_resource: None,
        })
    }

    pub(crate) fn should_flush_before(
        &self,
        row: &PhysicalRow,
        config: &LocalStorageConfig,
    ) -> Result<bool> {
        let Some(previous) = &self.last_resource else {
            return Ok(false);
        };
        if previous == &row.resource_id {
            return Ok(false);
        }
        let next_bytes = self
            .encoder
            .logical_estimated_bytes()
            .checked_add(row_estimated_bytes(row)?)
            .ok_or_else(|| limit("checkpoint segment estimate overflow"))?;
        Ok(self.encoder.rows() >= config.base_segment_target_rows
            || self.encoder.logical_estimated_bytes() >= config.base_segment_target_bytes
            || self.encoder.rows() >= config.max_base_segment_rows
            || next_bytes > config.max_base_segment_bytes)
    }

    pub(crate) fn push(&mut self, row: PhysicalRow, config: &LocalStorageConfig) -> Result<()> {
        let next_rows = self
            .encoder
            .rows()
            .checked_add(1)
            .ok_or_else(|| limit("checkpoint segment row count overflow"))?;
        let next_bytes = self
            .encoder
            .logical_estimated_bytes()
            .checked_add(row_estimated_bytes(&row)?)
            .ok_or_else(|| limit("checkpoint segment estimate overflow"))?;
        if next_rows > config.max_base_segment_rows || next_bytes > config.max_base_segment_bytes {
            return Err(StableError::new(
                "STORAGE_LIMIT",
                "one resource history exceeds the configured base segment hard limit",
            ));
        }
        self.last_resource = Some(row.resource_id.clone());
        self.encoder.push(row)
    }

    pub(crate) fn rows(&self) -> usize {
        self.encoder.rows()
    }

    pub(crate) fn finish(self) -> Result<(S, SegmentEncodeStats)> {
        self.encoder.finish_into()
    }
}
