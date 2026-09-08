use std::fs;
use std::path::Path;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{
    PhysicalRow, RowGroupCachePool, SegmentReader, SortedSegmentEncoder,
};
use cognivium_storage_delta::PhysicalMergeCursor;
use cognivium_types::{CommitSeq, ResourceId};

use crate::config::LocalStorageConfig;
use crate::manifest::{self, BaseBinding};
use crate::{corrupt, lifecycle, limit, publisher};

const ROW_ENCODING_ESTIMATE: usize = 96;

#[derive(Debug)]
pub(crate) struct PublishedBases {
    pub bindings: Vec<BaseBinding>,
    pub readers: Vec<Arc<SegmentReader>>,
    pub input_rows: usize,
    pub encoded_bytes: usize,
    pub maximum_buffered_rows: usize,
    pub maximum_buffered_bytes: usize,
}

#[derive(Debug)]
struct SegmentAccumulator {
    encoder: SortedSegmentEncoder,
    last_resource: Option<ResourceId>,
}

#[derive(Debug, Default)]
struct BaseOutputs {
    bindings: Vec<BaseBinding>,
    readers: Vec<Arc<SegmentReader>>,
    encoded_bytes: usize,
    maximum_buffered_rows: usize,
    maximum_buffered_bytes: usize,
}

impl SegmentAccumulator {
    fn new(config: &LocalStorageConfig) -> Result<Self> {
        Ok(Self {
            encoder: new_encoder(config)?,
            last_resource: None,
        })
    }

    fn should_flush_before(&self, row: &PhysicalRow, config: &LocalStorageConfig) -> Result<bool> {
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

    fn push(&mut self, row: PhysicalRow, config: &LocalStorageConfig) -> Result<()> {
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
        self.encoder.push(row)?;
        Ok(())
    }

    fn take(&mut self, config: &LocalStorageConfig) -> Result<SortedSegmentEncoder> {
        let next = new_encoder(config)?;
        self.last_resource = None;
        Ok(std::mem::replace(&mut self.encoder, next))
    }

    fn is_empty(&self) -> bool {
        self.encoder.rows() == 0
    }
}

fn new_encoder(config: &LocalStorageConfig) -> Result<SortedSegmentEncoder> {
    SortedSegmentEncoder::new(base_limits(config))
}

fn base_limits(config: &LocalStorageConfig) -> cognivium_storage_columnar::ColumnarLimits {
    let mut limits = config.columnar.clone();
    limits.max_rows = limits.max_rows.min(config.max_base_segment_rows);
    limits.max_segment_bytes = limits.max_segment_bytes.min(config.max_base_segment_bytes);
    limits.max_cached_row_group_bytes = limits
        .max_cached_row_group_bytes
        .min(limits.max_segment_bytes);
    limits
}

pub(crate) fn publish_bases(
    directory: &Path,
    generation: u64,
    readers: &[&SegmentReader],
    tail: Vec<PhysicalRow>,
    target: CommitSeq,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
) -> Result<PublishedBases> {
    let mut cursor = PhysicalMergeCursor::through(readers, tail, target)?;
    let mut accumulator = SegmentAccumulator::new(config)?;
    let mut outputs = BaseOutputs::default();
    let mut input_rows = 0usize;
    while let Some(row) = cursor.next_row()? {
        input_rows = input_rows
            .checked_add(1)
            .ok_or_else(|| limit("checkpoint input row count overflow"))?;
        if accumulator.should_flush_before(&row, config)? {
            publish_accumulated(
                directory,
                generation,
                &mut accumulator,
                &mut outputs,
                config,
                cache,
            )?;
        }
        accumulator.push(row, config)?;
    }
    if !accumulator.is_empty() {
        publish_accumulated(
            directory,
            generation,
            &mut accumulator,
            &mut outputs,
            config,
            cache,
        )?;
    }
    Ok(PublishedBases {
        bindings: outputs.bindings,
        readers: outputs.readers,
        input_rows,
        encoded_bytes: outputs.encoded_bytes,
        maximum_buffered_rows: outputs.maximum_buffered_rows,
        maximum_buffered_bytes: outputs.maximum_buffered_bytes,
    })
}

fn publish_accumulated(
    directory: &Path,
    generation: u64,
    accumulator: &mut SegmentAccumulator,
    outputs: &mut BaseOutputs,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
) -> Result<()> {
    if outputs.bindings.len() >= config.max_base_segments {
        return Err(limit("checkpoint exceeds the active base segment limit"));
    }
    lifecycle::ensure_output_space(
        directory,
        crate::usize_to_u64(config.max_base_segment_bytes)?,
        1,
        config,
    )?;
    let (bytes, stats) = accumulator.take(config)?.finish()?;
    outputs.maximum_buffered_rows = outputs
        .maximum_buffered_rows
        .max(stats.maximum_buffered_rows);
    outputs.maximum_buffered_bytes = outputs
        .maximum_buffered_bytes
        .max(stats.maximum_buffered_estimated_bytes);
    if bytes.len() > config.max_base_segment_bytes {
        return Err(limit("encoded base segment exceeds its hard byte limit"));
    }
    let next_total_rows = outputs
        .bindings
        .iter()
        .try_fold(stats.rows, |total, base| {
            let rows = usize::try_from(base.file.row_count)
                .map_err(|_| limit("active base row count exceeds address space"))?;
            total
                .checked_add(rows)
                .ok_or_else(|| limit("active base row count overflow"))
        })?;
    let next_total_bytes = outputs
        .encoded_bytes
        .checked_add(bytes.len())
        .ok_or_else(|| limit("active base byte count overflow"))?;
    if next_total_rows > config.max_active_base_rows
        || next_total_bytes > config.max_active_base_bytes
    {
        return Err(limit("checkpoint exceeds active base row or byte limit"));
    }
    lifecycle::ensure_output_space(directory, crate::usize_to_u64(bytes.len())?, 1, config)?;
    let ordinal = outputs.bindings.len();
    let name = publisher::base_name(generation, ordinal);
    let path = publisher::publish_immutable(directory, &name, &bytes)?;
    let reopened_bytes = fs::read(path).map_err(manifest::io_error)?;
    if reopened_bytes != bytes {
        return Err(corrupt(
            "published checkpoint segment differs from constructed bytes",
        ));
    }
    drop(bytes);
    let reopened =
        SegmentReader::open_with_cache(reopened_bytes.clone(), base_limits(config), cache.clone())?;
    if reopened.row_count() != stats.rows {
        return Err(corrupt(
            "published checkpoint segment row count changed after reopen",
        ));
    }
    let binding = manifest::bind_base(
        publisher::file_id(generation, ordinal),
        name,
        &reopened_bytes,
        &reopened,
    )?;
    outputs.encoded_bytes = next_total_bytes;
    outputs.bindings.push(binding);
    outputs.readers.push(Arc::new(reopened));
    Ok(())
}

fn row_estimated_bytes(row: &PhysicalRow) -> Result<usize> {
    row.resource_id
        .as_str()
        .len()
        .checked_add(row.type_url.len())
        .and_then(|value| value.checked_add(row.payload.len()))
        .and_then(|value| value.checked_add(ROW_ENCODING_ESTIMATE))
        .ok_or_else(|| limit("checkpoint row byte estimate overflow"))
}

#[cfg(test)]
mod tests {
    use cognivium_storage_columnar::RowOperation;
    use cognivium_types::ResourceId;

    use super::*;

    fn row(id: &str, seq: u64, payload: usize) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: "test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![b'x'; payload],
        }
    }

    #[test]
    fn accumulator_splits_only_between_resource_histories() {
        let config = LocalStorageConfig {
            base_segment_target_rows: 2,
            base_segment_target_bytes: 1_000_000,
            max_base_segment_rows: 10,
            max_base_segment_bytes: 1_000_000,
            ..LocalStorageConfig::default()
        };
        let mut accumulator = SegmentAccumulator::new(&config).unwrap();
        accumulator.push(row("a", 1, 1), &config).unwrap();
        accumulator.push(row("a", 2, 1), &config).unwrap();
        assert!(
            !accumulator
                .should_flush_before(&row("a", 3, 1), &config)
                .unwrap()
        );
        accumulator.push(row("a", 3, 1), &config).unwrap();
        assert!(
            accumulator
                .should_flush_before(&row("b", 4, 1), &config)
                .unwrap()
        );
    }

    #[test]
    fn accumulator_rejects_one_resource_over_hard_limit() {
        let config = LocalStorageConfig {
            base_segment_target_rows: 1,
            max_base_segment_rows: 2,
            max_active_base_rows: 10,
            ..LocalStorageConfig::default()
        };
        let mut accumulator = SegmentAccumulator::new(&config).unwrap();
        accumulator.push(row("a", 1, 1), &config).unwrap();
        accumulator.push(row("a", 2, 1), &config).unwrap();
        assert_eq!(
            accumulator.push(row("a", 3, 1), &config).unwrap_err().code,
            "STORAGE_LIMIT"
        );
    }
}
