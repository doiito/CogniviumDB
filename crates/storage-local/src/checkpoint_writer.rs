#[cfg(test)]
use std::fs;
use std::path::Path;
use std::sync::Arc;

#[cfg(test)]
use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_common::{Result, StableError};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_storage_columnar::{
    ColumnCodecRegistry, PhysicalRow, RowGroupCachePool, SegmentReader, SortedSegmentEncoder,
};
#[cfg(test)]
use cognivium_storage_delta::PhysicalMergeCursor;
#[cfg(test)]
use cognivium_types::CommitSeq;
use cognivium_types::ResourceId;

use crate::config::LocalStorageConfig;
use crate::manifest::{self, BaseBinding};
#[cfg(test)]
use crate::metadata_io;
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
    encoder: Option<SortedSegmentEncoder<publisher::StagedImmutable>>,
    admission: Option<lifecycle::OutputAdmission>,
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

pub(crate) struct BasePublishContext<'a> {
    pub(crate) directory: &'a Path,
    pub(crate) generation: u64,
    pub(crate) config: &'a LocalStorageConfig,
    pub(crate) cache: &'a RowGroupCachePool,
    pub(crate) codecs: &'a Arc<ColumnCodecRegistry>,
    pub(crate) governor: &'a DeviceIoGovernor,
    pub(crate) inventory: &'a mut lifecycle::OutputInventory,
}

impl SegmentAccumulator {
    fn new() -> Self {
        Self {
            encoder: None,
            admission: None,
            last_resource: None,
        }
    }

    fn should_flush_before(&self, row: &PhysicalRow, config: &LocalStorageConfig) -> Result<bool> {
        let Some(previous) = &self.last_resource else {
            return Ok(false);
        };
        if previous == &row.resource_id {
            return Ok(false);
        }
        let encoder = self
            .encoder
            .as_ref()
            .ok_or_else(|| corrupt("checkpoint accumulator has rows without an encoder"))?;
        let next_bytes = encoder
            .logical_estimated_bytes()
            .checked_add(row_estimated_bytes(row)?)
            .ok_or_else(|| limit("checkpoint segment estimate overflow"))?;
        Ok(encoder.rows() >= config.base_segment_target_rows
            || encoder.logical_estimated_bytes() >= config.base_segment_target_bytes
            || encoder.rows() >= config.max_base_segment_rows
            || next_bytes > config.max_base_segment_bytes)
    }

    fn push(
        &mut self,
        row: PhysicalRow,
        context: &mut BasePublishContext<'_>,
        ordinal: usize,
    ) -> Result<()> {
        if self.encoder.is_none() {
            let admission = context.inventory.admit_file(
                lifecycle::maximum_base_output_bytes(1, context.config)?,
                context.config,
            )?;
            self.encoder = Some(new_encoder(context, ordinal)?);
            self.admission = Some(admission);
        }
        let encoder = self
            .encoder
            .as_mut()
            .ok_or_else(|| corrupt("checkpoint encoder initialization failed"))?;
        let next_rows = encoder
            .rows()
            .checked_add(1)
            .ok_or_else(|| limit("checkpoint segment row count overflow"))?;
        let next_bytes = encoder
            .logical_estimated_bytes()
            .checked_add(row_estimated_bytes(&row)?)
            .ok_or_else(|| limit("checkpoint segment estimate overflow"))?;
        if next_rows > context.config.max_base_segment_rows
            || next_bytes > context.config.max_base_segment_bytes
        {
            return Err(StableError::new(
                "STORAGE_LIMIT",
                "one resource history exceeds the configured base segment hard limit",
            ));
        }
        self.last_resource = Some(row.resource_id.clone());
        encoder.push(row)?;
        Ok(())
    }

    fn take(
        &mut self,
    ) -> Result<(
        SortedSegmentEncoder<publisher::StagedImmutable>,
        lifecycle::OutputAdmission,
    )> {
        self.last_resource = None;
        let encoder = self
            .encoder
            .take()
            .ok_or_else(|| corrupt("empty checkpoint accumulator cannot be published"))?;
        let admission = self
            .admission
            .take()
            .ok_or_else(|| corrupt("checkpoint accumulator has no output admission"))?;
        Ok((encoder, admission))
    }

    fn is_empty(&self) -> bool {
        self.encoder
            .as_ref()
            .is_none_or(|encoder| encoder.rows() == 0)
    }
}

fn new_encoder(
    context: &BasePublishContext<'_>,
    ordinal: usize,
) -> Result<SortedSegmentEncoder<publisher::StagedImmutable>> {
    let name = publisher::base_name(context.generation, ordinal);
    let staged = publisher::stage_immutable_governed(context.directory, &name, context.governor)?;
    SortedSegmentEncoder::with_sink_at_and_codecs_and_memory(
        staged,
        0,
        base_limits(context.config),
        context.codecs.clone(),
        context.cache.encode_memory_pool(),
    )
}

fn base_limits(config: &LocalStorageConfig) -> cognivium_storage_columnar::ColumnarLimits {
    let mut limits = config.columnar.clone();
    limits.max_rows = limits.max_rows.min(config.max_base_segment_rows);
    limits.max_segment_bytes = limits.max_segment_bytes.min(config.max_base_segment_bytes);
    limits.max_cached_row_group_bytes = limits
        .max_cached_row_group_bytes
        .min(limits.max_segment_bytes);
    limits.max_row_group_bytes = limits.max_row_group_bytes.min(limits.max_segment_bytes);
    limits.max_column_bytes = limits.max_column_bytes.min(limits.max_row_group_bytes);
    limits.payload_page_bytes = limits.payload_page_bytes.min(limits.max_column_bytes);
    limits.max_read_extent_bytes = limits
        .max_read_extent_bytes
        .max(limits.payload_page_bytes)
        .min(4 * 1024 * 1024);
    limits
}

pub(crate) fn publish_sorted_bases(
    rows: impl Iterator<Item = Result<PhysicalRow>>,
    mut context: BasePublishContext<'_>,
) -> Result<PublishedBases> {
    let mut accumulator = SegmentAccumulator::new();
    let mut outputs = BaseOutputs::default();
    let mut input_rows = 0usize;
    for row in rows {
        let row = row?;
        input_rows = input_rows
            .checked_add(1)
            .ok_or_else(|| limit("checkpoint input row count overflow"))?;
        if accumulator.should_flush_before(&row, context.config)? {
            publish_accumulated(&mut context, &mut accumulator, &mut outputs)?;
        }
        accumulator.push(row, &mut context, outputs.bindings.len())?;
    }
    if !accumulator.is_empty() {
        publish_accumulated(&mut context, &mut accumulator, &mut outputs)?;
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
    context: &mut BasePublishContext<'_>,
    accumulator: &mut SegmentAccumulator,
    outputs: &mut BaseOutputs,
) -> Result<()> {
    let generation = context.generation;
    let config = context.config;
    let cache = context.cache;
    let codecs = context.codecs;
    let governor = context.governor;
    if outputs.bindings.len() >= config.max_base_segments {
        return Err(limit("checkpoint exceeds the active base segment limit"));
    }
    let (encoder, mut admission) = accumulator.take()?;
    let (staged, stats) = encoder.finish_into()?;
    outputs.maximum_buffered_rows = outputs
        .maximum_buffered_rows
        .max(stats.maximum_buffered_rows);
    outputs.maximum_buffered_bytes = outputs
        .maximum_buffered_bytes
        .max(stats.maximum_buffered_estimated_bytes);
    if stats.encoded_bytes > config.max_base_segment_bytes {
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
        .checked_add(stats.encoded_bytes)
        .ok_or_else(|| limit("active base byte count overflow"))?;
    if next_total_rows > config.max_active_base_rows
        || next_total_bytes > config.max_active_base_bytes
    {
        return Err(limit("checkpoint exceeds active base row or byte limit"));
    }
    context.inventory.record_staged_file(
        &mut admission,
        crate::usize_to_u64(stats.encoded_bytes)?,
        config,
    )?;
    let ordinal = outputs.bindings.len();
    let name = publisher::base_name(generation, ordinal);
    let path = staged.commit()?;
    let source = crate::file_source::open_bounded_with_governor(
        &path,
        crate::usize_to_u64(stats.encoded_bytes)?,
        config.max_base_segment_bytes,
        governor,
    )?;
    let reopened = SegmentReader::open_source_region_with_cache_and_codecs(
        source,
        0..crate::usize_to_u64(stats.encoded_bytes)?,
        base_limits(config),
        cache.clone(),
        codecs.clone(),
    )?;
    if reopened.row_count() != stats.rows
        || reopened.file_digest() != &stats.digest
        || reopened.file_crc32() != stats.crc32
    {
        return Err(corrupt(
            "published checkpoint segment integrity or row count changed after reopen",
        ));
    }
    let binding = manifest::bind_base(
        publisher::file_id(generation, ordinal),
        name,
        stats.encoded_bytes,
        stats.digest,
        stats.crc32,
        &reopened,
        codecs.as_ref(),
    )?;
    drop(admission);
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
    use cognivium_storage_columnar::{RowOperation, SegmentReader};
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

    fn metadata_memory(config: &LocalStorageConfig) -> metadata_io::MetadataMemoryPool {
        metadata_io::MetadataMemoryPool::new(SharedMemoryBudget::new(
            config.metadata_scan_memory_hard_bytes,
        ))
    }

    fn output_inventory(
        directory: &Path,
        config: &LocalStorageConfig,
        governor: &DeviceIoGovernor,
        memory: &metadata_io::MetadataMemoryPool,
    ) -> lifecycle::OutputInventory {
        lifecycle::OutputInventory::open(
            directory,
            0,
            config,
            governor,
            memory,
            Arc::new(lifecycle::OutputInventoryCounters::default()),
            Arc::new(crate::output_capacity::OutputCapacityCounters::default()),
        )
        .unwrap()
    }

    #[test]
    fn accumulator_splits_only_between_resource_histories() {
        let directory = tempfile::tempdir().unwrap();
        let config = LocalStorageConfig {
            base_segment_target_rows: 2,
            base_segment_target_bytes: 1_000_000,
            max_base_segment_rows: 10,
            max_base_segment_bytes: 1_000_000,
            ..LocalStorageConfig::default()
        };
        let mut accumulator = SegmentAccumulator::new();
        let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
        let cache = RowGroupCachePool::from_limits(&config.columnar).unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let metadata_memory = metadata_memory(&config);
        let mut inventory =
            output_inventory(directory.path(), &config, &governor, &metadata_memory);
        let mut context = BasePublishContext {
            directory: directory.path(),
            generation: 1,
            config: &config,
            cache: &cache,
            codecs: &codecs,
            governor: &governor,
            inventory: &mut inventory,
        };
        accumulator.push(row("a", 1, 1), &mut context, 0).unwrap();
        accumulator.push(row("a", 2, 1), &mut context, 0).unwrap();
        assert!(
            !accumulator
                .should_flush_before(&row("a", 3, 1), &config)
                .unwrap()
        );
        accumulator.push(row("a", 3, 1), &mut context, 0).unwrap();
        assert!(
            accumulator
                .should_flush_before(&row("b", 4, 1), &config)
                .unwrap()
        );
    }

    #[test]
    fn accumulator_rejects_one_resource_over_hard_limit() {
        let directory = tempfile::tempdir().unwrap();
        let config = LocalStorageConfig {
            base_segment_target_rows: 1,
            max_base_segment_rows: 2,
            max_active_base_rows: 10,
            ..LocalStorageConfig::default()
        };
        let mut accumulator = SegmentAccumulator::new();
        let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
        let cache = RowGroupCachePool::from_limits(&config.columnar).unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let metadata_memory = metadata_memory(&config);
        let mut inventory =
            output_inventory(directory.path(), &config, &governor, &metadata_memory);
        let mut context = BasePublishContext {
            directory: directory.path(),
            generation: 1,
            config: &config,
            cache: &cache,
            codecs: &codecs,
            governor: &governor,
            inventory: &mut inventory,
        };
        accumulator.push(row("a", 1, 1), &mut context, 0).unwrap();
        accumulator.push(row("a", 2, 1), &mut context, 0).unwrap();
        assert_eq!(
            accumulator
                .push(row("a", 3, 1), &mut context, 0)
                .unwrap_err()
                .code,
            "STORAGE_LIMIT"
        );
    }

    #[test]
    fn staged_file_encoder_matches_memory_sink_byte_for_byte() {
        let directory = tempfile::tempdir().unwrap();
        let config = LocalStorageConfig {
            columnar: cognivium_storage_columnar::ColumnarLimits {
                row_group_rows: 2,
                ..LocalStorageConfig::default().columnar
            },
            ..LocalStorageConfig::default()
        };
        let rows = vec![row("a", 1, 7), row("b", 2, 31), row("c", 3, 5)];
        let expected = SegmentReader::build_sorted(rows.clone(), base_limits(&config))
            .unwrap()
            .0;
        let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
        let cache = RowGroupCachePool::from_limits(&config.columnar).unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let metadata_memory = metadata_memory(&config);
        let mut inventory =
            output_inventory(directory.path(), &config, &governor, &metadata_memory);
        let context = BasePublishContext {
            directory: directory.path(),
            generation: 7,
            config: &config,
            cache: &cache,
            codecs: &codecs,
            governor: &governor,
            inventory: &mut inventory,
        };
        let mut encoder = new_encoder(&context, 0).unwrap();
        for value in rows {
            encoder.push(value).unwrap();
        }
        let (staged, stats) = encoder.finish_into().unwrap();
        assert_eq!(stats.encoded_bytes, expected.len());
        assert_eq!(stats.digest, Digest::blake3(&expected));
        assert_eq!(stats.crc32, cognivium_common::checksum::hash(&expected));
        let path = staged.commit().unwrap();
        assert_eq!(fs::read(path).unwrap(), expected);
    }

    #[test]
    fn encode_memory_rejection_removes_staging_and_releases_all_charges() {
        let directory = tempfile::tempdir().unwrap();
        let config = LocalStorageConfig::default();
        let cache = RowGroupCachePool::from_limits_with_memory(
            &config.columnar,
            SharedMemoryBudget::new(1),
        )
        .unwrap();
        let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let metadata_memory = metadata_memory(&config);
        let mut inventory =
            output_inventory(directory.path(), &config, &governor, &metadata_memory);
        let context = BasePublishContext {
            directory: directory.path(),
            generation: 9,
            config: &config,
            cache: &cache,
            codecs: &codecs,
            governor: &governor,
            inventory: &mut inventory,
        };

        let error = new_encoder(&context, 0).unwrap_err();
        assert_eq!(error.code, "COLUMNAR_ENCODE_MEMORY");
        assert!(error.retryable);
        assert!(directory_names(directory.path()).is_empty());

        let usage = cache.usage().unwrap();
        assert_eq!(usage.encode_buffered_memory.used, 0);
        assert_eq!(usage.encode_scratch_memory.used, 0);
        assert_eq!(usage.encode_buffered_memory_rejections, 1);
    }

    #[test]
    fn staged_output_admission_counts_bytes_once_and_link_entry_twice() {
        let directory = tempfile::tempdir().unwrap();
        let mut columnar = LocalStorageConfig::default().columnar;
        columnar.max_payload_bytes = 900_000;
        columnar.max_total_payload_bytes = 1_000_000;
        columnar.max_segment_bytes = 1_000_000;
        columnar.max_cached_row_group_bytes = 1_000_000;
        columnar.max_row_group_bytes = 1_000_000;
        columnar.payload_compression = cognivium_storage_columnar::PayloadCompression::Raw;
        let config = LocalStorageConfig {
            columnar: columnar.clone(),
            base_segment_target_bytes: 900_000,
            max_base_segment_bytes: 1_000_000,
            max_active_base_bytes: 1_000_000,
            max_manifest_bytes: 50_000,
            max_storage_directory_bytes: 1_100_000,
            max_purge_bytes: 1_000_000,
            ..LocalStorageConfig::default()
        };
        config.validate().unwrap();
        let cache = RowGroupCachePool::from_limits(&columnar).unwrap();
        let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let metadata_memory = metadata_memory(&config);
        let mut inventory =
            output_inventory(directory.path(), &config, &governor, &metadata_memory);
        let mut cursor =
            PhysicalMergeCursor::through(&[], vec![row("large", 1, 800_000)], CommitSeq(1))
                .unwrap();
        let published = publish_sorted_bases(
            std::iter::from_fn(move || cursor.next_row().transpose()),
            BasePublishContext {
                directory: directory.path(),
                generation: 1,
                config: &config,
                cache: &cache,
                codecs: &codecs,
                governor: &governor,
                inventory: &mut inventory,
            },
        )
        .unwrap();
        assert_eq!(published.bindings.len(), 1);
        assert!(published.encoded_bytes > 800_000);
        assert!(published.encoded_bytes < 1_000_000);
        assert_eq!(
            directory_names(directory.path()),
            vec![publisher::base_name(1, 0)]
        );
    }

    fn directory_names(directory: &Path) -> Vec<String> {
        let mut names = fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<Vec<_>>();
        names.sort();
        names
    }
}
