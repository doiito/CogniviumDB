use super::plan::{RangePlan, ResidualRows};
use crate::{LocalStorage, checkpoint_writer, corrupt, lifecycle, manifest, publisher, run_writer};
use cognivium_common::Result;
use cognivium_storage_delta::{
    PhysicalInput, PhysicalMergeCursor, SelectedSegmentCursor, SortedRunEncoder,
};
use std::sync::Arc;

pub(super) fn write_outputs(
    storage: &LocalStorage,
    plan: &mut RangePlan,
    generation: u64,
) -> Result<Arc<crate::read_view::FileReadView>> {
    let mut next_manifest = plan.previous.manifest.clone();
    next_manifest.format_version = 5;
    next_manifest.generation = generation;
    next_manifest.range_watermarks = Some(plan.coverage.bands().to_vec());
    let mut next_bases = plan.previous.bases.clone();
    let mut next_runs = plan.previous.runs.clone();
    if plan.stats.moved_rows > 0 {
        let inputs = plan
            .bases
            .iter()
            .map(|&index| PhysicalInput::all(&plan.previous.bases[index]))
            .chain(plan.runs.iter().map(|&(index, _)| {
                PhysicalInput::selected(plan.previous.runs[index].reader(), plan.selected.clone())
            }))
            .collect::<Vec<_>>();
        // Boundary Base versions outside the requested range can be newer than
        // target; keep them, rather than applying a global commit filter here.
        let mut cursor = PhysicalMergeCursor::with_inputs(&inputs)?;
        let published = checkpoint_writer::publish_sorted_bases(
            std::iter::from_fn(move || cursor.next_row().transpose()),
            checkpoint_writer::BasePublishContext {
                directory: &storage.directory,
                generation,
                config: &storage.config,
                cache: &storage.row_group_cache,
                codecs: &storage.column_codecs,
                governor: &storage.device_io,
                metadata_memory: &storage.metadata_memory,
            },
        )?;
        let expected = plan
            .bases
            .iter()
            .try_fold(plan.stats.moved_rows, |sum, &index| {
                sum.checked_add(plan.previous.bases[index].row_count())
                    .ok_or_else(|| corrupt("range Base row count overflow"))
            })?;
        if published.input_rows != expected {
            return Err(corrupt("range Base output does not conserve input history"));
        }
        plan.stats.output_base_segments = published.bindings.len();
        plan.stats.output_encoded_bytes = published.encoded_bytes;
        plan.stats.maximum_buffered_rows = published.maximum_buffered_rows;
        plan.stats.maximum_buffered_bytes = published.maximum_buffered_bytes;
        let mut combined = plan
            .previous
            .manifest
            .bases
            .iter()
            .cloned()
            .zip(plan.previous.bases.iter().cloned())
            .enumerate()
            .filter(|(index, _)| !plan.bases.contains(index))
            .map(|(_, pair)| pair)
            .chain(published.bindings.into_iter().zip(published.readers))
            .collect::<Vec<_>>();
        combined.sort_by(|(a, _), (b, _)| a.min_resource_id.cmp(&b.min_resource_id));
        (next_manifest.bases, next_bases) = combined.into_iter().unzip();
    }
    for (offset, &(index, moved)) in plan.runs.iter().enumerate() {
        let old = &plan.previous.runs[index];
        let ordinal = plan
            .stats
            .output_base_segments
            .checked_add(offset)
            .ok_or_else(|| corrupt("range output ordinal overflow"))?;
        lifecycle::ensure_output_space(
            &storage.directory,
            lifecycle::maximum_output_bytes(1, &storage.config)?,
            2,
            &storage.config,
            &storage.device_io,
            &storage.metadata_memory,
        )?;
        let name = publisher::run_name(generation, ordinal);
        let staged =
            publisher::stage_immutable_governed(&storage.directory, &name, &storage.device_io)?;
        let mut encoder = SortedRunEncoder::with_sink_and_codecs_and_memory(
            staged,
            old.coverage_start(),
            old.coverage_end(),
            old.level(),
            storage.config.columnar.clone(),
            storage.column_codecs.clone(),
            storage.row_group_cache.encode_memory_pool(),
        )?;
        let mut cursor =
            SelectedSegmentCursor::new(old.reader(), Arc::new(ResidualRows(plan.selected.clone())));
        while let Some(row) = cursor.next_row()? {
            encoder.push(row)?;
        }
        let (staged, encoded) = encoder.finish_into()?;
        let residual_rows = old
            .row_count()
            .checked_sub(moved)
            .ok_or_else(|| corrupt("range residual row count underflow"))?;
        lifecycle::ensure_output_space(
            &storage.directory,
            0,
            1,
            &storage.config,
            &storage.device_io,
            &storage.metadata_memory,
        )?;
        plan.stats.maximum_buffered_rows = plan
            .stats
            .maximum_buffered_rows
            .max(encoded.maximum_buffered_rows);
        plan.stats.maximum_buffered_bytes = plan
            .stats
            .maximum_buffered_bytes
            .max(encoded.maximum_buffered_estimated_bytes);
        let published = run_writer::publish(
            staged,
            encoded,
            storage.config.columnar.clone(),
            storage.row_group_cache.clone(),
            storage.column_codecs.clone(),
            &storage.device_io,
        )?;
        if published.run.row_count() != residual_rows {
            return Err(corrupt("range residual does not conserve input history"));
        }
        plan.stats.output_encoded_bytes = plan
            .stats
            .output_encoded_bytes
            .checked_add(published.encoded_bytes)
            .ok_or_else(|| corrupt("range output byte count overflow"))?;
        next_manifest.runs[index] = manifest::bind_run(
            publisher::file_id(generation, ordinal),
            name,
            published.encoded_bytes,
            published.digest,
            published.crc32,
            &published.run,
        )?;
        next_runs[index] = Arc::new(published.run);
    }
    storage.next_file_view(next_manifest, next_bases, next_runs)
}
