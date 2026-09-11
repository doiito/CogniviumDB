use std::sync::Arc;
use std::time::Instant;

use cognivium_common::{Digest, Result, StableError};
use cognivium_storage_api::Checkpoint;
use cognivium_storage_delta::{PhysicalMergeCursor, SortedRunEncoder};
use cognivium_types::CommitSeq;

use crate::checkpoint_writer;
use crate::{LocalStorage, corrupt, lifecycle, limit};
use crate::{manifest, publisher, run_writer};

impl LocalStorage {
    pub(crate) fn checkpoint_locked(&self, target: CommitSeq) -> Result<Checkpoint> {
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let started = Instant::now();
        self.best_effort_reclaim_locked();
        let capture = {
            let state = self.read_state()?;
            if target > state.head {
                return Err(StableError::new(
                    "SNAPSHOT_TOO_NEW",
                    "checkpoint target is newer than storage head",
                ));
            }
            if target < state.file_view.coverage.maximum() {
                return Err(StableError::new(
                    "CHECKPOINT_REGRESSION",
                    "checkpoint target is older than the active base",
                ));
            }
            let mut next_delta = state.delta.clone();
            next_delta.remove_through(target)?;
            (
                state.head,
                state.file_view.manifest.clone(),
                state.file_view.bases.clone(),
                state.file_view.runs.clone(),
                state.delta.snapshot().cursor(),
                next_delta,
            )
        };
        let (head, old_manifest, old_bases, old_runs, delta_rows, next_delta) = capture;
        let crossing = old_manifest
            .runs
            .iter()
            .position(|run| run.coverage_start <= target && target < run.coverage_end);
        let generation = publisher::next_generation(
            &self.directory,
            old_manifest.generation,
            self.config.max_directory_entries,
            &self.device_io,
            &self.metadata_memory,
        )?;
        let readers = old_bases
            .iter()
            .map(Arc::as_ref)
            .chain(
                old_manifest
                    .runs
                    .iter()
                    .zip(&old_runs)
                    .filter(|(binding, _)| binding.coverage_start <= target)
                    .map(|(_, run)| run.reader()),
            )
            .collect::<Vec<_>>();
        let mut cursor = PhysicalMergeCursor::through_delta(&readers, delta_rows, target)?;
        let published = checkpoint_writer::publish_sorted_bases(
            std::iter::from_fn(move || cursor.next_row().transpose()),
            checkpoint_writer::BasePublishContext {
                directory: &self.directory,
                generation,
                config: &self.config,
                cache: &self.row_group_cache,
                codecs: &self.column_codecs,
                governor: &self.device_io,
                metadata_memory: &self.metadata_memory,
            },
        )?;

        let mut residual = crossing
            .map(|index| {
                let binding = &old_manifest.runs[index];
                let start = target
                    .0
                    .checked_add(1)
                    .map(CommitSeq)
                    .ok_or_else(|| corrupt("checkpoint residual coverage exhausted"))?;
                lifecycle::ensure_output_space(
                    &self.directory,
                    lifecycle::maximum_output_bytes(1, &self.config)?,
                    2,
                    &self.config,
                    &self.device_io,
                    &self.metadata_memory,
                )?;
                let ordinal = published.bindings.len();
                let name = publisher::run_name(generation, ordinal);
                let staged =
                    publisher::stage_immutable_governed(&self.directory, &name, &self.device_io)?;
                let mut encoder = SortedRunEncoder::with_sink_and_codecs_and_memory(
                    staged,
                    start,
                    binding.coverage_end,
                    binding.level,
                    self.config.columnar.clone(),
                    self.column_codecs.clone(),
                    self.row_group_cache.encode_memory_pool(),
                )?;
                let mut cursor = old_runs[index].cursor();
                while let Some(row) = cursor.next_row()? {
                    if row.commit_seq > target {
                        encoder.push(row)?;
                    }
                }
                let (staged, encoded) = encoder.finish_into()?;
                lifecycle::ensure_output_space(
                    &self.directory,
                    0,
                    1,
                    &self.config,
                    &self.device_io,
                    &self.metadata_memory,
                )?;
                let run = run_writer::publish(
                    staged,
                    encoded,
                    self.config.columnar.clone(),
                    self.row_group_cache.clone(),
                    self.column_codecs.clone(),
                    &self.device_io,
                )?;
                Ok((index, name, run))
            })
            .transpose()?;
        let residual_encoded_bytes = residual.as_ref().map_or(0, |(_, _, run)| run.encoded_bytes);

        let mut next_bindings = Vec::new();
        let mut next_runs = Vec::new();
        for (index, (binding, run)) in old_manifest.runs.iter().zip(&old_runs).enumerate() {
            if binding.coverage_end <= target {
                continue;
            }
            if Some(index) == crossing {
                let (residual_index, name, published_run) = residual
                    .take()
                    .ok_or_else(|| corrupt("checkpoint residual run is missing"))?;
                if residual_index != index {
                    return Err(corrupt("checkpoint residual run index changed"));
                }
                let ordinal = published.bindings.len();
                next_bindings.push(manifest::bind_run(
                    publisher::file_id(generation, ordinal),
                    name,
                    published_run.encoded_bytes,
                    published_run.digest,
                    published_run.crc32,
                    &published_run.run,
                )?);
                next_runs.push(Arc::new(published_run.run));
            } else {
                next_bindings.push(binding.clone());
                next_runs.push(run.clone());
            }
        }
        let durable = std::cmp::max(target, old_manifest.durable_delta_watermark);
        let next_manifest = manifest::Manifest {
            format_version: old_manifest.format_version,
            generation,
            base_watermark: target,
            durable_delta_watermark: durable,
            bases: published.bindings.clone(),
            runs: next_bindings,
            range_watermarks: manifest::uniform_coverage(old_manifest.format_version, target),
        };
        let retired =
            lifecycle::retired_between(&old_manifest, &old_bases, &old_runs, &next_manifest)?;
        let manifest_bytes = manifest::encode(&next_manifest, &self.config)?;
        let next_view = self.next_file_view(next_manifest, published.readers, next_runs)?;
        lifecycle::ensure_output_space(
            &self.directory,
            0,
            0,
            &self.config,
            &self.device_io,
            &self.metadata_memory,
        )?;
        let manifest_digest = Digest::blake3(&manifest_bytes);
        let encoded_bytes = published
            .encoded_bytes
            .checked_add(residual_encoded_bytes)
            .ok_or_else(|| limit("checkpoint encoded byte count overflow"))?;
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if state.head != head
            || state.file_view.manifest.generation != old_manifest.generation
            || state.file_view.manifest.base_watermark != old_manifest.base_watermark
            || state.file_view.manifest.durable_delta_watermark
                != old_manifest.durable_delta_watermark
        {
            return Err(corrupt("storage state changed during checkpoint"));
        }
        state.retired.try_reserve(retired.len()).map_err(|_| {
            crate::source_policy::backpressure("checkpoint retirement allocation failed")
        })?;
        let publication = self.before_install(self.publish_manifest(&manifest_bytes)?)?;
        let elapsed_micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        state.file_view = next_view;
        state.retired.extend(retired);
        state.delta = next_delta;
        state.last_checkpoint_input_rows = published.input_rows;
        state.last_checkpoint_output_segments = state.file_view.bases.len();
        state.last_checkpoint_max_buffered_rows = published.maximum_buffered_rows;
        state.last_checkpoint_max_buffered_bytes = published.maximum_buffered_bytes;
        state.last_checkpoint_encoded_bytes = encoded_bytes;
        state.last_checkpoint_elapsed_micros = elapsed_micros;
        state.last_error_code = None;
        self.complete_publication(publication)?;
        Ok(Checkpoint {
            commit_seq: target,
            manifest_digest,
        })
    }
}
