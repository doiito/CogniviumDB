use std::fs;
use std::sync::Arc;
use std::time::Instant;

use cognivium_common::{Digest, Result, StableError};
use cognivium_storage_api::Checkpoint;
use cognivium_storage_delta::{ImmutableRun, rows_after};
use cognivium_types::CommitSeq;

use crate::checkpoint_writer;
use crate::{LocalStorage, corrupt, lifecycle, limit};
use crate::{manifest, publisher};

impl LocalStorage {
    pub(crate) fn checkpoint_locked(&self, target: CommitSeq) -> Result<Checkpoint> {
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
            if target < state.manifest.base_watermark {
                return Err(StableError::new(
                    "CHECKPOINT_REGRESSION",
                    "checkpoint target is older than the active base",
                ));
            }
            let mut next_delta = state.delta.clone();
            next_delta.remove_through(target)?;
            (
                state.head,
                state.manifest.clone(),
                state.bases.clone(),
                state.runs.clone(),
                state.delta.snapshot().rows_through(target),
                next_delta,
            )
        };
        let (head, old_manifest, old_bases, old_runs, delta_rows, next_delta) = capture;
        let crossing = old_manifest
            .runs
            .iter()
            .position(|run| run.coverage_start <= target && target < run.coverage_end);
        let generation = publisher::next_generation(&self.directory, old_manifest.generation)?;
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
        let published = checkpoint_writer::publish_bases(
            &self.directory,
            generation,
            &readers,
            delta_rows,
            target,
            &self.config,
            &self.row_group_cache,
        )?;

        let residual = crossing
            .map(|index| {
                let binding = &old_manifest.runs[index];
                let start = target
                    .0
                    .checked_add(1)
                    .map(CommitSeq)
                    .ok_or_else(|| corrupt("checkpoint residual coverage exhausted"))?;
                let rows = rows_after(old_runs[index].reader(), target)?;
                ImmutableRun::build_sorted(
                    rows,
                    start,
                    binding.coverage_end,
                    binding.level,
                    self.config.columnar.clone(),
                )
                .map(Some)
            })
            .transpose()?
            .flatten();

        let mut next_bindings = Vec::new();
        let mut next_runs = Vec::new();
        for (index, (binding, run)) in old_manifest.runs.iter().zip(&old_runs).enumerate() {
            if binding.coverage_end <= target {
                continue;
            }
            if Some(index) == crossing {
                let (residual_bytes, built_run) = residual
                    .as_ref()
                    .ok_or_else(|| corrupt("checkpoint residual run is missing"))?;
                lifecycle::ensure_output_space(
                    &self.directory,
                    crate::usize_to_u64(residual_bytes.len())?,
                    1,
                    &self.config,
                )?;
                let ordinal = published.bindings.len();
                let name = publisher::run_name(generation, ordinal);
                let path = publisher::publish_immutable(&self.directory, &name, residual_bytes)?;
                let reopened_bytes = fs::read(path).map_err(manifest::io_error)?;
                let reopened = ImmutableRun::open_with_cache(
                    reopened_bytes.clone(),
                    self.config.columnar.clone(),
                    self.row_group_cache.clone(),
                )?;
                if reopened.encoded_bytes().as_ref() != built_run.encoded_bytes().as_ref() {
                    return Err(corrupt(
                        "published residual run differs from constructed bytes",
                    ));
                }
                next_bindings.push(manifest::bind_run(
                    publisher::file_id(generation, ordinal),
                    name,
                    &reopened_bytes,
                    &reopened,
                )?);
                next_runs.push(Arc::new(reopened));
            } else {
                next_bindings.push(binding.clone());
                next_runs.push(run.clone());
            }
        }
        let durable = std::cmp::max(target, old_manifest.durable_delta_watermark);
        let next_manifest = manifest::Manifest {
            format_version: 4,
            generation,
            base_watermark: target,
            durable_delta_watermark: durable,
            bases: published.bindings.clone(),
            runs: next_bindings,
        };
        let retired =
            lifecycle::retired_between(&old_manifest, &old_bases, &old_runs, &next_manifest)?;
        let manifest_bytes = manifest::encode(&next_manifest, &self.config)?;
        lifecycle::ensure_output_space(&self.directory, 0, 0, &self.config)?;
        publisher::publish_manifest(&self.directory, &manifest_bytes)?;

        let elapsed_micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        let encoded_bytes =
            residual
                .as_ref()
                .map_or(Ok(published.encoded_bytes), |(bytes, _)| {
                    published
                        .encoded_bytes
                        .checked_add(bytes.len())
                        .ok_or_else(|| limit("checkpoint encoded byte count overflow"))
                })?;
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if state.head != head
            || state.manifest.generation != old_manifest.generation
            || state.manifest.base_watermark != old_manifest.base_watermark
            || state.manifest.durable_delta_watermark != old_manifest.durable_delta_watermark
        {
            return Err(corrupt("storage state changed during checkpoint"));
        }
        state.manifest = next_manifest;
        state.bases = published.readers;
        state.runs = next_runs;
        state.retired.extend(retired);
        state.delta = next_delta;
        state.last_checkpoint_input_rows = published.input_rows;
        state.last_checkpoint_output_segments = state.bases.len();
        state.last_checkpoint_max_buffered_rows = published.maximum_buffered_rows;
        state.last_checkpoint_max_buffered_bytes = published.maximum_buffered_bytes;
        state.last_checkpoint_encoded_bytes = encoded_bytes;
        state.last_checkpoint_elapsed_micros = elapsed_micros;
        state.last_error_code = None;
        Ok(Checkpoint {
            commit_seq: target,
            manifest_digest: Digest::blake3(&manifest_bytes),
        })
    }
}
