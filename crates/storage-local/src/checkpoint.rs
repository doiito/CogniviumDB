use std::fs;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_storage_api::Checkpoint;
use cognivium_storage_columnar::SegmentReader;
use cognivium_storage_delta::{ImmutableRun, merge_physical_rows_through, rows_after};
use cognivium_types::CommitSeq;

use crate::{LocalStorage, corrupt, lifecycle, limit};
use crate::{manifest, publisher};

impl LocalStorage {
    pub(crate) fn checkpoint_locked(&self, target: CommitSeq) -> Result<Checkpoint> {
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
                state.base.clone(),
                state.runs.clone(),
                state.delta.snapshot().rows_through(target),
                next_delta,
            )
        };
        let (head, old_manifest, old_base, old_runs, delta_rows, next_delta) = capture;
        let crossing = old_manifest
            .runs
            .iter()
            .position(|run| run.coverage_start <= target && target < run.coverage_end);
        let output_files = 1usize + usize::from(crossing.is_some());
        lifecycle::ensure_output_space(
            &self.directory,
            lifecycle::maximum_output_bytes(output_files, &self.config)?,
            output_files,
            &self.config,
        )?;
        let readers = old_base
            .iter()
            .map(Arc::as_ref)
            .chain(old_runs.iter().map(|run| run.reader()))
            .collect::<Vec<_>>();
        let base_rows = merge_physical_rows_through(&readers, delta_rows, target)?;
        let (base_bytes, built_base) =
            SegmentReader::build_sorted(base_rows, self.config.columnar.clone())?;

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

        let actual_output_bytes =
            residual
                .as_ref()
                .map_or(Ok(base_bytes.len()), |(bytes, _)| {
                    base_bytes
                        .len()
                        .checked_add(bytes.len())
                        .ok_or_else(|| limit("checkpoint output byte count overflow"))
                })?;
        lifecycle::ensure_output_space(
            &self.directory,
            crate::usize_to_u64(actual_output_bytes)?,
            output_files,
            &self.config,
        )?;

        let generation = publisher::next_generation(&self.directory, old_manifest.generation)?;
        let base_name = publisher::base_name(generation);
        let base_path = publisher::publish_immutable(&self.directory, &base_name, &base_bytes)?;
        let reopened_base_bytes = fs::read(base_path).map_err(manifest::io_error)?;
        let reopened_base =
            SegmentReader::open(reopened_base_bytes.clone(), self.config.columnar.clone())?;
        if reopened_base.all_rows()? != built_base.all_rows()? {
            return Err(corrupt(
                "published checkpoint differs from constructed base",
            ));
        }
        let base_binding = manifest::bind_base(
            publisher::file_id(generation, 0),
            base_name,
            &reopened_base_bytes,
            &reopened_base,
        )?;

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
                let name = publisher::run_name(generation, 1);
                let path = publisher::publish_immutable(&self.directory, &name, residual_bytes)?;
                let reopened_bytes = fs::read(path).map_err(manifest::io_error)?;
                let reopened =
                    ImmutableRun::open(reopened_bytes.clone(), self.config.columnar.clone())?;
                if reopened.all_rows()? != built_run.all_rows()? {
                    return Err(corrupt(
                        "published residual run differs from constructed run",
                    ));
                }
                next_bindings.push(manifest::bind_run(
                    publisher::file_id(generation, 1),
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
            format_version: 3,
            generation,
            base_watermark: target,
            durable_delta_watermark: durable,
            base: Some(base_binding),
            runs: next_bindings,
        };
        let retired = lifecycle::retired_between(
            &old_manifest,
            old_base.as_ref(),
            &old_runs,
            &next_manifest,
        )?;
        let manifest_bytes = manifest::encode(&next_manifest, &self.config)?;
        publisher::publish_manifest(&self.directory, &manifest_bytes)?;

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
        state.base = Some(Arc::new(reopened_base));
        state.runs = next_runs;
        state.retired.extend(retired);
        state.delta = next_delta;
        state.last_error_code = None;
        Ok(Checkpoint {
            commit_seq: target,
            manifest_digest: Digest::blake3(&manifest_bytes),
        })
    }
}
