use std::fs;
use std::sync::Arc;
use std::time::Instant;

use cognivium_common::{Result, StableError};
use cognivium_storage_delta::{ImmutableRun, compact_run_bytes};
use cognivium_types::CommitSeq;

use crate::{LocalStorage, corrupt, lifecycle, limit};
use crate::{manifest, publisher};

impl LocalStorage {
    pub(crate) fn freeze_locked(&self) -> Result<bool> {
        self.best_effort_reclaim_locked();
        let capture = {
            let state = self.read_state()?;
            if state.head == state.manifest.durable_delta_watermark {
                return Ok(false);
            }
            let l0_runs = state
                .manifest
                .runs
                .iter()
                .filter(|run| run.level == 0)
                .count();
            if state.runs.len() >= self.config.max_active_runs
                || l0_runs >= self.config.l0_hard_runs
            {
                return Err(backpressure("active delta runs reached their hard limit"));
            }
            let start = state
                .manifest
                .durable_delta_watermark
                .0
                .checked_add(1)
                .map(CommitSeq)
                .ok_or_else(|| limit("delta coverage sequence exhausted"))?;
            let end = state.head;
            let rows = state.delta.snapshot().rows_through(end);
            let mut next_delta = state.delta.clone();
            next_delta.remove_through(end)?;
            (
                state.manifest.clone(),
                start,
                end,
                rows,
                next_delta,
                state.runs.clone(),
            )
        };
        let (old_manifest, start, end, rows, next_delta, old_runs) = capture;
        lifecycle::ensure_output_space(
            &self.directory,
            lifecycle::maximum_output_bytes(1, &self.config)?,
            1,
            &self.config,
        )?;
        let bytes = ImmutableRun::encode_sorted(rows, start, end, 0, self.config.columnar.clone())?;
        lifecycle::ensure_output_space(
            &self.directory,
            crate::usize_to_u64(bytes.len())?,
            1,
            &self.config,
        )?;
        let output_bytes = bytes.len();
        let active_bytes = old_runs.iter().try_fold(output_bytes, |total, run| {
            total
                .checked_add(run.encoded_bytes().len())
                .ok_or_else(|| limit("active run byte count overflow"))
        })?;
        if active_bytes > self.config.max_active_run_bytes {
            return Err(backpressure(
                "active delta run bytes reached their hard limit",
            ));
        }
        let generation = publisher::next_generation(&self.directory, old_manifest.generation)?;
        let name = publisher::run_name(generation, 0);
        let published = publisher::publish_immutable(&self.directory, &name, &bytes)?;
        let reopened_bytes = fs::read(published).map_err(manifest::io_error)?;
        if reopened_bytes != bytes {
            return Err(corrupt("published delta run differs from constructed run"));
        }
        drop(bytes);
        let reopened = ImmutableRun::open_with_cache(
            reopened_bytes.clone(),
            self.config.columnar.clone(),
            self.row_group_cache.clone(),
        )?;
        let binding = manifest::bind_run(
            publisher::file_id(generation, 0),
            name,
            &reopened_bytes,
            &reopened,
        )?;
        let mut next_manifest = old_manifest.clone();
        next_manifest.generation = generation;
        next_manifest.durable_delta_watermark = end;
        next_manifest.runs.push(binding);
        let manifest_bytes = manifest::encode(&next_manifest, &self.config)?;
        publisher::publish_manifest(&self.directory, &manifest_bytes)?;

        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if state.manifest.generation != old_manifest.generation
            || state.manifest.base_watermark != old_manifest.base_watermark
            || state.manifest.durable_delta_watermark != old_manifest.durable_delta_watermark
            || state.head != end
        {
            return Err(corrupt("storage state changed during delta freeze"));
        }
        state.manifest = next_manifest;
        state.runs.push(Arc::new(reopened));
        state.delta = next_delta;
        state.freezes_total = state
            .freezes_total
            .checked_add(1)
            .ok_or_else(|| limit("freeze counter overflow"))?;
        state.last_error_code = None;
        Ok(true)
    }

    pub(crate) fn compact_until_stable_locked(&self) -> Result<usize> {
        self.best_effort_reclaim_locked();
        let mut compacted = 0usize;
        while self.compact_once_locked()? {
            compacted = compacted
                .checked_add(1)
                .ok_or_else(|| limit("compaction count overflow"))?;
            self.best_effort_reclaim_locked();
        }
        self.best_effort_reclaim_locked();
        Ok(compacted)
    }

    fn compact_once_locked(&self) -> Result<bool> {
        let started = Instant::now();
        let capture = {
            let state = self.read_state()?;
            let Some((start, end, level)) = self.select_compaction(&state)? else {
                return Ok(false);
            };
            (
                state.manifest.clone(),
                state.bases.clone(),
                state.runs.clone(),
                start,
                end,
                level,
            )
        };
        let (old_manifest, old_bases, old_runs, start, end, level) = capture;
        lifecycle::ensure_output_space(
            &self.directory,
            lifecycle::maximum_output_bytes(1, &self.config)?,
            1,
            &self.config,
        )?;
        let input_total = old_runs[start..end].iter().try_fold(0usize, |total, run| {
            total
                .checked_add(run.encoded_bytes().len())
                .ok_or_else(|| limit("compaction input byte count overflow"))
        })?;
        let inputs = old_runs[start..end]
            .iter()
            .map(Arc::as_ref)
            .collect::<Vec<_>>();
        let output_level = level
            .checked_add(1)
            .ok_or_else(|| limit("compaction level exhausted"))?;
        let (bytes, build) =
            compact_run_bytes(&inputs, output_level, self.config.columnar.clone())?;
        if build.input_bytes != input_total || build.output_bytes != bytes.len() {
            return Err(corrupt("compaction byte accounting is inconsistent"));
        }
        lifecycle::ensure_output_space(
            &self.directory,
            crate::usize_to_u64(bytes.len())?,
            1,
            &self.config,
        )?;
        let old_total = old_runs.iter().try_fold(0usize, |total, run| {
            total
                .checked_add(run.encoded_bytes().len())
                .ok_or_else(|| limit("active run byte count overflow"))
        })?;
        let output_bytes = bytes.len();
        let next_total = old_total
            .checked_sub(input_total)
            .and_then(|value| value.checked_add(output_bytes))
            .ok_or_else(|| limit("compaction output byte count overflow"))?;
        if next_total > self.config.max_active_run_bytes {
            return Err(backpressure(
                "compaction output exceeds active run byte limit",
            ));
        }
        let generation = publisher::next_generation(&self.directory, old_manifest.generation)?;
        let name = publisher::run_name(generation, 0);
        let published = publisher::publish_immutable(&self.directory, &name, &bytes)?;
        let reopened_bytes = fs::read(published).map_err(manifest::io_error)?;
        if reopened_bytes != bytes {
            return Err(corrupt(
                "published compacted run differs from constructed run",
            ));
        }
        drop(bytes);
        let reopened = ImmutableRun::open_with_cache(
            reopened_bytes.clone(),
            self.config.columnar.clone(),
            self.row_group_cache.clone(),
        )?;
        let binding = manifest::bind_run(
            publisher::file_id(generation, 0),
            name,
            &reopened_bytes,
            &reopened,
        )?;
        let mut next_manifest = old_manifest.clone();
        next_manifest.generation = generation;
        next_manifest.runs.splice(start..end, [binding]);
        let retired =
            lifecycle::retired_between(&old_manifest, &old_bases, &old_runs, &next_manifest)?;
        let manifest_bytes = manifest::encode(&next_manifest, &self.config)?;
        publisher::publish_manifest(&self.directory, &manifest_bytes)?;

        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if state.manifest.generation != old_manifest.generation
            || state.manifest.base_watermark != old_manifest.base_watermark
            || state.manifest.durable_delta_watermark != old_manifest.durable_delta_watermark
        {
            return Err(corrupt("storage state changed during delta compaction"));
        }
        state.manifest = next_manifest;
        state.runs.splice(start..end, [Arc::new(reopened)]);
        state.retired.extend(retired);
        state.compactions_total = state
            .compactions_total
            .checked_add(1)
            .ok_or_else(|| limit("compaction counter overflow"))?;
        state.last_compaction_input_rows = build.input_rows;
        state.last_compaction_input_bytes = build.input_bytes;
        state.last_compaction_output_rows = build.output_rows;
        state.last_compaction_output_bytes = build.output_bytes;
        state.last_compaction_max_buffered_rows = build.maximum_buffered_rows;
        state.last_compaction_max_buffered_bytes = build.maximum_buffered_estimated_bytes;
        state.last_compaction_elapsed_micros =
            u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        state.compaction_max_input_rows = state.compaction_max_input_rows.max(build.input_rows);
        state.compaction_max_input_bytes = state.compaction_max_input_bytes.max(build.input_bytes);
        state.compaction_max_buffered_rows = state
            .compaction_max_buffered_rows
            .max(build.maximum_buffered_rows);
        state.compaction_max_buffered_bytes = state
            .compaction_max_buffered_bytes
            .max(build.maximum_buffered_estimated_bytes);
        state.last_error_code = None;
        Ok(true)
    }

    fn select_compaction(&self, state: &crate::State) -> Result<Option<(usize, usize, u8)>> {
        let fan_in = self.config.compaction_fan_in;
        if state.runs.len() < fan_in || state.runs.len() != state.manifest.runs.len() {
            return Ok(None);
        }
        for start in 0..=state.runs.len() - fan_in {
            let level = state.manifest.runs[start].level;
            let end = start + fan_in;
            if level >= self.config.max_run_level
                || state.manifest.runs[start..end]
                    .iter()
                    .any(|run| run.level != level)
            {
                continue;
            }
            let bytes = state.runs[start..end]
                .iter()
                .try_fold(0usize, |total, run| {
                    total
                        .checked_add(run.encoded_bytes().len())
                        .ok_or_else(|| limit("compaction input byte count overflow"))
                })?;
            if bytes <= self.config.max_compaction_bytes {
                return Ok(Some((start, end, level)));
            }
        }
        Ok(None)
    }

    pub(crate) fn record_maintenance_error(&self, error: &StableError) -> Result<()> {
        self.state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?
            .last_error_code = Some(error.code.clone());
        Ok(())
    }
}

fn backpressure(message: impl Into<String>) -> StableError {
    StableError {
        code: "STORAGE_BACKPRESSURE".into(),
        message: message.into(),
        retryable: true,
    }
}
