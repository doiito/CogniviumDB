use std::sync::Arc;
use std::time::Instant;

use cognivium_common::{Result, StableError};
use cognivium_storage_delta::{SortedRunEncoder, compact_run_into};
use cognivium_types::CommitSeq;

use crate::{LocalStorage, corrupt, lifecycle, limit};
use crate::{manifest, publisher, run_writer};

impl LocalStorage {
    pub(crate) fn freeze_locked(&self) -> Result<bool> {
        self.best_effort_reclaim_locked();
        let capture = {
            let state = self.read_state()?;
            if state.head == state.file_view.manifest.durable_delta_watermark {
                return Ok(false);
            }
            let l0_runs = state
                .file_view
                .manifest
                .runs
                .iter()
                .filter(|run| run.level == 0)
                .count();
            if state.file_view.runs.len() >= self.config.max_active_runs
                || l0_runs >= self.config.l0_hard_runs
            {
                return Err(backpressure("active delta runs reached their hard limit"));
            }
            let start = state
                .file_view
                .manifest
                .durable_delta_watermark
                .0
                .checked_add(1)
                .map(CommitSeq)
                .ok_or_else(|| limit("delta coverage sequence exhausted"))?;
            let end = state.head;
            let rows = state.delta.snapshot();
            let mut next_delta = state.delta.clone();
            next_delta.remove_through(end)?;
            (
                state.file_view.manifest.clone(),
                start,
                end,
                rows,
                next_delta,
                state.file_view.runs.clone(),
                state.file_view.bases.clone(),
            )
        };
        let (old_manifest, start, end, rows, next_delta, mut old_runs, old_bases) = capture;
        lifecycle::ensure_output_space(
            &self.directory,
            lifecycle::maximum_output_bytes(1, &self.config)?,
            2,
            &self.config,
        )?;
        let generation = publisher::next_generation(&self.directory, old_manifest.generation)?;
        let name = publisher::run_name(generation, 0);
        let staged = publisher::stage_immutable(&self.directory, &name)?;
        let mut encoder =
            SortedRunEncoder::with_sink(staged, start, end, 0, self.config.columnar.clone())?;
        for row in rows.cursor().filter(|row| row.commit_seq <= end) {
            encoder.push((**row).clone())?;
        }
        drop(rows);
        let (staged, encoded) = encoder.finish_into()?;
        lifecycle::ensure_output_space(&self.directory, 0, 1, &self.config)?;
        let output_bytes = encoded.encoded_bytes;
        let active_bytes = old_runs.iter().try_fold(output_bytes, |total, run| {
            total
                .checked_add(run.encoded_len())
                .ok_or_else(|| limit("active run byte count overflow"))
        })?;
        if active_bytes > self.config.max_active_run_bytes {
            return Err(backpressure(
                "active delta run bytes reached their hard limit",
            ));
        }
        let published = run_writer::publish(
            staged,
            encoded,
            self.config.columnar.clone(),
            self.row_group_cache.clone(),
        )?;
        let binding = manifest::bind_run(
            publisher::file_id(generation, 0),
            name,
            published.encoded_bytes,
            published.digest,
            published.crc32,
            &published.run,
        )?;
        let mut next_manifest = old_manifest.clone();
        next_manifest.generation = generation;
        next_manifest.durable_delta_watermark = end;
        next_manifest.runs.push(binding);
        let manifest_bytes = manifest::encode(&next_manifest, &self.config)?;
        old_runs.push(Arc::new(published.run));
        let next_view =
            crate::read_view::FileReadView::new(next_manifest, old_bases, old_runs, &self.config)?;
        publisher::publish_manifest(&self.directory, &manifest_bytes)?;

        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if state.file_view.manifest.generation != old_manifest.generation
            || state.file_view.manifest.base_watermark != old_manifest.base_watermark
            || state.file_view.manifest.durable_delta_watermark
                != old_manifest.durable_delta_watermark
            || state.head != end
        {
            return Err(corrupt("storage state changed during delta freeze"));
        }
        state.file_view = next_view;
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
                state.file_view.manifest.clone(),
                state.file_view.bases.clone(),
                state.file_view.runs.clone(),
                start,
                end,
                level,
            )
        };
        let (old_manifest, old_bases, old_runs, start, end, level) = capture;
        lifecycle::ensure_output_space(
            &self.directory,
            lifecycle::maximum_output_bytes(1, &self.config)?,
            2,
            &self.config,
        )?;
        let input_total = old_runs[start..end].iter().try_fold(0usize, |total, run| {
            total
                .checked_add(run.encoded_len())
                .ok_or_else(|| limit("compaction input byte count overflow"))
        })?;
        let inputs = old_runs[start..end]
            .iter()
            .map(Arc::as_ref)
            .collect::<Vec<_>>();
        let output_level = level
            .checked_add(1)
            .ok_or_else(|| limit("compaction level exhausted"))?;
        let generation = publisher::next_generation(&self.directory, old_manifest.generation)?;
        let name = publisher::run_name(generation, 0);
        let staged = publisher::stage_immutable(&self.directory, &name)?;
        let (staged, build, encoded) =
            compact_run_into(&inputs, output_level, self.config.columnar.clone(), staged)?;
        if build.input_bytes != input_total || build.output_bytes != encoded.encoded_bytes {
            return Err(corrupt("compaction byte accounting is inconsistent"));
        }
        lifecycle::ensure_output_space(&self.directory, 0, 1, &self.config)?;
        let old_total = old_runs.iter().try_fold(0usize, |total, run| {
            total
                .checked_add(run.encoded_len())
                .ok_or_else(|| limit("active run byte count overflow"))
        })?;
        let output_bytes = encoded.encoded_bytes;
        let next_total = old_total
            .checked_sub(input_total)
            .and_then(|value| value.checked_add(output_bytes))
            .ok_or_else(|| limit("compaction output byte count overflow"))?;
        if next_total > self.config.max_active_run_bytes {
            return Err(backpressure(
                "compaction output exceeds active run byte limit",
            ));
        }
        let published = run_writer::publish(
            staged,
            encoded,
            self.config.columnar.clone(),
            self.row_group_cache.clone(),
        )?;
        let binding = manifest::bind_run(
            publisher::file_id(generation, 0),
            name,
            published.encoded_bytes,
            published.digest,
            published.crc32,
            &published.run,
        )?;
        let mut next_manifest = old_manifest.clone();
        next_manifest.generation = generation;
        next_manifest.runs.splice(start..end, [binding]);
        let retired =
            lifecycle::retired_between(&old_manifest, &old_bases, &old_runs, &next_manifest)?;
        let manifest_bytes = manifest::encode(&next_manifest, &self.config)?;
        let mut next_runs = old_runs;
        next_runs.splice(start..end, [Arc::new(published.run)]);
        let next_view =
            crate::read_view::FileReadView::new(next_manifest, old_bases, next_runs, &self.config)?;
        publisher::publish_manifest(&self.directory, &manifest_bytes)?;

        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if state.file_view.manifest.generation != old_manifest.generation
            || state.file_view.manifest.base_watermark != old_manifest.base_watermark
            || state.file_view.manifest.durable_delta_watermark
                != old_manifest.durable_delta_watermark
        {
            return Err(corrupt("storage state changed during delta compaction"));
        }
        state.file_view = next_view;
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
        if state.file_view.runs.len() < fan_in
            || state.file_view.runs.len() != state.file_view.manifest.runs.len()
        {
            return Ok(None);
        }
        for start in 0..=state.file_view.runs.len() - fan_in {
            let level = state.file_view.manifest.runs[start].level;
            let end = start + fan_in;
            if level >= self.config.max_run_level
                || state.file_view.manifest.runs[start..end]
                    .iter()
                    .any(|run| run.level != level)
            {
                continue;
            }
            let bytes =
                state.file_view.runs[start..end]
                    .iter()
                    .try_fold(0usize, |total, run| {
                        total
                            .checked_add(run.encoded_len())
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
