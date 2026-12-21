use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use cognivium_common::{Result, StableError};
use cognivium_storage_delta::{
    CompactionBuildStats, SortedRunEncoder, coalesce_run_into_with_codecs_and_memory,
    compact_run_into_with_codecs_and_memory,
};
use cognivium_types::CommitSeq;

use crate::source_policy::{self, MergeKind, MergePlan};
use crate::transaction::online::BuildGate;
use crate::{LocalStorage, corrupt, lifecycle, limit};
use crate::{manifest, publisher, run_writer};

impl LocalStorage {
    pub(crate) fn freeze_locked(&self) -> Result<bool> {
        if self.encrypted {
            return self.freeze_encrypted_locked();
        }
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        self.ensure_freeze_source_budget_locked()?;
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
        let mut inventory = self.output_inventory(old_manifest.generation)?;
        let generation = inventory.next_generation();
        let mut admission = inventory.admit_file(
            lifecycle::maximum_output_bytes(1, &self.config)?,
            &self.config,
        )?;
        let name = publisher::run_name(generation, 0);
        let staged = publisher::stage_immutable_governed(&self.directory, &name, &self.device_io)?;
        let mut encoder = SortedRunEncoder::with_sink_and_codecs_and_memory(
            staged,
            start,
            end,
            0,
            self.config.columnar.clone(),
            self.column_codecs.clone(),
            self.row_group_cache.encode_memory_pool(),
        )?;
        for row in rows.cursor().filter(|row| row.commit_seq <= end) {
            encoder.push((**row).clone())?;
        }
        drop(rows);
        let (staged, encoded) = encoder.finish_into()?;
        inventory.record_staged_file(
            &mut admission,
            crate::usize_to_u64(encoded.encoded_bytes)?,
            &self.config,
        )?;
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
            self.column_codecs.clone(),
            &self.device_io,
        )?;
        let binding = manifest::bind_run(
            publisher::file_id(generation, 0),
            name,
            published.encoded_bytes,
            published.digest,
            published.crc32,
            &published.run,
            self.column_codecs.as_ref(),
        )?;
        drop(admission);
        let mut next_manifest = old_manifest.clone();
        next_manifest.generation = generation;
        next_manifest.durable_delta_watermark = end;
        next_manifest.runs.push(binding);
        manifest::upgrade_for_publish(&mut next_manifest);
        let manifest_bytes = manifest::encode(&next_manifest, &self.config)?;
        inventory.admit_manifest(manifest_bytes.len(), &self.config)?;
        old_runs.push(Arc::new(published.run));
        let next_view = self.next_file_view(next_manifest, old_bases, old_runs)?;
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
        let freezes_total = state
            .freezes_total
            .checked_add(1)
            .ok_or_else(|| limit("freeze counter overflow"))?;
        let publication = self.before_install(self.publish_manifest(&manifest_bytes)?)?;
        state.file_view = next_view;
        state.delta = next_delta;
        state.freezes_total = freezes_total;
        state.last_error_code = None;
        self.complete_publication(publication)?;
        Ok(true)
    }

    pub(crate) fn compact_until_stable_locked(&self) -> Result<usize> {
        self.compact_locked(None)
    }

    pub(crate) fn compact_online_locked(&self, gate: &mut BuildGate<'_>) -> Result<usize> {
        self.compact_locked(Some(gate))
    }

    fn compact_locked(&self, mut gate: Option<&mut BuildGate<'_>>) -> Result<usize> {
        self.require_plaintext_maintenance()?;
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        self.best_effort_reclaim_locked();
        let mut compacted = 0usize;
        while self.compact_once_locked(gate.as_deref_mut())? {
            compacted = compacted
                .checked_add(1)
                .ok_or_else(|| limit("compaction count overflow"))?;
            self.best_effort_reclaim_locked();
        }
        self.best_effort_reclaim_locked();
        Ok(compacted)
    }

    fn compact_once_locked(&self, mut gate: Option<&mut BuildGate<'_>>) -> Result<bool> {
        let started = Instant::now();
        if let Some(gate) = gate.as_deref_mut() {
            gate.attempted.stage = "plan";
            gate.attempted.input_bytes = 0;
            gate.attempted.durable = CommitSeq(0);
        }
        let capture = {
            let state = self.read_state()?;
            let Some(plan) = self.select_compaction(&state)? else {
                return Ok(false);
            };
            (
                state.file_view.manifest.clone(),
                state.file_view.bases.clone(),
                state.file_view.runs.clone(),
                plan,
            )
        };
        let (old_manifest, old_bases, old_runs, plan) = capture;
        if let Some(gate) = gate.as_deref_mut() {
            gate.attempted.durable = old_manifest.durable_delta_watermark;
            gate.attempted.stage = "inventory";
            gate.open();
        }
        let MergePlan { start, end, kind } = plan;
        let mut inventory = self.output_inventory(old_manifest.generation)?;
        let generation = inventory.next_generation();
        let mut admission = inventory.admit_file(
            lifecycle::maximum_output_bytes(1, &self.config)?,
            &self.config,
        )?;
        let input_total = old_runs[start..end].iter().try_fold(0usize, |total, run| {
            total
                .checked_add(run.encoded_len())
                .ok_or_else(|| limit("compaction input byte count overflow"))
        })?;
        if let Some(gate) = gate.as_deref_mut() {
            gate.attempted.input_bytes = input_total;
            gate.attempted.stage = "stage";
        }
        let inputs = old_runs[start..end]
            .iter()
            .map(Arc::as_ref)
            .collect::<Vec<_>>();
        let name = publisher::run_name(generation, 0);
        let staged = publisher::stage_immutable_governed(&self.directory, &name, &self.device_io)?;
        if let Some(gate) = gate.as_deref_mut() {
            gate.attempted.stage = "encode";
        }
        let (staged, build, encoded) = match kind {
            MergeKind::Promote(output_level) => compact_run_into_with_codecs_and_memory(
                &inputs,
                output_level,
                self.config.columnar.clone(),
                staged,
                self.column_codecs.clone(),
                self.row_group_cache.encode_memory_pool(),
            )?,
            MergeKind::Coalesce => coalesce_run_into_with_codecs_and_memory(
                &inputs,
                self.config.columnar.clone(),
                staged,
                self.column_codecs.clone(),
                self.row_group_cache.encode_memory_pool(),
            )?,
        };
        if let Some(gate) = gate.as_deref_mut() {
            gate.attempted.stage = "capacity";
        }
        if build.input_bytes != input_total || build.output_bytes != encoded.encoded_bytes {
            return Err(corrupt("compaction byte accounting is inconsistent"));
        }
        inventory.record_staged_file(
            &mut admission,
            crate::usize_to_u64(encoded.encoded_bytes)?,
            &self.config,
        )?;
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
        if let Some(gate) = gate.as_deref_mut() {
            gate.attempted.stage = "run";
        }
        let published = run_writer::publish(
            staged,
            encoded,
            self.config.columnar.clone(),
            self.row_group_cache.clone(),
            self.column_codecs.clone(),
            &self.device_io,
        )?;
        let binding = manifest::bind_run(
            publisher::file_id(generation, 0),
            name,
            published.encoded_bytes,
            published.digest,
            published.crc32,
            &published.run,
            self.column_codecs.as_ref(),
        )?;
        drop(admission);
        if let Some(gate) = gate.as_deref_mut() {
            gate.attempted.stage = "view";
        }
        let mut next_manifest = old_manifest.clone();
        next_manifest.generation = generation;
        next_manifest.runs.splice(start..end, [binding]);
        manifest::upgrade_for_publish(&mut next_manifest);
        let retired =
            lifecycle::retired_between(&old_manifest, &old_bases, &old_runs, &next_manifest)?;
        let manifest_bytes = manifest::encode(&next_manifest, &self.config)?;
        inventory.admit_manifest(manifest_bytes.len(), &self.config)?;
        let mut next_runs = old_runs;
        next_runs.splice(start..end, [Arc::new(published.run)]);
        let next_view = self.next_file_view(next_manifest, old_bases, next_runs)?;
        // No state lock is held while draining an in-flight writer. The
        // original file view is still protected by maintenance.
        if let Some(gate) = gate {
            gate.attempted.stage = "install";
            gate.close()?;
        }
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
        let compactions_total = state
            .compactions_total
            .checked_add(1)
            .ok_or_else(|| limit("compaction counter overflow"))?;
        state
            .retired
            .try_reserve(retired.len())
            .map_err(|_| source_policy::backpressure("compaction retirement allocation failed"))?;
        let publication = self.before_install(self.publish_manifest(&manifest_bytes)?)?;
        state.file_view = next_view;
        state.retired.extend(retired);
        self.record_compaction_statistics(&mut state, kind, build, compactions_total, started);
        self.complete_publication(publication)?;
        Ok(true)
    }

    pub(crate) fn record_compaction_statistics(
        &self,
        state: &mut crate::State,
        kind: MergeKind,
        build: CompactionBuildStats,
        compactions_total: u64,
        started: Instant,
    ) {
        state.compactions_total = compactions_total;
        if kind == MergeKind::Coalesce {
            self.source_policy.coalesces.fetch_add(1, Ordering::Relaxed);
            self.source_policy
                .coalesce_input_bytes
                .fetch_add(build.input_bytes as u64, Ordering::Relaxed);
            self.source_policy
                .coalesce_output_bytes
                .fetch_add(build.output_bytes as u64, Ordering::Relaxed);
            self.source_policy.coalesce_elapsed_micros.fetch_add(
                u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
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
    }

    pub(crate) fn select_compaction(&self, state: &crate::State) -> Result<Option<MergePlan>> {
        let search = source_policy::select_scoped(
            &state.file_view.runs,
            state.file_view.range_sources,
            &self.config,
            &state.file_view.coverage,
        )?;
        self.source_policy
            .plan_candidates
            .fetch_add(search.candidates as u64, Ordering::Relaxed);
        if search.exhausted {
            self.source_policy
                .plan_budget_exhaustions
                .fetch_add(1, Ordering::Relaxed);
            return Err(backpressure("source compaction planning budget exhausted"));
        }
        Ok(search.plan)
    }

    fn ensure_freeze_source_budget_locked(&self) -> Result<()> {
        for attempt in 0..2 {
            let peak = {
                let state = self.read_state()?;
                if state.head == state.file_view.manifest.durable_delta_watermark {
                    return Ok(());
                }
                let delta = state.delta.snapshot();
                let range = delta
                    .resource_range()
                    .map(|(a, b)| (a.as_str(), b.as_str()));
                source_policy::projected_freeze_peak_scoped(
                    &state.file_view.runs,
                    range,
                    &state.file_view.coverage,
                )?
            };
            if peak <= self.config.range_source_hard_limit {
                return Ok(());
            }
            if attempt == 0 {
                self.compact_until_stable_locked()?;
            } else {
                self.source_policy
                    .freeze_rejections
                    .fetch_add(1, Ordering::Relaxed);
                return Err(backpressure(
                    "freezing the committed memtable would exceed the persistent range source hard limit",
                ));
            }
        }
        unreachable!("bounded source pressure retry")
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
