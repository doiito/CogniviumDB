//! Range-local physical relocation with an independent global coverage ledger.
#[cfg(test)]
mod bench;
mod plan;
mod writer;

use std::time::Instant;

use cognivium_common::{Digest, Result, StableError, range_watermark::KeyRange};
use cognivium_storage_api::{CheckpointRange, RangeCheckpoint};
use cognivium_types::{CommitSeq, ResourceId};

use crate::{LocalStorage, corrupt, lifecycle, manifest, publisher};
use plan::RangePlan;

impl LocalStorage {
    pub(crate) fn checkpoint_range_impl(
        &self,
        requested: &CheckpointRange,
        target: CommitSeq,
    ) -> Result<RangeCheckpoint> {
        let started = Instant::now();
        for key in requested.start.iter().chain(&requested.end) {
            if key.as_str().len() > self.config.columnar.max_resource_id_bytes {
                return Err(StableError::new(
                    "INVALID_CHECKPOINT_RANGE",
                    "range endpoint exceeds storage key limit",
                ));
            }
        }
        let range = requested
            .key_range()
            .map_err(|error| StableError::new("INVALID_CHECKPOINT_RANGE", error.message))?;
        let _maintenance = self.lock_maintenance()?;
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        // Invalid requests cannot trigger a successful freeze as a side effect.
        let durable = {
            let state = self.read_state()?;
            if target > state.head {
                return Err(StableError::new(
                    "SNAPSHOT_TOO_NEW",
                    "range checkpoint target is newer than storage head",
                ));
            }
            plan::advance(&state.file_view.coverage, &range, target)?;
            state.file_view.manifest.durable_delta_watermark
        };
        let mut result = (|| {
            let mut prefix_checkpoint = None;
            let mut preparation_freeze = false;
            if target > durable {
                match self.freeze_locked() {
                    Ok(frozen) => preparation_freeze = frozen,
                    Err(error) if error.code == "STORAGE_BACKPRESSURE" => {
                        let has_work = self
                            .read_state()?
                            .file_view
                            .coverage
                            .intersecting(&range)
                            .iter()
                            .any(|band| band.watermark < durable);
                        if !has_work {
                            return Err(error);
                        }
                        // This prefix is a separate committed maintenance step.
                        // A later retry failure does not undo its safe publication.
                        let prefix =
                            self.checkpoint_range_locked(requested, range.clone(), durable)?;
                        prefix_checkpoint = Some(prefix.stats);
                        self.best_effort_reclaim_locked();
                        preparation_freeze = self.freeze_locked()?;
                    }
                    Err(error) => return Err(error),
                }
            }
            let mut receipt = self.checkpoint_range_locked(requested, range, target)?;
            receipt.prefix_checkpoint = prefix_checkpoint;
            receipt.preparation_freeze = preparation_freeze;
            Ok(receipt)
        })();
        if let Err(error) = &result {
            if let Ok(mut state) = self.state.write() {
                state.last_error_code = Some(error.code.clone());
            }
        }
        self.best_effort_reclaim_locked();
        if let Ok(receipt) = &mut result {
            receipt.total_elapsed_micros = elapsed(started);
        }
        result
    }

    fn checkpoint_range_locked(
        &self,
        requested: &CheckpointRange,
        range: KeyRange<ResourceId>,
        target: CommitSeq,
    ) -> Result<RangeCheckpoint> {
        let started = Instant::now();
        let mut plan = RangePlan::new(self, range, target)?;
        let generation = publisher::next_generation(
            &self.directory,
            plan.previous.manifest.generation,
            self.config.max_directory_entries,
            &self.device_io,
            &self.metadata_memory,
        )?;
        let next_view = writer::write_outputs(self, &mut plan, generation)?;
        let retired = lifecycle::retired_between(
            &plan.previous.manifest,
            &plan.previous.bases,
            &plan.previous.runs,
            &next_view.manifest,
        )?;
        let bytes = manifest::encode(&next_view.manifest, &self.config)?;
        let digest = Digest::blake3(&bytes);
        lifecycle::ensure_output_space(
            &self.directory,
            0,
            0,
            &self.config,
            &self.device_io,
            &self.metadata_memory,
        )?;
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if state.head != plan.head
            || state.file_view.manifest.generation != plan.previous.manifest.generation
        {
            return Err(corrupt("storage state changed during range checkpoint"));
        }
        let count = state
            .range_checkpoints_total
            .checked_add(1)
            .ok_or_else(|| crate::limit("range checkpoint counter overflow"))?;
        state.retired.try_reserve(retired.len()).map_err(|_| {
            crate::source_policy::backpressure("range retirement allocation failed")
        })?;
        let mut receipt = RangeCheckpoint {
            range: requested.clone(),
            range_watermark: target,
            global_base_watermark: next_view.manifest.base_watermark,
            durable_delta_watermark: next_view.manifest.durable_delta_watermark,
            generation,
            manifest_digest: digest,
            stats: plan.stats.clone(),
            prefix_checkpoint: None,
            preparation_freeze: false,
            total_elapsed_micros: plan.stats.elapsed_micros,
        };
        // All fallible admission, allocations and CAS precede publication.
        let publication = self.before_install(self.publish_manifest(&bytes)?)?;
        plan.stats.elapsed_micros = elapsed(started);
        receipt.stats.elapsed_micros = plan.stats.elapsed_micros;
        receipt.total_elapsed_micros = plan.stats.elapsed_micros;
        state.file_view = next_view;
        state.retired.extend(retired);
        state.range_checkpoints_total = count;
        state.last_range_checkpoint = Some(plan.stats);
        state.last_error_code = None;
        self.complete_publication(publication)?;
        Ok(receipt)
    }
}

fn elapsed(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}
