//! One authenticated Delta freeze generation. The caller installs its WAL-
//! proven in-memory Delta change only after this owner returns successfully.

use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_resource_governor::IoContext;
use cognivium_storage_columnar::PhysicalRow;
use cognivium_storage_delta::SortedRunEncoder;
use cognivium_types::CommitSeq;

use super::immutable_writer::{PreparedDataOutput, PreparedDataOutputs};
use super::{EncryptedManifest, EncryptedManifestFiles, corrupt, limit};
use crate::manifest::{self, FileRole};
use crate::read_view::FileReadView;

#[derive(Debug)]
pub(crate) struct FrozenDeltaPublication {
    pub manifest: EncryptedManifest,
    pub file_view: Arc<FileReadView>,
    pub rows: usize,
    pub encoded_bytes: usize,
}

#[derive(Debug)]
pub(crate) struct PreparedDeltaFreeze {
    pub manifest: EncryptedManifest,
    pub rows: usize,
    pub encoded_bytes: usize,
    origin: Arc<crate::physical_metrics::PhysicalMetrics>,
    parent: Option<[u8; 32]>,
    created_generation: u64,
    created_bytes: u64,
    data: PreparedDataOutput,
}

impl PreparedDeltaFreeze {
    pub(crate) fn prepared_data_outputs(&self) -> PreparedDataOutputs<'_> {
        PreparedDataOutputs::single(self.manifest.physical.len().saturating_sub(1), &self.data)
    }

    pub(crate) fn into_publication(self, file_view: Arc<FileReadView>) -> FrozenDeltaPublication {
        FrozenDeltaPublication {
            manifest: self.manifest,
            file_view,
            rows: self.rows,
            encoded_bytes: self.encoded_bytes,
        }
    }
}

impl EncryptedManifestFiles<'_> {
    pub(crate) fn freeze_delta(
        &mut self,
        previous: &EncryptedManifest,
        start: CommitSeq,
        end: CommitSeq,
        rows: impl IntoIterator<Item = PhysicalRow>,
    ) -> Result<FrozenDeltaPublication> {
        let prepared = self.prepare_delta_freeze(previous, start, end, rows)?;
        let file_view = self.publish_prepared_delta(previous, &prepared)?;
        Ok(prepared.into_publication(file_view))
    }

    pub(crate) fn prepare_delta_freeze(
        &mut self,
        previous: &EncryptedManifest,
        start: CommitSeq,
        end: CommitSeq,
        rows: impl IntoIterator<Item = PhysicalRow>,
    ) -> Result<PreparedDeltaFreeze> {
        self.prepare_delta_freeze_with_creation_hook(previous, start, end, rows, || Ok(None))
    }

    pub(crate) fn prepare_fenced_delta_freeze<'f>(
        &mut self,
        previous: &EncryptedManifest,
        start: CommitSeq,
        end: CommitSeq,
        rows: impl IntoIterator<Item = PhysicalRow>,
        fence: &'f cognivium_common::publication::RecoveryFence,
    ) -> Result<(
        PreparedDeltaFreeze,
        cognivium_common::publication::IoAttempt<'f>,
    )> {
        use crate::publisher::staging_cleanup::CleanupReceipt;
        use cognivium_common::publication::PublicationPhase;
        let memory = self.memory;
        let mut responsibility = None;
        let prepared =
            self.prepare_delta_freeze_with_creation_hook(previous, start, end, rows, || {
                let (receipt, tracker) = CleanupReceipt::new(memory)?;
                responsibility = Some((fence.begin_io(PublicationPhase::DataWrite)?, receipt));
                Ok(Some(tracker))
            });
        match (prepared, responsibility) {
            (Ok(prepared), Some((attempt, _))) => Ok((prepared, attempt)),
            (Ok(_), None) => Err(crate::corrupt(
                "encrypted freeze skipped creation responsibility",
            )),
            (Err(error), responsibility) => {
                if let Some((attempt, receipt)) = responsibility
                    && receipt.abandoned()
                {
                    attempt.complete();
                }
                Err(error)
            }
        }
    }

    fn prepare_delta_freeze_with_creation_hook(
        &mut self,
        previous: &EncryptedManifest,
        start: CommitSeq,
        end: CommitSeq,
        rows: impl IntoIterator<Item = PhysicalRow>,
        before_create: impl FnOnce()
            -> Result<Option<crate::publisher::staging_cleanup::CleanupTracker>>,
    ) -> Result<PreparedDeltaFreeze> {
        let context = IoContext::maintenance();
        let _context = context.enter()?;
        self.current_head_for(previous)?;
        if previous.logical.durable_delta_watermark.0.checked_add(1) != Some(start.0) || end < start
        {
            return Err(corrupt());
        }
        let l0_runs = previous
            .logical
            .runs
            .iter()
            .filter(|run| run.level == 0)
            .count();
        if previous.logical.runs.len() >= self.config.max_active_runs
            || l0_runs >= self.config.l0_hard_runs
        {
            return Err(backpressure());
        }
        let generation = previous.generation.checked_add(1).ok_or_else(limit)?;
        let parent = self.control_parent();
        let staged =
            self.stage_file_with_creation_hook(generation, 0, FileRole::DeltaRun, before_create)?;
        let name = staged.name().to_owned();
        let mut encoder = SortedRunEncoder::with_sink_and_codecs_and_memory(
            staged,
            start,
            end,
            0,
            self.config.columnar.clone(),
            self.readers.codecs.clone(),
            self.readers.cache.encode_memory_pool(),
        )?;
        let mut seen_rows = 0usize;
        let mut min_commit = CommitSeq(0);
        let mut max_commit = CommitSeq(0);
        for row in rows {
            let commit = row.commit_seq;
            encoder.push(row)?;
            seen_rows = seen_rows.checked_add(1).ok_or_else(limit)?;
            if seen_rows == 1 {
                min_commit = commit;
                max_commit = commit;
            } else {
                min_commit = min_commit.min(commit);
                max_commit = max_commit.max(commit);
            }
        }
        let (staged, stats) = encoder.finish_into()?;
        if stats.rows != seen_rows {
            return Err(corrupt());
        }
        let old_bytes = previous
            .logical
            .runs
            .iter()
            .try_fold(0usize, |total, run| {
                total
                    .checked_add(usize::try_from(run.file.bytes).map_err(|_| limit())?)
                    .ok_or_else(limit)
            })?;
        if old_bytes
            .checked_add(stats.encoded_bytes)
            .is_none_or(|bytes| bytes > self.config.max_active_run_bytes)
        {
            return Err(backpressure());
        }
        let (_, physical, data) = staged.finish_for_control()?;
        if physical.logical_bytes != u64::try_from(stats.encoded_bytes).map_err(|_| limit())?
            || Digest::from_blake3_bytes(physical.logical_digest) != stats.digest
        {
            return Err(corrupt());
        }
        let binding = manifest::bind_encoded_run(
            physical.file_id.clone(),
            name,
            &stats,
            manifest::EncodedRunMetadata {
                min_commit,
                max_commit,
                coverage_start: start,
                coverage_end: end,
                level: 0,
            },
            self.readers.codecs,
        )?;
        let mut next = previous.clone();
        next.generation = generation;
        next.logical.generation = generation;
        next.logical.durable_delta_watermark = end;
        next.logical.runs.push(binding);
        let created_bytes = physical.physical_bytes;
        next.physical.push(physical);
        Ok(PreparedDeltaFreeze {
            manifest: next,
            rows: stats.rows,
            encoded_bytes: stats.encoded_bytes,
            origin: self.physical_metrics.clone(),
            parent,
            created_generation: generation,
            created_bytes,
            data,
        })
    }

    /// Reversible contention cleanup, before any Control pointer publication.
    /// Only this owner's uniquely created next-generation ordinal-zero Run is
    /// eligible. The caller fences any uncertain unlink/directory-sync outcome.
    pub(crate) fn discard_prepared_delta(
        &mut self,
        prepared: &PreparedDeltaFreeze,
        before_directory_sync: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        self.discard_unpublished_run(
            super::unpublished_run::UnpublishedRun {
                origin: &prepared.origin,
                parent: prepared.parent,
                generation: prepared.created_generation,
                manifest: &prepared.manifest,
                run_index: prepared
                    .manifest
                    .logical
                    .runs
                    .len()
                    .checked_sub(1)
                    .ok_or_else(corrupt)?,
                physical_bytes: prepared.created_bytes,
            },
            before_directory_sync,
        )
    }

    pub(crate) fn publish_prepared_delta(
        &mut self,
        previous: &EncryptedManifest,
        prepared: &PreparedDeltaFreeze,
    ) -> Result<Arc<FileReadView>> {
        self.current_head_for(previous)?;
        let control = self.prepare_control_publication_with_outputs(
            Some(previous),
            &prepared.manifest,
            None,
            prepared.prepared_data_outputs(),
        )?;
        self.publish_prepared_control(control, &|_| Ok(()))?;
        self.current_view.as_ref().ok_or_else(corrupt).cloned()
    }
}

fn backpressure() -> StableError {
    StableError {
        code: "STORAGE_BACKPRESSURE".into(),
        message: "encrypted Storage Delta freeze exceeds active Run limits".into(),
        retryable: true,
    }
}
