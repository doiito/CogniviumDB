//! Same-owner, streaming encrypted Run replacement without history removal.
use std::sync::Arc;

use cognivium_common::{Digest, Result, SharedMemoryBudget, StableError};
use cognivium_storage_delta::{
    CompactionBuildStats, coalesce_run_into_with_codecs_and_memory,
    compact_run_into_with_codecs_and_memory,
};
use cognivium_types::CommitSeq;

use super::{EncryptedManifest, EncryptedManifestFiles, FaultPoint, corrupt, limit};
use crate::encrypted_manifest::immutable_writer::{
    EncryptedStageContext, EncryptedStagedImmutable, PreparedDataOutput, PreparedDataOutputs,
};
use crate::manifest::{self, FileRole};
use crate::read_view::FileReadView;
use crate::source_policy::{self, MergeKind, MergePlan};

/// Every detached candidate owns its fee on the original metadata account.
pub(crate) struct AdmittedCompaction {
    view: Arc<FileReadView>,
    plan: MergePlan,
    generation: u64,
    input_bytes: usize,
    active_bytes: usize,
    parent: Option<[u8; 32]>,
    origin: Arc<crate::physical_metrics::PhysicalMetrics>,
    account: SharedMemoryBudget,
    candidate: Option<EncryptedManifest>,
    _metadata_owner: Arc<crate::read_view::MetadataOwner>,
    retirement: Option<super::RetirementAdmission>,
    control_pair: Option<super::AdmittedControlPair>,
}

pub(crate) struct PreparedRunCompaction {
    pub manifest: EncryptedManifest,
    pub build: CompactionBuildStats,
    pub kind: MergeKind,
    admitted: AdmittedCompaction,
    data: PreparedDataOutput,
}

pub(crate) struct PrepaidCompactionFees {
    metadata: Arc<crate::read_view::MetadataOwner>,
    retirement: super::RetirementAdmission,
    plan: MergePlan,
}

impl super::DetachedEncryptedManifestFiles {
    /// Pure quota preflight on the original owner; success still rebinds and
    /// validates the original root before any output preparation.
    pub(crate) fn prepay_compaction(
        &self,
        previous: &EncryptedManifest,
        view: &Arc<FileReadView>,
        plan: MergePlan,
        memory: &SharedMemoryBudget,
    ) -> Result<PrepaidCompactionFees> {
        if !Arc::ptr_eq(view, &self.current_view)
            || previous.logical != view.manifest
            || previous.generation != self.head.generation
            || !self.control.matches_head(&self.head)
            || view
                .metadata_owner
                .as_ref()
                .is_none_or(|owner| !owner.budget.shares_account(memory))
        {
            return Err(stale());
        }
        let inputs = view.runs.get(plan.start..plan.end).ok_or_else(stale)?;
        if inputs.len() < 2 || inputs.len() > self.config.compaction_fan_in {
            return Err(stale());
        }
        let metadata = crate::read_view::MetadataOwner::reserve(&view.manifest, memory)?;
        let next_bound = previous
            .physical
            .len()
            .checked_sub(inputs.len())
            .and_then(|n| n.checked_add(1))
            .ok_or_else(limit)?;
        let context = super::retirement::RetirementContext {
            config: &self.config,
            memory,
            physical_metrics: &self.physical_metrics,
            parent: Some(super::resident_control::head_binding(&self.head)),
            view,
            pending: self.retired.pending(),
        };
        let retirement = context.admit(
            previous,
            view.bases.len() + plan.start..view.bases.len() + plan.end,
            next_bound,
        )?;
        Ok(PrepaidCompactionFees {
            metadata,
            retirement,
            plan,
        })
    }
}

impl EncryptedManifestFiles<'_> {
    pub(crate) fn admit_compaction(
        &self,
        previous: &EncryptedManifest,
        view: &Arc<FileReadView>,
        plan: MergePlan,
        fees: Option<PrepaidCompactionFees>,
    ) -> Result<AdmittedCompaction> {
        self.current_head_for(previous)?;
        if !self
            .current_view
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(old, view))
            || view
                .metadata_owner
                .as_ref()
                .is_none_or(|owner| !owner.budget.shares_account(self.memory))
        {
            return Err(stale());
        }
        let inputs = view.runs.get(plan.start..plan.end).ok_or_else(stale)?;
        if inputs.len() < 2 || inputs.len() > self.config.compaction_fan_in {
            return Err(stale());
        }
        if let MergeKind::Promote(level) = plan.kind
            && (level > self.config.max_run_level
                || inputs[0].level().checked_add(1) != Some(level)
                || inputs.iter().any(|run| run.level() != inputs[0].level()))
        {
            return Err(stale());
        }
        for pair in inputs.windows(2) {
            if pair[0].coverage_end().0.checked_add(1) != Some(pair[1].coverage_start().0) {
                return Err(stale());
            }
        }
        let (input_bytes, rows) =
            inputs
                .iter()
                .try_fold((0_usize, 0_usize), |(bytes, rows), run| {
                    Ok::<_, StableError>((
                        bytes.checked_add(run.encoded_len()).ok_or_else(limit)?,
                        rows.checked_add(run.row_count()).ok_or_else(limit)?,
                    ))
                })?;
        if input_bytes > self.config.max_compaction_bytes
            || rows > self.config.columnar.max_rows
            || source_policy::projected_merge_peak(
                &view.runs,
                plan.start,
                plan.end,
                Some(&view.coverage),
            )? > self.config.range_source_hard_limit
        {
            return Err(source_policy::backpressure(
                "encrypted compaction exceeds original input or source limits",
            ));
        }
        let active_bytes = view.runs.iter().try_fold(0_usize, |bytes, run| {
            bytes.checked_add(run.encoded_len()).ok_or_else(limit)
        })?;
        let generation = previous.generation.checked_add(1).ok_or_else(limit)?;
        let next_bound = previous
            .physical
            .len()
            .checked_sub(inputs.len())
            .and_then(|n| n.checked_add(1))
            .ok_or_else(limit)?;
        let (metadata_owner, retirement) = if let Some(fees) = fees {
            if fees.plan.start != plan.start
                || fees.plan.end != plan.end
                || fees.plan.kind != plan.kind
                || !fees.metadata.budget.shares_account(self.memory)
                || !fees.retirement.matches_owner(self)
            {
                return Err(stale());
            }
            (fees.metadata, fees.retirement)
        } else {
            let metadata = crate::read_view::MetadataOwner::reserve(&view.manifest, self.memory)?;
            let retirement = self.admit_retirement(
                previous,
                view.bases.len() + plan.start..view.bases.len() + plan.end,
                next_bound,
            )?;
            (metadata, retirement)
        };
        let mut candidate = previous.clone();
        retirement.apply_catalog(&mut candidate);
        let control_pair = self.admit_staged_output(FileRole::DeltaRun)?;
        Ok(AdmittedCompaction {
            view: view.clone(),
            plan,
            generation,
            input_bytes,
            active_bytes,
            parent: self.control_parent(),
            origin: self.physical_metrics.clone(),
            account: self.memory.clone(),
            candidate: Some(candidate),
            _metadata_owner: metadata_owner,
            retirement: Some(retirement),
            control_pair: Some(control_pair),
        })
    }

    pub(crate) fn prepare_compaction(
        &mut self,
        mut admitted: AdmittedCompaction,
        before_create: impl FnOnce() -> Result<()>,
    ) -> Result<PreparedRunCompaction> {
        self.check_compaction_owner(&admitted)?;
        self.require_stage_generation(admitted.generation)?;
        let MergePlan { start, end, kind } = admitted.plan;
        let runs = &admitted.view.runs[start..end];
        let inputs = runs.iter().map(Arc::as_ref).collect::<Vec<_>>();
        let control_pair = admitted.control_pair.take().ok_or_else(stale)?;
        let staged = EncryptedStagedImmutable::begin_with_creation_hook(
            EncryptedStageContext {
                database_dir: &self.database_dir,
                config: self.config,
                governor: self.governor,
                memory: self.memory,
                provider: self.provider,
                root: self.root,
                physical_metrics: &self.physical_metrics,
            },
            admitted.generation,
            0,
            FileRole::DeltaRun,
            || before_create().map(|()| None),
        )?
        .with_control_pair(control_pair);
        self.reclaim_ready = false;
        let name = staged.name().to_owned();
        let (staged, build, encoded) = match kind {
            MergeKind::Promote(level) => compact_run_into_with_codecs_and_memory(
                &inputs,
                level,
                self.config.columnar.clone(),
                staged,
                self.readers.codecs.clone(),
                self.readers.cache.encode_memory_pool(),
            )?,
            MergeKind::Coalesce => coalesce_run_into_with_codecs_and_memory(
                &inputs,
                self.config.columnar.clone(),
                staged,
                self.readers.codecs.clone(),
                self.readers.cache.encode_memory_pool(),
            )?,
        };
        if build.input_bytes != admitted.input_bytes
            || build.output_bytes != encoded.encoded_bytes
            || build.output_rows != encoded.rows
            || build.input_rows != build.output_rows
        {
            return Err(corrupt());
        }
        let next_bytes = admitted
            .active_bytes
            .checked_sub(admitted.input_bytes)
            .and_then(|bytes| bytes.checked_add(encoded.encoded_bytes))
            .ok_or_else(limit)?;
        if next_bytes > self.config.max_active_run_bytes {
            return Err(source_policy::backpressure(
                "encrypted compaction output exceeds original active Run byte limit",
            ));
        }
        let (_, physical, data) = staged.finish_for_control()?;
        if physical.logical_bytes != u64::try_from(encoded.encoded_bytes).map_err(|_| limit())?
            || Digest::from_blake3_bytes(physical.logical_digest) != encoded.digest
        {
            return Err(corrupt());
        }
        let min_commit = inputs
            .iter()
            .filter(|run| run.row_count() > 0)
            .map(|run| run.min_commit())
            .min()
            .unwrap_or(CommitSeq(0));
        let max_commit = inputs
            .iter()
            .filter(|run| run.row_count() > 0)
            .map(|run| run.max_commit())
            .max()
            .unwrap_or(CommitSeq(0));
        let level = match kind {
            MergeKind::Promote(level) => level,
            MergeKind::Coalesce => inputs
                .iter()
                .map(|run| run.level())
                .max()
                .ok_or_else(corrupt)?,
        };
        let binding = manifest::bind_encoded_run(
            physical.file_id.clone(),
            name,
            &encoded,
            manifest::EncodedRunMetadata {
                min_commit,
                max_commit,
                coverage_start: inputs[0].coverage_start(),
                coverage_end: inputs[inputs.len() - 1].coverage_end(),
                level,
            },
            self.readers.codecs,
        )?;
        let mut manifest = admitted.candidate.take().ok_or_else(corrupt)?;
        manifest.generation = admitted.generation;
        manifest.logical.generation = admitted.generation;
        manifest.logical.runs.splice(start..end, [binding]);
        // Same ordering as logical_files: Bases first, then the exact Run window.
        let offset = admitted.view.bases.len();
        manifest
            .physical
            .splice(offset + start..offset + end, [physical]);
        Ok(PreparedRunCompaction {
            manifest,
            build,
            kind,
            admitted,
            data,
        })
    }

    fn check_compaction_owner(&self, admitted: &AdmittedCompaction) -> Result<()> {
        if !Arc::ptr_eq(&admitted.origin, &self.physical_metrics)
            || !admitted.account.shares_account(self.memory)
            || admitted.parent != self.control_parent()
            || !self
                .current_view
                .as_ref()
                .is_some_and(|view| Arc::ptr_eq(view, &admitted.view))
        {
            return Err(stale());
        }
        Ok(())
    }

    pub(crate) fn publish_prepared_compaction(
        &mut self,
        previous: &EncryptedManifest,
        prepared: &mut PreparedRunCompaction,
    ) -> Result<Arc<FileReadView>> {
        self.publish_prepared_compaction_with_hook(previous, prepared, &|_| Ok(()))
    }

    pub(super) fn publish_prepared_compaction_with_hook(
        &mut self,
        previous: &EncryptedManifest,
        prepared: &mut PreparedRunCompaction,
        hook: &dyn Fn(FaultPoint) -> Result<()>,
    ) -> Result<Arc<FileReadView>> {
        let control = self.prepare_compaction_control(previous, prepared)?;
        self.publish_prepared_control(control, hook)?;
        self.current_view.as_ref().ok_or_else(corrupt).cloned()
    }

    pub(crate) fn prepare_compaction_control<'m>(
        &mut self,
        previous: &EncryptedManifest,
        prepared: &'m mut PreparedRunCompaction,
    ) -> Result<super::control_publication::PreparedControlPublication<'m>> {
        self.check_compaction_owner(&prepared.admitted)?;
        self.current_head_for(previous)?;
        let retirement = prepared.admitted.retirement.take().ok_or_else(stale)?;
        self.prepare_control_with_data_outputs(
            Some(previous),
            &prepared.manifest,
            None,
            retirement,
            PreparedDataOutputs::single(
                prepared.admitted.view.bases.len() + prepared.admitted.plan.start,
                &prepared.data,
            ),
        )
    }

    pub(crate) fn discard_prepared_compaction(
        &mut self,
        prepared: &PreparedRunCompaction,
        before_directory_sync: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        self.check_compaction_owner(&prepared.admitted)?;
        let index = prepared
            .manifest
            .logical
            .bases
            .len()
            .checked_add(prepared.admitted.plan.start)
            .ok_or_else(limit)?;
        let physical = prepared.manifest.physical.get(index).ok_or_else(corrupt)?;
        self.discard_unpublished_run(
            super::unpublished_run::UnpublishedRun {
                origin: &prepared.admitted.origin,
                parent: prepared.admitted.parent,
                generation: prepared.admitted.generation,
                manifest: &prepared.manifest,
                run_index: prepared.admitted.plan.start,
                physical_bytes: physical.physical_bytes,
            },
            before_directory_sync,
        )
    }
}

fn stale() -> StableError {
    StableError::new(
        "STORAGE_COMPACTION_STALE",
        "encrypted compaction lost its original owner, account, parent or input window",
    )
}
