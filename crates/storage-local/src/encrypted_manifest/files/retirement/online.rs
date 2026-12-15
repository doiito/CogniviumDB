//! Bounded online reclamation, bound to the original owner and exact debt.
mod preflight;
use super::super::control_publication::{
    ControlKeys, ControlPhaseFees, ControlWork, PrepaidControlResources,
};
use super::*;
use crate::StorageReclaimReport;
use crate::encrypted_manifest::retired::{RetirementEntry, RetirementPhase};
use crate::metadata_io::{self, DirectoryScanWork};
use crate::publication_faults::{FaultPoint as ReclaimFaultPoint, PublicationHooks};
use cognivium_common::publication::PublicationPhase;
use preflight::ReclamationSteps;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ActionKind {
    Keep,
    Move,
    Purge,
    Acknowledge,
}

struct Action {
    record: RetirementEntry,
    phase: RetirementPhase,
    leased: bool,
    kind: ActionKind,
    purge_selected: bool,
    observed_names: u8,
}

struct PhaseCandidate {
    keys: Option<Box<ControlKeys>>,
    manifest: Option<EncryptedManifest>,
    fees: ControlPhaseFees,
}

pub(crate) struct PrepaidReclamation {
    origin: Arc<PhysicalMetrics>,
    account: SharedMemoryBudget,
    parent: Option<[u8; 32]>,
    view: Arc<FileReadView>,
    report: StorageReclaimReport,
    phases: Option<[PhaseCandidate; 3]>,
    current: Option<EncryptedManifest>,
    actions: Vec<Action>,
    names: Vec<usize>,
    active_names: Vec<usize>,
    quarantine: String,
    work: Option<ControlWork>,
    scan: Option<DirectoryScanWork>,
    _memory: Option<MemoryReservation>,
}

pub(crate) struct ReclamationOutcome {
    pub report: StorageReclaimReport,
    pub manifest: EncryptedManifest,
    pub file_view: Arc<FileReadView>,
}

impl PrepaidReclamation {
    pub(crate) fn has_work(&self) -> bool {
        self.phases.is_some()
    }
    pub(crate) fn report(&self) -> &StorageReclaimReport {
        &self.report
    }
}

impl super::super::DetachedEncryptedManifestFiles {
    pub(crate) fn prepay_reclamation(
        &self,
        previous: &EncryptedManifest,
        view: &Arc<FileReadView>,
        memory: &SharedMemoryBudget,
    ) -> Result<PrepaidReclamation> {
        if !Arc::ptr_eq(view, &self.current_view)
            || previous.logical != view.manifest
            || previous.physical.len() != view.bases.len() + view.runs.len()
            || previous.generation != self.head.generation
            || !self.control.matches_head(&self.head)
            || !self.physical_metrics.shares_account(memory)
            || !previous.retired.is_paid_on(memory)
            || self.retired.pending() != previous.retired.len()
        {
            return Err(stale());
        }
        let mut all_leased = true;
        for (entry, record) in self.retired.iter().zip(previous.retired.iter()) {
            if entry.name != record.name
                || entry.physical != record.physical
                || entry.retired_generation != record.retired_generation
            {
                return Err(stale());
            }
            all_leased &= entry.lease.as_ref().is_some_and(ReaderLease::is_live);
        }
        let mut paid = PrepaidReclamation {
            origin: self.physical_metrics.clone(),
            account: memory.clone(),
            parent: Some(super::super::resident_control::head_binding(&self.head)),
            view: view.clone(),
            report: StorageReclaimReport {
                retired_pending: previous.retired.len(),
                ..Default::default()
            },
            phases: None,
            current: None,
            actions: Vec::new(),
            names: Vec::new(),
            active_names: Vec::new(),
            quarantine: String::new(),
            work: None,
            scan: None,
            _memory: None,
        };
        if all_leased {
            paid.report.leased_skipped = previous.retired.len();
            return Ok(paid);
        }
        previous.generation.checked_add(3).ok_or_else(limit)?;
        // Bindings share their original paid entries. This fee covers action
        // slots, sorted indices, one exact quarantine buffer, allocator envelopes
        // and the transient source/target paths; no full record is recopied.
        let quarantine_capacity = previous
            .retired
            .iter()
            .map(|record| record.name.len())
            .max()
            .unwrap_or_default()
            .checked_add(super::namespace::QUARANTINE_PREFIX_BYTES)
            .ok_or_else(limit)?;
        let base = previous
            .physical
            .len()
            .checked_mul(size_of::<usize>())
            .and_then(|n| n.checked_add(4096))
            .and_then(|n| n.checked_add(self.database_dir.as_os_str().len().checked_mul(4)?))
            .and_then(|n| n.checked_add(quarantine_capacity))
            .and_then(|n| n.checked_add(4 * size_of::<usize>()))
            .ok_or_else(limit)?;
        let bytes = previous
            .retired
            .len()
            .checked_mul(size_of::<Action>() + size_of::<usize>())
            .and_then(|n| n.checked_add(base))
            .ok_or_else(limit)?;
        paid._memory = Some(reserve_memory(memory, bytes)?);
        paid.quarantine = String::with_capacity(quarantine_capacity);
        paid.actions
            .try_reserve_exact(previous.retired.len())
            .map_err(|_| super::super::allocation_failed())?;
        paid.names
            .try_reserve_exact(previous.retired.len())
            .map_err(|_| super::super::allocation_failed())?;
        for (index, (entry, record)) in self
            .retired
            .iter()
            .zip(previous.retired.shared_entries(memory)?)
            .enumerate()
        {
            let phase = record.phase.clone();
            // A reader can release its lease since the all-pinned fast path.
            // Count the lease decision that the selected action actually uses.
            let leased = entry.lease.as_ref().is_some_and(ReaderLease::is_live);
            paid.report.leased_skipped += usize::from(leased);
            paid.actions.push(Action {
                record,
                phase,
                leased,
                kind: ActionKind::Keep,
                purge_selected: false,
                observed_names: 0,
            });
            paid.names.push(index);
        }
        paid.names.sort_unstable_by(|a, b| {
            paid.actions[*a]
                .record
                .name
                .cmp(&paid.actions[*b].record.name)
        });
        paid.active_names
            .try_reserve_exact(previous.physical.len())
            .map_err(|_| super::super::allocation_failed())?;
        paid.active_names.extend(0..previous.physical.len());
        paid.active_names.sort_unstable_by(|a, b| {
            logical_at(previous, *a)
                .expect("bound active index")
                .name
                .cmp(&logical_at(previous, *b).expect("bound active index").name)
        });
        let phase = || -> Result<PhaseCandidate> {
            let fees = self.prepay_control_phase(&previous.logical, memory)?;
            Ok(PhaseCandidate {
                keys: None,
                manifest: None,
                fees,
            })
        };
        paid.phases = Some([phase()?, phase()?, phase()?]);
        paid.current = Some(previous.clone());
        paid.scan = Some(DirectoryScanWork::new(memory)?);
        Ok(paid)
    }
}

impl EncryptedManifestFiles<'_> {
    pub(crate) fn reclaim_online(
        &mut self,
        paid: PrepaidReclamation,
        hooks: &PublicationHooks,
        prepare_keys_before_admission: bool,
        before_output: impl FnOnce() -> Result<()>,
    ) -> Result<ReclamationOutcome> {
        let result =
            self.reclaim_online_checked(paid, hooks, prepare_keys_before_admission, before_output);
        if result
            .as_ref()
            .is_err_and(|error| error.code == "STORAGE_CORRUPT")
            && self.fence.is_healthy()
        {
            // A corrupt namespace is not retryable in this authenticated owner.
            drop(self.fence.begin_io(PublicationPhase::RecoverySync)?);
        }
        result
    }

    fn reclaim_online_checked(
        &mut self,
        mut paid: PrepaidReclamation,
        hooks: &PublicationHooks,
        prepare_keys_before_admission: bool,
        before_output: impl FnOnce() -> Result<()>,
    ) -> Result<ReclamationOutcome> {
        if !Arc::ptr_eq(&paid.origin, &self.physical_metrics)
            || !paid.account.shares_account(self.memory)
            || paid.parent != self.control_parent()
            || self
                .current_view
                .as_ref()
                .is_none_or(|view| !Arc::ptr_eq(view, &paid.view))
            || self.retired.pending() != paid.actions.len()
        {
            return Err(stale());
        }
        let mut phases = paid.phases.take().ok_or_else(stale)?;
        let mut current = paid.current.take().ok_or_else(stale)?;
        self.current_head_for(&current)?;
        let context = cognivium_resource_governor::current_io_context();
        let facts = self.inspect_reclamation_namespace(&mut paid, &current, context)?;
        let now = super::namespace::unix_millis()?;
        for action in &mut paid.actions {
            if action.leased {
                continue;
            }
            let source = self.directory.join(&action.record.name);
            super::namespace::write_quarantine_name(&mut paid.quarantine, &action.record)?;
            let target = self.directory.join(&paid.quarantine);
            let source_meta =
                metadata_io::optional_symlink_metadata(&source, self.governor, context)?;
            let target_meta =
                metadata_io::optional_symlink_metadata(&target, self.governor, context)?;
            if source_meta.as_ref().is_some_and(|meta| {
                !meta.file_type().is_file() || meta.len() != action.record.physical.physical_bytes
            }) || target_meta.as_ref().is_some_and(|meta| {
                !meta.file_type().is_file() || meta.len() != action.record.physical.physical_bytes
            }) || source_meta.is_some() && target_meta.is_some()
            {
                return Err(corrupt());
            }
            action.kind = match (&action.phase, source_meta.is_some(), target_meta.is_some()) {
                (_, false, false) => ActionKind::Acknowledge,
                (RetirementPhase::Published, true, false) | (RetirementPhase::MoveIntent, _, _) => {
                    ActionKind::Move
                }
                (
                    RetirementPhase::Quarantined {
                        started_unix_millis,
                    },
                    false,
                    true,
                ) => {
                    if super::namespace::expired(
                        *started_unix_millis,
                        now,
                        self.config.quarantine_grace_seconds,
                    ) {
                        ActionKind::Purge
                    } else {
                        ActionKind::Keep
                    }
                }
                _ => return Err(corrupt()),
            };
        }
        let steps = ReclamationSteps::select(&mut paid.actions, &mut paid.names, self.config)?;
        if !steps.has_changes() {
            return Ok(ReclamationOutcome {
                report: paid.report,
                manifest: current,
                file_view: self.current_view.as_ref().ok_or_else(stale)?.clone(),
            });
        }
        // Reads establish the actual phase plan. Pay every required catalog
        // before provider/output; unused intent/movement phases need no copies.
        // In particular deleted-but-unconfirmed debt needs only acknowledgement.
        for (phase, required) in phases.iter_mut().zip(steps.required_phases()) {
            if required {
                let mut manifest = current.clone();
                manifest.retired = current.retired.phase_candidate(self.memory, |index| {
                    paid.actions[index].kind == ActionKind::Move
                })?;
                phase.manifest = Some(manifest);
            }
        }
        let payload_capacity =
            self.admit_reclamation_peaks(&paid, &current, &mut phases, facts, steps)?;
        paid.work = Some(ControlWork::new(
            &self.directory,
            self.config,
            self.memory,
            self.root.active_key_id.len(),
            payload_capacity,
        )?);
        // Keep the full charge alive until the final prepared sealer is consumed.
        let _key_memory = if prepare_keys_before_admission {
            let count = phases
                .iter()
                .filter(|phase| phase.manifest.is_some())
                .count();
            let memory = reserve_memory(
                self.memory,
                count
                    .checked_mul(ControlKeys::RETAINED_BYTES)
                    .ok_or_else(limit)?,
            )?;
            let _scope = cognivium_resource_governor::IoContext::commit_recovery().enter()?;
            let mut generation = current.generation;
            let mut ids = [[0_u8; 16]; 3];
            for (index, phase) in phases
                .iter_mut()
                .filter(|phase| phase.manifest.is_some())
                .enumerate()
            {
                generation = generation.checked_add(1).ok_or_else(limit)?;
                let identity = self.control_identity(&current, generation, None)?;
                if ids[..index].contains(&identity.object_id) {
                    return Err(corrupt());
                }
                ids[index] = identity.object_id;
                phase.keys = Some(Box::new(ControlKeys::generate(self, identity)?));
            }
            Some(memory)
        } else {
            None
        };
        let [intent, quarantined, acknowledgement] = phases;
        let needs_intent = steps.intent;
        let needs_move = steps.movement;
        before_output()?;
        let fence = self.fence.clone();
        let mut attempt = fence.begin_io(PublicationPhase::PointerReplace)?;
        if needs_intent {
            for action in &mut paid.actions {
                if action.kind == ActionKind::Move {
                    action.phase = RetirementPhase::MoveIntent;
                }
            }
            current = self.publish_reclamation_phase(&mut paid, &current, intent, false, hooks)?;
            hooks.hit(ReclaimFaultPoint::EncryptedReclaimIntentPublished)?;
        }
        if needs_move {
            for action in &paid.actions {
                if action.kind != ActionKind::Move {
                    continue;
                }
                let source = self.directory.join(&action.record.name);
                super::namespace::write_quarantine_name(&mut paid.quarantine, &action.record)?;
                let target = self.directory.join(&paid.quarantine);
                if metadata_io::optional_symlink_metadata(&source, self.governor, context)?
                    .is_some()
                {
                    let _original = self.verify_retired_at(&action.record, &source)?;
                    metadata_io::rename_no_replace(&source, &target, self.governor, context)?;
                    self.physical_metrics
                        .record_quarantine(action.record.physical.physical_bytes);
                } else {
                    let _original = self.verify_retired_at(&action.record, &target)?;
                }
                hooks.hit(ReclaimFaultPoint::EncryptedReclaimMoved)?;
            }
            attempt.at(PublicationPhase::DirectorySync);
            metadata_io::sync_directory(&self.directory, self.governor, context)?;
            hooks.hit(ReclaimFaultPoint::EncryptedReclaimMoveDirectorySynced)?;
            let started = super::namespace::unix_millis()?;
            for action in &mut paid.actions {
                if action.kind != ActionKind::Move {
                    continue;
                }
                action.phase = RetirementPhase::Quarantined {
                    started_unix_millis: started,
                };
                paid.report.quarantined_files += 1;
                paid.report.quarantined_bytes = paid
                    .report
                    .quarantined_bytes
                    .checked_add(action.record.physical.physical_bytes)
                    .ok_or_else(limit)?;
                action.kind = if self.config.quarantine_grace_seconds == 0 {
                    ActionKind::Purge
                } else {
                    ActionKind::Keep
                };
            }
            current =
                self.publish_reclamation_phase(&mut paid, &current, quarantined, false, hooks)?;
            hooks.hit(ReclaimFaultPoint::EncryptedReclaimQuarantined)?;
        }
        attempt.at(PublicationPhase::PointerReplace);
        for action in &mut paid.actions {
            if action.kind != ActionKind::Purge
                || !action.purge_selected
                || paid.report.purged_files >= self.config.max_purge_files
                || paid
                    .report
                    .purged_bytes
                    .checked_add(action.record.physical.physical_bytes)
                    .is_none_or(|bytes| bytes > self.config.max_purge_bytes)
            {
                continue;
            }
            super::namespace::write_quarantine_name(&mut paid.quarantine, &action.record)?;
            let target = self.directory.join(&paid.quarantine);
            let _original = self.verify_retired_at(&action.record, &target)?;
            metadata_io::remove_file(&target, self.governor, context)?;
            self.physical_metrics
                .remove_retired_file(action.record.physical.physical_bytes);
            paid.report.purged_files += 1;
            paid.report.purged_bytes += action.record.physical.physical_bytes;
            action.kind = ActionKind::Acknowledge;
            hooks.hit(ReclaimFaultPoint::EncryptedReclaimPurged)?;
        }
        if paid
            .actions
            .iter()
            .any(|action| action.kind == ActionKind::Acknowledge)
        {
            attempt.at(PublicationPhase::DirectorySync);
            metadata_io::sync_directory(&self.directory, self.governor, context)?;
            hooks.hit(ReclaimFaultPoint::EncryptedReclaimDeleteDirectorySynced)?;
            current =
                self.publish_reclamation_phase(&mut paid, &current, acknowledgement, true, hooks)?;
            hooks.hit(ReclaimFaultPoint::EncryptedReclaimAcknowledged)?;
            self.retired
                .acknowledge(|index| paid.actions[index].kind == ActionKind::Acknowledge);
            self.physical_metrics
                .publish_retired_pending(self.retired.pending());
        }
        paid.report.retired_pending = self.retired.pending();
        let file_view = self.current_view.as_ref().ok_or_else(stale)?.clone();
        attempt.complete();
        Ok(ReclamationOutcome {
            report: paid.report,
            manifest: current,
            file_view,
        })
    }

    fn publish_reclamation_phase(
        &mut self,
        paid: &mut PrepaidReclamation,
        previous: &EncryptedManifest,
        mut phase: PhaseCandidate,
        acknowledge: bool,
        hooks: &PublicationHooks,
    ) -> Result<EncryptedManifest> {
        let mut manifest = phase.manifest.take().ok_or_else(stale)?;
        manifest.generation = previous.generation.checked_add(1).ok_or_else(limit)?;
        manifest.logical.generation = manifest.generation;
        // Acknowledgement candidates already exclude the exact planned removals.
        // Match surviving original identities, rather than shifted catalog indices.
        let mut survivors = paid
            .actions
            .iter()
            .filter(|action| !acknowledge || action.kind != ActionKind::Acknowledge);
        let mut mismatch = false;
        manifest.retired.advance_unique(|_, record| {
            let Some(action) = survivors.next() else {
                mismatch = true;
                return Some(record.phase.clone());
            };
            if record.name != action.record.name
                || record.physical != action.record.physical
                || record.retired_generation != action.record.retired_generation
            {
                mismatch = true;
                return Some(record.phase.clone());
            }
            Some(action.phase.clone())
        })?;
        if mismatch || survivors.next().is_some() {
            return Err(stale());
        }
        let resources = PrepaidControlResources {
            keys: phase.keys.take(),
            work: paid.work.take().ok_or_else(stale)?,
            phase: phase.fees,
        };
        let prepared =
            self.prepare_control_admitted(Some(previous), &manifest, None, None, Some(resources))?;
        let (_, work) = self.publish_prepared_control_reusing(prepared, &|point| {
            use super::super::FaultPoint;
            hooks.hit(match point {
                FaultPoint::SlotFileSynced => ReclaimFaultPoint::EncryptedReclaimSlotFileSynced,
                FaultPoint::SlotReplaced => ReclaimFaultPoint::EncryptedReclaimSlotReplaced,
                FaultPoint::SlotDirectorySynced => {
                    ReclaimFaultPoint::EncryptedReclaimSlotDirectorySynced
                }
                FaultPoint::HeadFileSynced => ReclaimFaultPoint::EncryptedReclaimHeadFileSynced,
                FaultPoint::HeadReplaced => ReclaimFaultPoint::EncryptedReclaimHeadReplaced,
                FaultPoint::HeadDirectorySynced => {
                    ReclaimFaultPoint::EncryptedReclaimHeadDirectorySynced
                }
            })
        })?;
        paid.work = work;
        Ok(manifest)
    }
}
