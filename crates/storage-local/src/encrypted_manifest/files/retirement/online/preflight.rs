//! Validate one bounded scan and admit the whole sequential Control peak.
use super::*;
use crate::config::LocalStorageConfig;
use crate::encrypted_manifest::{head, stream};
use cognivium_resource_governor::IoContext;

#[derive(Clone, Copy)]
pub(super) struct ReclamationSteps {
    pub(super) intent: bool,
    pub(super) movement: bool,
    acknowledgement: bool,
    purge_files: usize,
    purge_bytes: u64,
}

impl ReclamationSteps {
    pub(super) fn select(
        actions: &mut [Action],
        priority: &mut [usize],
        config: &LocalStorageConfig,
    ) -> Result<Self> {
        if actions.len() != priority.len() {
            return Err(stale());
        }
        // Namespace observation has finished. Reuse its already-paid index
        // vector for oldest eligible debt first, without reordering identities.
        priority.sort_unstable_by(|a, b| {
            actions[*a]
                .record
                .retired_generation
                .cmp(&actions[*b].record.retired_generation)
                .then_with(|| actions[*a].record.name.cmp(&actions[*b].record.name))
        });
        let mut move_files = 0_usize;
        let mut move_bytes = 0_u64;
        let mut steps = Self {
            intent: false,
            movement: false,
            acknowledgement: false,
            purge_files: 0,
            purge_bytes: 0,
        };
        for &index in priority.iter() {
            let action = &mut actions[index];
            if action.kind == ActionKind::Move {
                let bytes = move_bytes.checked_add(action.record.physical.physical_bytes);
                if move_files >= config.max_quarantine_files
                    || bytes.is_none_or(|bytes| bytes > config.max_quarantine_bytes)
                {
                    action.kind = ActionKind::Keep;
                    continue;
                }
                move_files = move_files.checked_add(1).ok_or_else(limit)?;
                move_bytes = bytes.ok_or_else(limit)?;
            }
            steps.intent |=
                action.kind == ActionKind::Move && action.phase == RetirementPhase::Published;
            steps.movement |= action.kind == ActionKind::Move;
            steps.acknowledgement |= action.kind == ActionKind::Acknowledge;
            let eligible = action.kind == ActionKind::Purge
                || action.kind == ActionKind::Move && config.quarantine_grace_seconds == 0;
            if eligible
                && steps.purge_files < config.max_purge_files
                && let Some(bytes) = steps
                    .purge_bytes
                    .checked_add(action.record.physical.physical_bytes)
                && bytes <= config.max_purge_bytes
            {
                action.purge_selected = true;
                steps.purge_files = steps.purge_files.checked_add(1).ok_or_else(limit)?;
                steps.purge_bytes = bytes;
                steps.acknowledgement = true;
            }
        }
        Ok(steps)
    }

    pub(super) fn has_changes(self) -> bool {
        self.intent || self.movement || self.acknowledgement
    }

    pub(super) fn required_phases(self) -> [bool; 3] {
        [self.intent, self.movement, self.acknowledgement]
    }
}

pub(super) struct DirectoryFacts {
    bytes: u64,
    entries: usize,
    control: [u64; 3],
}

impl DirectoryFacts {
    fn temporary(&self, bytes: u64, config: &LocalStorageConfig) -> Result<()> {
        if self
            .entries
            .checked_add(1)
            .is_none_or(|entries| entries > config.max_directory_entries)
            || self
                .bytes
                .checked_add(bytes)
                .is_none_or(|bytes| bytes > config.max_storage_directory_bytes)
        {
            return Err(StableError {
                code: "STORAGE_BACKPRESSURE".into(),
                message: "encrypted reclaim Control peak exceeds its original directory cap".into(),
                retryable: true,
            });
        }
        Ok(())
    }

    fn replace(&mut self, index: usize, bytes: u64) -> Result<()> {
        if self.control[index] == 0 {
            self.entries = self.entries.checked_add(1).ok_or_else(limit)?;
        }
        self.bytes = self
            .bytes
            .checked_sub(self.control[index])
            .and_then(|total| total.checked_add(bytes))
            .ok_or_else(limit)?;
        self.control[index] = bytes;
        Ok(())
    }
}

impl EncryptedManifestFiles<'_> {
    pub(super) fn inspect_reclamation_namespace(
        &self,
        paid: &mut PrepaidReclamation,
        current: &EncryptedManifest,
        context: IoContext,
    ) -> Result<DirectoryFacts> {
        let mut facts = DirectoryFacts {
            bytes: 0,
            entries: 0,
            control: [0; 3],
        };
        let mut seen_active = 0;
        metadata_io::try_fold_directory_prepaid(
            &self.directory,
            self.config.max_directory_entries,
            self.governor,
            context,
            paid.scan.as_ref().ok_or_else(stale)?,
            |entry| {
                let name = entry.name.to_str().ok_or_else(corrupt)?;
                if !entry.file_type.is_file() {
                    return Err(corrupt());
                }
                let metadata = metadata_io::symlink_metadata(
                    &self.directory.join(name),
                    self.governor,
                    context,
                )?;
                if !metadata.file_type().is_file() {
                    return Err(corrupt());
                }
                let bytes = metadata.len();
                facts.bytes = facts.bytes.checked_add(bytes).ok_or_else(limit)?;
                facts.entries = facts.entries.checked_add(1).ok_or_else(limit)?;
                match name {
                    "MANIFEST-0.enc" => facts.control[0] = bytes,
                    "MANIFEST-1.enc" => facts.control[1] = bytes,
                    "MANIFEST.head" => facts.control[2] = bytes,
                    _ => {}
                }
                if let Some((generation, original)) =
                    super::super::namespace::quarantine_parts(name)
                {
                    let index = paid
                        .names
                        .binary_search_by(|index| {
                            paid.actions[*index].record.name.as_str().cmp(original)
                        })
                        .map_err(|_| corrupt())?;
                    let action = &mut paid.actions[paid.names[index]];
                    if action.record.retired_generation != generation
                        || action.phase == RetirementPhase::Published
                    {
                        return Err(corrupt());
                    }
                    action.observed_names |= 2;
                } else {
                    if !super::super::super::reclaim::recognized_name(name, &[]) {
                        return Err(corrupt());
                    }
                    if let Ok(index) = paid.names.binary_search_by(|index| {
                        paid.actions[*index].record.name.as_str().cmp(name)
                    }) {
                        paid.actions[paid.names[index]].observed_names |= 1;
                    }
                    if let Ok(index) = paid.active_names.binary_search_by(|index| {
                        logical_at(current, *index)
                            .expect("bound active index")
                            .name
                            .as_str()
                            .cmp(name)
                    }) {
                        let index = paid.active_names[index];
                        if current.physical[index].physical_bytes != bytes {
                            return Err(corrupt());
                        }
                        self.verify_active_namespace_file(&paid.view, index, &metadata, context)?;
                        seen_active += 1;
                    }
                }
                Ok(())
            },
        )?;
        if seen_active != current.physical.len()
            || facts.control[2] == 0
            || facts.control[self.head.as_ref().ok_or_else(stale)?.slot as usize] == 0
            || paid.actions.iter().any(|action| {
                action.observed_names == 3
                    || action.observed_names == 1
                        && matches!(action.phase, RetirementPhase::Quarantined { .. })
            })
        {
            return Err(corrupt());
        }
        Ok(facts)
    }

    fn verify_active_namespace_file(
        &self,
        view: &FileReadView,
        index: usize,
        named: &std::fs::Metadata,
        context: IoContext,
    ) -> Result<()> {
        let original = if let Some(base) = view.bases.get(index) {
            base.physical_backup_input()
        } else {
            view.runs
                .get(index - view.bases.len())
                .ok_or_else(stale)?
                .physical_backup_input()
        }
        .ok_or_else(corrupt)?;
        let opened = metadata_io::physical_metadata(original.input, self.governor, context)?;
        if original.bytes != named.len() || !opened.is_file() || opened.len() != named.len() {
            return Err(corrupt());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if opened.dev() != named.dev() || opened.ino() != named.ino() {
                return Err(corrupt());
            }
            Ok(())
        }
        #[cfg(not(unix))]
        Err(StableError::new(
            "STORAGE_RECLAIM_UNSUPPORTED",
            "original active file identity is unavailable on this platform",
        ))
    }

    pub(super) fn admit_reclamation_peaks(
        &self,
        paid: &PrepaidReclamation,
        current: &EncryptedManifest,
        phases: &mut [PhaseCandidate; 3],
        mut facts: DirectoryFacts,
        steps: ReclamationSteps,
    ) -> Result<usize> {
        let required = steps.required_phases();
        let mut payload_capacity = 0;
        let mut slot = self.head.as_ref().ok_or_else(stale)?.slot as usize;
        for (index, phase) in phases.iter_mut().enumerate() {
            if index == 2 {
                facts.bytes = facts
                    .bytes
                    .checked_sub(steps.purge_bytes)
                    .ok_or_else(corrupt)?;
                facts.entries = facts
                    .entries
                    .checked_sub(steps.purge_files)
                    .ok_or_else(corrupt)?;
            }
            if !required[index] {
                continue;
            }
            let manifest = phase.manifest.as_mut().ok_or_else(stale)?;
            manifest.generation = current.generation.checked_add(3).ok_or_else(limit)?;
            manifest.logical.generation = manifest.generation;
            // This timestamp only bounds encoding size. Actual publication
            // replaces every phase from the live actions after directory sync.
            manifest.retired.advance_unique(|i, _| {
                let action = &paid.actions[i];
                if index == 2 && (action.kind == ActionKind::Acknowledge || action.purge_selected) {
                    return None;
                }
                Some(if action.kind == ActionKind::Move {
                    if index == 0 {
                        RetirementPhase::MoveIntent
                    } else {
                        RetirementPhase::Quarantined {
                            started_unix_millis: u64::MAX,
                        }
                    }
                } else {
                    action.phase.clone()
                })
            })?;
            let payload_bytes = manifest.plaintext_len(self.config)?;
            payload_capacity = payload_capacity.max(payload_bytes);
            let slot_bytes = stream::maximum_sealed_file_bytes(payload_bytes)? as u64;
            slot = 1 - slot;
            facts.temporary(slot_bytes, self.config)?;
            facts.replace(slot, slot_bytes)?;
            facts.temporary(head::MAX_FILE_BYTES as u64, self.config)?;
            facts.replace(2, head::MAX_FILE_BYTES as u64)?;
        }
        Ok(payload_capacity)
    }
}
