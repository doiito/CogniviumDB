use std::path::Path;

use cognivium_common::{Digest, Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use serde::{Deserialize, Serialize};

use crate::{
    GenerationRepairFileAction, GenerationRepairPlan, ReplicaGenerationManifest, bounded_json,
    error,
    faults::{RepairWorkspaceFaultPoint, RepairWorkspaceHooks},
    generation_manifest::validate_digest,
    io,
};

use super::{GenerationRepairExecutionPlan, LocalGenerationStore};

pub(super) const LEDGER_FILES: [&str; 2] = ["LEDGER-0.json", "LEDGER-1.json"];
const LEDGER_FORMAT_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum GenerationRepairWorkspacePhase {
    Initializing,
    Prepared,
    BuildingFiles,
    VerifyingGeneration,
    ReadyToPublish,
    Published,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairWorkspaceProgress {
    pub phase: GenerationRepairWorkspacePhase,
    pub completed_files: u64,
    pub completed_ranges: u64,
    pub durable_payload_bytes: u64,
    pub durable_sidecar_bytes: u64,
    pub coverage_digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct RepairLedger {
    format_version: u16,
    sequence: u64,
    basis_generation_digest: Digest,
    source_generation_digest: Digest,
    logical_plan_digest: Digest,
    execution_plan: GenerationRepairExecutionPlan,
    progress: GenerationRepairWorkspaceProgress,
    ledger_digest: Digest,
}

impl RepairLedger {
    pub(super) fn initial(
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution: &GenerationRepairExecutionPlan,
    ) -> Self {
        let coverage_digest = initial_coverage_digest(
            &logical.basis.generation_digest,
            &source.generation_digest,
            &execution.execution_digest,
        );
        let mut ledger = Self {
            format_version: LEDGER_FORMAT_VERSION,
            sequence: 1,
            basis_generation_digest: logical.basis.generation_digest.clone(),
            source_generation_digest: source.generation_digest.clone(),
            logical_plan_digest: logical.plan_digest.clone(),
            execution_plan: execution.clone(),
            progress: GenerationRepairWorkspaceProgress {
                phase: GenerationRepairWorkspacePhase::Initializing,
                completed_files: 0,
                completed_ranges: 0,
                durable_payload_bytes: 0,
                durable_sidecar_bytes: 0,
                coverage_digest,
            },
            ledger_digest: Digest::blake3(b"pending-repair-ledger"),
        };
        ledger.ledger_digest = ledger.canonical_digest();
        ledger
    }

    pub(super) const fn sequence(&self) -> u64 {
        self.sequence
    }

    pub(super) const fn progress(&self) -> &GenerationRepairWorkspaceProgress {
        &self.progress
    }

    pub(super) fn prepared_successor(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution: &GenerationRepairExecutionPlan,
    ) -> Result<Self> {
        if self.progress.phase != GenerationRepairWorkspacePhase::Initializing {
            return Err(conflict(
                "repair workspace cannot prepare from its current phase",
            ));
        }
        let mut next = self.clone();
        next.sequence = next
            .sequence
            .checked_add(1)
            .ok_or_else(|| limit("repair ledger sequence overflows"))?;
        next.progress.phase = GenerationRepairWorkspacePhase::Prepared;
        next.ledger_digest = next.canonical_digest();
        next.validate(logical, source, execution)?;
        Ok(next)
    }

    pub(super) fn building_files_successor(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution: &GenerationRepairExecutionPlan,
    ) -> Result<Self> {
        self.validate(logical, source, execution)?;
        if self.progress.phase != GenerationRepairWorkspacePhase::Prepared {
            return Err(conflict(
                "repair workspace cannot begin files from its current phase",
            ));
        }
        let mut next = self.clone();
        next.increment_sequence()?;
        next.progress.phase = GenerationRepairWorkspacePhase::BuildingFiles;
        next.ledger_digest = next.canonical_digest();
        next.validate(logical, source, execution)?;
        Ok(next)
    }

    pub(super) fn file_completed_successor(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution: &GenerationRepairExecutionPlan,
        file_ordinal: u64,
        proof_digest: &Digest,
    ) -> Result<Self> {
        self.validate(logical, source, execution)?;
        validate_digest(proof_digest, "repair file proof").map_err(map_invalid)?;
        if self.progress.phase != GenerationRepairWorkspacePhase::BuildingFiles
            || file_ordinal != self.progress.completed_files
        {
            return Err(conflict(
                "repair file completion is not the next canonical prefix",
            ));
        }
        let file_index = usize::try_from(file_ordinal)
            .map_err(|_| limit("repair file ordinal exceeds usize"))?;
        let file = logical
            .files
            .get(file_index)
            .ok_or_else(|| conflict("repair file completion exceeds the plan"))?;
        if file.source_ordinal != file_ordinal {
            return Err(invalid("repair file ordinal differs from its plan"));
        }
        let completed_files = file_ordinal
            .checked_add(1)
            .ok_or_else(|| limit("repair completed file count overflows"))?;
        let before = completed_prefix_totals(logical, file_ordinal)?;
        let file_ranges = file_range_count(file)?;
        let expected_ranges = before
            .completed_ranges
            .checked_add(file_ranges)
            .ok_or_else(|| limit("repair completed range prefix overflows"))?;
        if self.progress.completed_ranges != expected_ranges {
            return Err(conflict(
                "repair file completion is missing its canonical range prefix",
            ));
        }
        let totals = completed_prefix_totals(logical, completed_files)?;
        let mut next = self.clone();
        next.increment_sequence()?;
        next.progress.completed_files = completed_files;
        next.progress.durable_payload_bytes = totals.payload_bytes;
        next.progress.durable_sidecar_bytes = totals.sidecar_bytes;
        next.progress.coverage_digest = file_coverage_digest(
            &self.progress.coverage_digest,
            &execution.execution_digest,
            file_ordinal,
            file.source.bytes,
            &file.source.file_digest,
            proof_digest,
        );
        next.ledger_digest = next.canonical_digest();
        next.validate(logical, source, execution)?;
        Ok(next)
    }

    pub(super) fn range_completed_successor(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution: &GenerationRepairExecutionPlan,
        file_ordinal: u64,
        range_ordinal: u64,
        proof_digest: &Digest,
    ) -> Result<Self> {
        self.validate(logical, source, execution)?;
        validate_digest(proof_digest, "repair range proof").map_err(map_invalid)?;
        if self.progress.phase != GenerationRepairWorkspacePhase::BuildingFiles
            || file_ordinal != self.progress.completed_files
        {
            return Err(conflict(
                "repair range completion is not in the current file",
            ));
        }
        let file = logical
            .files
            .get(to_usize(file_ordinal, "repair range file ordinal")?)
            .ok_or_else(|| conflict("repair range file exceeds the plan"))?;
        let GenerationRepairFileAction::PatchMerkleRanges {
            difference_report, ..
        } = &file.action
        else {
            return Err(conflict("repair range completion requires a patch action"));
        };
        let totals = completed_prefix_totals(logical, file_ordinal)?;
        let expected_range = self
            .progress
            .completed_ranges
            .checked_sub(totals.completed_ranges)
            .ok_or_else(|| invalid("repair range prefix precedes completed files"))?;
        if range_ordinal != expected_range {
            return Err(conflict("repair range completion is not the next prefix"));
        }
        let range = difference_report
            .ranges
            .get(to_usize(range_ordinal, "repair range ordinal")?)
            .ok_or_else(|| conflict("repair range completion exceeds the file plan"))?;
        let tree = file
            .source
            .merkle
            .as_ref()
            .ok_or_else(|| invalid("repair patch source tree is absent"))?;
        let bytes = range_payload_bytes(range, file.source.bytes, u64::from(tree.leaf_bytes))?;
        let mut next = self.clone();
        next.increment_sequence()?;
        next.progress.completed_ranges = next
            .progress
            .completed_ranges
            .checked_add(1)
            .ok_or_else(|| limit("repair completed range count overflows"))?;
        next.progress.durable_payload_bytes = next
            .progress
            .durable_payload_bytes
            .checked_add(bytes)
            .ok_or_else(|| limit("repair durable range bytes overflow"))?;
        next.progress.coverage_digest = range_coverage_digest(
            &self.progress.coverage_digest,
            &execution.execution_digest,
            file_ordinal,
            range_ordinal,
            range
                .first
                .checked_mul(u64::from(tree.leaf_bytes))
                .ok_or_else(|| limit("repair range offset overflows"))?,
            bytes,
            &file.source.file_digest,
            proof_digest,
        );
        next.ledger_digest = next.canonical_digest();
        next.validate(logical, source, execution)?;
        Ok(next)
    }

    pub(super) fn verifying_generation_successor(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution: &GenerationRepairExecutionPlan,
    ) -> Result<Self> {
        self.final_phase_successor(
            logical,
            source,
            execution,
            GenerationRepairWorkspacePhase::BuildingFiles,
            GenerationRepairWorkspacePhase::VerifyingGeneration,
        )
    }

    pub(super) fn ready_to_publish_successor(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution: &GenerationRepairExecutionPlan,
    ) -> Result<Self> {
        self.final_phase_successor(
            logical,
            source,
            execution,
            GenerationRepairWorkspacePhase::VerifyingGeneration,
            GenerationRepairWorkspacePhase::ReadyToPublish,
        )
    }

    fn final_phase_successor(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution: &GenerationRepairExecutionPlan,
        expected: GenerationRepairWorkspacePhase,
        next_phase: GenerationRepairWorkspacePhase,
    ) -> Result<Self> {
        self.validate(logical, source, execution)?;
        if self.progress.phase != expected
            || self.progress.completed_files != logical.file_count
            || self.progress.completed_ranges != logical.range_count
        {
            return Err(conflict(
                "repair final phase transition is not the next complete state",
            ));
        }
        let mut next = self.clone();
        next.increment_sequence()?;
        next.progress.phase = next_phase;
        next.ledger_digest = next.canonical_digest();
        next.validate(logical, source, execution)?;
        Ok(next)
    }

    pub(super) fn validate(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
        execution: &GenerationRepairExecutionPlan,
    ) -> Result<()> {
        for (digest, label) in [
            (&self.basis_generation_digest, "repair ledger basis"),
            (&self.source_generation_digest, "repair ledger source"),
            (&self.logical_plan_digest, "repair ledger logical plan"),
            (&self.progress.coverage_digest, "repair ledger coverage"),
            (&self.ledger_digest, "repair ledger"),
        ] {
            validate_digest(digest, label).map_err(map_invalid)?;
        }
        self.execution_plan.validate().map_err(map_invalid)?;
        if self.format_version != LEDGER_FORMAT_VERSION
            || self.sequence == 0
            || self.basis_generation_digest != logical.basis.generation_digest
            || self.source_generation_digest != source.generation_digest
            || self.logical_plan_digest != logical.plan_digest
            || &self.execution_plan != execution
            || self.completed_values_exceed(logical, source)?
            || self.ledger_digest != self.canonical_digest()
        {
            return Err(invalid("repair ledger identity is invalid"));
        }
        match self.progress.phase {
            GenerationRepairWorkspacePhase::Initializing
                if self.sequence == 1 && self.progress_is_empty() => {}
            GenerationRepairWorkspacePhase::Prepared
                if self.sequence == 2 && self.progress_is_empty() => {}
            GenerationRepairWorkspacePhase::Initializing
            | GenerationRepairWorkspacePhase::Prepared => {
                return Err(invalid("repair initialization ledger progress is invalid"));
            }
            GenerationRepairWorkspacePhase::BuildingFiles => {
                let expected = building_prefix_totals(
                    logical,
                    self.progress.completed_files,
                    self.progress.completed_ranges,
                )?;
                let expected_sequence = 3_u64
                    .checked_add(self.progress.completed_files)
                    .and_then(|value| value.checked_add(self.progress.completed_ranges))
                    .ok_or_else(|| limit("repair ledger sequence expectation overflows"))?;
                if self.sequence != expected_sequence
                    || self.progress.completed_ranges != expected.completed_ranges
                    || self.progress.durable_payload_bytes != expected.payload_bytes
                    || self.progress.durable_sidecar_bytes != expected.sidecar_bytes
                {
                    return Err(invalid("repair file ledger prefix is invalid"));
                }
            }
            GenerationRepairWorkspacePhase::VerifyingGeneration
            | GenerationRepairWorkspacePhase::ReadyToPublish
            | GenerationRepairWorkspacePhase::Published => {
                let expected = completed_prefix_totals(logical, logical.file_count)?;
                let phase_offset = match self.progress.phase {
                    GenerationRepairWorkspacePhase::VerifyingGeneration => 1_u64,
                    GenerationRepairWorkspacePhase::ReadyToPublish => 2,
                    GenerationRepairWorkspacePhase::Published => 3,
                    _ => unreachable!("final phase match is exhaustive"),
                };
                let expected_sequence = 3_u64
                    .checked_add(logical.file_count)
                    .and_then(|value| value.checked_add(logical.range_count))
                    .and_then(|value| value.checked_add(phase_offset))
                    .ok_or_else(|| limit("repair final sequence expectation overflows"))?;
                if self.sequence != expected_sequence
                    || self.progress.completed_files != logical.file_count
                    || self.progress.completed_ranges != expected.completed_ranges
                    || self.progress.durable_payload_bytes != expected.payload_bytes
                    || self.progress.durable_sidecar_bytes != expected.sidecar_bytes
                {
                    return Err(invalid("repair final ledger prefix is incomplete"));
                }
            }
        }
        Ok(())
    }

    fn increment_sequence(&mut self) -> Result<()> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| limit("repair ledger sequence overflows"))?;
        Ok(())
    }

    fn completed_values_exceed(
        &self,
        logical: &GenerationRepairPlan,
        source: &ReplicaGenerationManifest,
    ) -> Result<bool> {
        Ok(self.progress.completed_files > logical.file_count
            || self.progress.completed_ranges > logical.range_count
            || self.progress.durable_payload_bytes > source.total_bytes
            || self.progress.durable_sidecar_bytes > source.integrity_total_bytes)
    }

    fn progress_is_empty(&self) -> bool {
        self.progress.completed_files == 0
            && self.progress.completed_ranges == 0
            && self.progress.durable_payload_bytes == 0
            && self.progress.durable_sidecar_bytes == 0
    }

    fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-repair-ledger-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        hasher.update(&self.sequence.to_be_bytes());
        update_digest(&mut hasher, &self.basis_generation_digest);
        update_digest(&mut hasher, &self.source_generation_digest);
        update_digest(&mut hasher, &self.logical_plan_digest);
        update_digest(&mut hasher, &self.execution_plan.execution_digest);
        hasher.update(&[phase_id(self.progress.phase)]);
        for value in [
            self.progress.completed_files,
            self.progress.completed_ranges,
            self.progress.durable_payload_bytes,
            self.progress.durable_sidecar_bytes,
        ] {
            hasher.update(&value.to_be_bytes());
        }
        update_digest(&mut hasher, &self.progress.coverage_digest);
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct CompletedPrefixTotals {
    completed_ranges: u64,
    payload_bytes: u64,
    sidecar_bytes: u64,
}

fn completed_prefix_totals(
    logical: &GenerationRepairPlan,
    completed_files: u64,
) -> Result<CompletedPrefixTotals> {
    let completed_files = usize::try_from(completed_files)
        .map_err(|_| limit("repair completed file count exceeds usize"))?;
    if completed_files > logical.files.len() {
        return Err(invalid("repair completed file prefix exceeds the plan"));
    }
    let mut totals = CompletedPrefixTotals::default();
    for file in &logical.files[..completed_files] {
        totals.payload_bytes = totals
            .payload_bytes
            .checked_add(file.source.bytes)
            .ok_or_else(|| limit("repair durable payload bytes overflow"))?;
        totals.sidecar_bytes = totals
            .sidecar_bytes
            .checked_add(
                file.source
                    .merkle
                    .as_ref()
                    .map_or(0, |tree| tree.sidecar_bytes),
            )
            .ok_or_else(|| limit("repair durable sidecar bytes overflow"))?;
        if let GenerationRepairFileAction::PatchMerkleRanges {
            difference_report, ..
        } = &file.action
        {
            totals.completed_ranges = totals
                .completed_ranges
                .checked_add(difference_report.ranges.len() as u64)
                .ok_or_else(|| limit("repair completed range count overflows"))?;
        }
    }
    Ok(totals)
}

fn building_prefix_totals(
    logical: &GenerationRepairPlan,
    completed_files: u64,
    completed_ranges: u64,
) -> Result<CompletedPrefixTotals> {
    let mut totals = completed_prefix_totals(logical, completed_files)?;
    let current_ranges = completed_ranges
        .checked_sub(totals.completed_ranges)
        .ok_or_else(|| invalid("repair range prefix precedes completed files"))?;
    if completed_files == logical.file_count {
        if current_ranges != 0 {
            return Err(invalid("repair range prefix exceeds completed files"));
        }
        return Ok(totals);
    }
    let file = logical
        .files
        .get(to_usize(completed_files, "repair current file ordinal")?)
        .ok_or_else(|| invalid("repair current file exceeds the plan"))?;
    match &file.action {
        GenerationRepairFileAction::PatchMerkleRanges {
            difference_report, ..
        } => {
            if current_ranges > difference_report.ranges.len() as u64 {
                return Err(invalid("repair current range prefix exceeds the plan"));
            }
            let tree = file
                .source
                .merkle
                .as_ref()
                .ok_or_else(|| invalid("repair patch source tree is absent"))?;
            for range in difference_report
                .ranges
                .iter()
                .take(to_usize(current_ranges, "repair current range count")?)
            {
                totals.payload_bytes = totals
                    .payload_bytes
                    .checked_add(range_payload_bytes(
                        range,
                        file.source.bytes,
                        u64::from(tree.leaf_bytes),
                    )?)
                    .ok_or_else(|| limit("repair partial payload bytes overflow"))?;
            }
            totals.completed_ranges = completed_ranges;
        }
        GenerationRepairFileAction::ReuseWhole | GenerationRepairFileAction::ReplaceWhole => {
            if current_ranges != 0 {
                return Err(invalid("repair flat action has a range prefix"));
            }
        }
    }
    Ok(totals)
}

fn file_range_count(file: &crate::GenerationRepairFilePlan) -> Result<u64> {
    match &file.action {
        GenerationRepairFileAction::PatchMerkleRanges {
            difference_report, ..
        } => u64::try_from(difference_report.ranges.len())
            .map_err(|_| limit("repair file range count exceeds u64")),
        GenerationRepairFileAction::ReuseWhole | GenerationRepairFileAction::ReplaceWhole => Ok(0),
    }
}

fn range_payload_bytes(
    range: &cognivium_integrity_tree::LeafRange,
    payload_bytes: u64,
    leaf_bytes: u64,
) -> Result<u64> {
    let start = range
        .first
        .checked_mul(leaf_bytes)
        .ok_or_else(|| limit("repair range start overflows"))?;
    let end = range
        .end
        .checked_mul(leaf_bytes)
        .ok_or_else(|| limit("repair range end overflows"))?
        .min(payload_bytes);
    end.checked_sub(start)
        .ok_or_else(|| invalid("repair range byte interval is invalid"))
}

fn to_usize(value: u64, label: &'static str) -> Result<usize> {
    usize::try_from(value).map_err(|_| limit(format!("{label} exceeds usize")))
}

pub(super) fn file_coverage_digest(
    previous: &Digest,
    execution: &Digest,
    file_ordinal: u64,
    bytes: u64,
    target_digest: &Digest,
    proof_digest: &Digest,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-coverage-event-v1\0");
    update_digest(&mut hasher, previous);
    update_digest(&mut hasher, execution);
    hasher.update(&[2]);
    hasher.update(&file_ordinal.to_be_bytes());
    hasher.update(&u64::MAX.to_be_bytes());
    hasher.update(&0_u64.to_be_bytes());
    hasher.update(&bytes.to_be_bytes());
    update_digest(&mut hasher, target_digest);
    update_digest(&mut hasher, proof_digest);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn range_coverage_digest(
    previous: &Digest,
    execution: &Digest,
    file_ordinal: u64,
    range_ordinal: u64,
    offset: u64,
    bytes: u64,
    target_digest: &Digest,
    proof_digest: &Digest,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-coverage-event-v1\0");
    update_digest(&mut hasher, previous);
    update_digest(&mut hasher, execution);
    hasher.update(&[1]);
    hasher.update(&file_ordinal.to_be_bytes());
    hasher.update(&range_ordinal.to_be_bytes());
    hasher.update(&offset.to_be_bytes());
    hasher.update(&bytes.to_be_bytes());
    update_digest(&mut hasher, target_digest);
    update_digest(&mut hasher, proof_digest);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

enum SlotState {
    Missing,
    Valid(Box<RepairLedger>),
    Invalid,
}

pub(super) fn select_ledger(
    store: &LocalGenerationStore,
    control: &Path,
    logical: &GenerationRepairPlan,
    source: &ReplicaGenerationManifest,
    execution: &GenerationRepairExecutionPlan,
) -> Result<RepairLedger> {
    let mut slots = [SlotState::Missing, SlotState::Missing];
    for (index, name) in LEDGER_FILES.iter().enumerate() {
        let path = control.join(name);
        if !io::path_exists(&path, &store.governor, store.context)? {
            continue;
        }
        slots[index] = match read_ledger(store, &path, logical, source, execution) {
            Ok(ledger) if slot_for_sequence(ledger.sequence) == index => {
                SlotState::Valid(Box::new(ledger))
            }
            Ok(_) | Err(_) => SlotState::Invalid,
        };
    }
    let valid: Vec<(usize, RepairLedger)> = slots
        .iter()
        .enumerate()
        .filter_map(|(index, slot)| match slot {
            SlotState::Valid(ledger) => Some((index, ledger.as_ref().clone())),
            SlotState::Missing | SlotState::Invalid => None,
        })
        .collect();
    let (selected_slot, selected) = match valid.as_slice() {
        [] => return Err(invalid("repair workspace has no valid ledger slot")),
        [(slot, ledger)] => (*slot, ledger.clone()),
        [(left_slot, left), (right_slot, right)] => {
            let (older, newer_slot, newer) = if left.sequence < right.sequence {
                (left, *right_slot, right)
            } else {
                (right, *left_slot, left)
            };
            if older.sequence.checked_add(1) != Some(newer.sequence) {
                return Err(invalid(
                    "repair ledger slots do not contain adjacent sequences",
                ));
            }
            (newer_slot, newer.clone())
        }
        _ => unreachable!("repair has exactly two ledger slots"),
    };
    let selected_file = io::open_regular(
        &control.join(LEDGER_FILES[selected_slot]),
        &store.governor,
        store.context,
    )?;
    io::sync_file(&selected_file, &store.governor, store.context)?;
    drop(selected_file);
    io::sync_directory(control, &store.governor, store.context)?;
    Ok(selected)
}

pub(super) fn publish_ledger(
    control: &Path,
    ledger: &RepairLedger,
    governor: &DeviceIoGovernor,
    context: IoContext,
    hooks: &RepairWorkspaceHooks,
) -> Result<()> {
    let slot = slot_for_sequence(ledger.sequence);
    let path = control.join(LEDGER_FILES[slot]);
    if io::path_exists(&path, governor, context)? {
        io::remove_file(&path, governor, context)?;
        hooks.hit(RepairWorkspaceFaultPoint::ObsoleteSlotRemoved)?;
        io::sync_directory(control, governor, context)?;
        hooks.hit(RepairWorkspaceFaultPoint::SlotRemovalDirectorySynced)?;
    }
    let bytes = encode_ledger(ledger)?;
    let mut file = io::create_new_file(&path, governor, context)?;
    hooks.hit(RepairWorkspaceFaultPoint::CandidateLedgerCreated)?;
    io::write_bytes(&mut file, &bytes, governor, context)?;
    hooks.hit(RepairWorkspaceFaultPoint::CandidateLedgerWritten)?;
    io::sync_file(&file, governor, context)?;
    hooks.hit(RepairWorkspaceFaultPoint::CandidateLedgerSynced)?;
    drop(file);
    io::sync_directory(control, governor, context)?;
    hooks.hit(RepairWorkspaceFaultPoint::CandidateDirectorySynced)
}

pub(super) fn encode_ledger(ledger: &RepairLedger) -> Result<Vec<u8>> {
    bounded_json::serialize(
        ledger,
        ledger.execution_plan.limits.maximum_ledger_slot_bytes,
    )
    .map_err(|value| limit(format!("repair ledger encoding failed: {value}")))
}

fn read_ledger(
    store: &LocalGenerationStore,
    path: &Path,
    logical: &GenerationRepairPlan,
    source: &ReplicaGenerationManifest,
    execution: &GenerationRepairExecutionPlan,
) -> Result<RepairLedger> {
    let bytes = io::read_bounded(
        path,
        execution.limits.maximum_ledger_slot_bytes,
        "repair ledger",
        &store.governor,
        store.context,
    )?;
    let ledger: RepairLedger = serde_json::from_slice(&bytes)
        .map_err(|value| invalid(format!("repair ledger is invalid: {value}")))?;
    ledger.validate(logical, source, execution)?;
    if bytes != encode_ledger(&ledger)? {
        return Err(invalid("repair ledger encoding is not canonical"));
    }
    Ok(ledger)
}

fn slot_for_sequence(sequence: u64) -> usize {
    ((sequence - 1) & 1) as usize
}

fn phase_id(phase: GenerationRepairWorkspacePhase) -> u8 {
    match phase {
        GenerationRepairWorkspacePhase::Initializing => 1,
        GenerationRepairWorkspacePhase::Prepared => 2,
        GenerationRepairWorkspacePhase::BuildingFiles => 3,
        GenerationRepairWorkspacePhase::VerifyingGeneration => 4,
        GenerationRepairWorkspacePhase::ReadyToPublish => 5,
        GenerationRepairWorkspacePhase::Published => 6,
    }
}

pub(super) fn initial_coverage_digest(
    basis: &Digest,
    source: &Digest,
    execution: &Digest,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-coverage-v1\0");
    update_digest(&mut hasher, basis);
    update_digest(&mut hasher, source);
    update_digest(&mut hasher, execution);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_bytes(hasher, digest.algorithm.as_bytes());
    update_bytes(hasher, digest.value.as_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn map_invalid(value: StableError) -> StableError {
    invalid(format!("repair workspace input is invalid: {value}"))
}

fn invalid(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_WORKSPACE_INVALID", message)
}

fn conflict(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_WORKSPACE_CONFLICT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_WORKSPACE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_common::Digest;

    use super::*;
    use crate::{
        GenerationRepairExecutionEnvironment, GenerationRepairExecutionLimits,
        GenerationRepairExecutionPlan, plan_generation_repair, plan_generation_repair_execution,
    };

    #[test]
    fn range_successor_is_an_exact_global_prefix_and_sequence() {
        let fixture = crate::generation_repair_tests::fixture();
        let logical = plan_generation_repair(
            &fixture.basis,
            &fixture.source,
            fixture.differences,
            fixture.limits,
        )
        .unwrap();
        let runtime = crate::generation_repair_tests::execution_runtime();
        let execution = plan_generation_repair_execution(
            &logical,
            &fixture.basis,
            &fixture.source,
            crate::generation_repair_tests::execution_environment(),
            Some(&runtime),
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
        )
        .unwrap();
        let mut ledger = RepairLedger::initial(&logical, &fixture.source, &execution)
            .prepared_successor(&logical, &fixture.source, &execution)
            .unwrap()
            .building_files_successor(&logical, &fixture.source, &execution)
            .unwrap();
        for ordinal in 0..4 {
            ledger = ledger
                .file_completed_successor(
                    &logical,
                    &fixture.source,
                    &execution,
                    ordinal,
                    &Digest::blake3(format!("file-proof-{ordinal}").as_bytes()),
                )
                .unwrap();
        }
        let before_payload = ledger.progress.durable_payload_bytes;
        ledger = ledger
            .range_completed_successor(
                &logical,
                &fixture.source,
                &execution,
                4,
                0,
                &Digest::blake3(b"range-proof-0"),
            )
            .unwrap();
        assert_eq!(ledger.sequence, 8);
        assert_eq!(ledger.progress.completed_files, 4);
        assert_eq!(ledger.progress.completed_ranges, 1);
        assert_eq!(
            ledger.progress.durable_payload_bytes - before_payload,
            65_536
        );
        assert_eq!(
            ledger
                .range_completed_successor(
                    &logical,
                    &fixture.source,
                    &execution,
                    4,
                    1,
                    &Digest::blake3(b"range-proof-1"),
                )
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_WORKSPACE_CONFLICT"
        );
        ledger = ledger
            .file_completed_successor(
                &logical,
                &fixture.source,
                &execution,
                4,
                &Digest::blake3(b"patch-file-proof"),
            )
            .unwrap();
        assert_eq!(ledger.sequence, 9);
        assert_eq!(ledger.progress.completed_files, 5);
        ledger = ledger
            .file_completed_successor(
                &logical,
                &fixture.source,
                &execution,
                5,
                &Digest::blake3(b"final-file-proof"),
            )
            .unwrap();
        ledger = ledger
            .verifying_generation_successor(&logical, &fixture.source, &execution)
            .unwrap();
        assert_eq!(ledger.sequence, 11);
        assert_eq!(
            ledger.progress.phase,
            GenerationRepairWorkspacePhase::VerifyingGeneration
        );
        assert_eq!(
            ledger
                .verifying_generation_successor(&logical, &fixture.source, &execution)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_WORKSPACE_CONFLICT"
        );
        let mut resigned_sequence = ledger.clone();
        resigned_sequence.sequence += 1;
        resigned_sequence.ledger_digest = resigned_sequence.canonical_digest();
        assert_eq!(
            resigned_sequence
                .validate(&logical, &fixture.source, &execution)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_WORKSPACE_INVALID"
        );
        ledger = ledger
            .ready_to_publish_successor(&logical, &fixture.source, &execution)
            .unwrap();
        assert_eq!(ledger.sequence, 12);
        assert_eq!(
            ledger.progress.phase,
            GenerationRepairWorkspacePhase::ReadyToPublish
        );
        assert_eq!(
            ledger
                .ready_to_publish_successor(&logical, &fixture.source, &execution)
                .unwrap_err()
                .code,
            "REPLICA_REPAIR_WORKSPACE_CONFLICT"
        );
    }

    #[test]
    fn ledger_v1_wire_has_an_architecture_stable_digest() {
        let execution_plan = GenerationRepairExecutionPlan {
            format_version: 2,
            logical_plan_digest: Digest::blake3(b"ledger-golden-logical"),
            source_generation_digest: Digest::blake3(b"ledger-golden-source"),
            semantic_profile: crate::generation_repair_tests::semantic_profile(),
            limits: GenerationRepairExecutionLimits {
                transfer_buffer_bytes: 1_048_576,
                tree_page_bytes: 65_536,
                tree_cache_slots: 2,
                maximum_plan_bytes: 67_108_864,
                maximum_ledger_slot_bytes: 1_048_576,
                maximum_resident_bytes: 268_435_456,
                maximum_capacity_bytes: 281_474_976_710_656,
                maximum_device_read_bytes: 562_949_953_421_312,
                maximum_device_write_bytes: 562_949_953_421_312,
                maximum_device_total_bytes: 1_125_899_906_842_624,
                maximum_metadata_operations: 100_000_000,
                deadline_millis: 3_600_000,
            },
            environment: GenerationRepairExecutionEnvironment {
                allocation_unit_bytes: 4096,
                maximum_manifest_bytes: 67_108_864,
                maximum_control_bytes: 1_048_576,
                maximum_io_request_bytes: 8_388_608,
            },
            workspace_contract_bytes: 512,
            plan_document_bytes: 111,
            manifest_document_bytes: 222,
            directory_count: 3,
            ledger_checkpoint_count: 5,
            payload_allocation_bytes: 4096,
            sidecar_allocation_bytes: 8192,
            directory_allocation_bytes: 12_288,
            repair_control_allocation_bytes: 16_384,
            publication_allocation_bytes: 20_480,
            capacity_bytes: 61_440,
            resident_bytes: 2_097_152,
            basis_read_bytes: 10,
            basis_sidecar_recovery_bytes: 0,
            patch_readback_bytes: 20,
            final_readback_bytes: 30,
            output_write_bytes: 40,
            device_read_bytes: 60,
            device_write_bytes: 70,
            device_total_bytes: 130,
            metadata_operation_upper_bound: 64,
            execution_digest: Digest::blake3(b"ledger-golden-execution"),
        };
        let mut ledger = RepairLedger {
            format_version: LEDGER_FORMAT_VERSION,
            sequence: 7,
            basis_generation_digest: Digest::blake3(b"ledger-golden-basis"),
            source_generation_digest: Digest::blake3(b"ledger-golden-source"),
            logical_plan_digest: Digest::blake3(b"ledger-golden-logical"),
            execution_plan,
            progress: GenerationRepairWorkspaceProgress {
                phase: GenerationRepairWorkspacePhase::BuildingFiles,
                completed_files: 2,
                completed_ranges: 3,
                durable_payload_bytes: 4097,
                durable_sidecar_bytes: 257,
                coverage_digest: Digest::blake3(b"ledger-golden-coverage"),
            },
            ledger_digest: Digest::blake3(b"pending-repair-ledger"),
        };
        ledger.ledger_digest = ledger.canonical_digest();

        let encoded = encode_ledger(&ledger).unwrap();
        assert_eq!(
            Digest::blake3(&encoded).value,
            "ed6ea2654f669dca1c4942f2e8863474f85b0dd4d8dfc13245f0293fdbc4b953"
        );
    }
}
