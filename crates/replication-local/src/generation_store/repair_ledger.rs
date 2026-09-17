use std::path::Path;

use cognivium_common::{Digest, Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use serde::{Deserialize, Serialize};

use crate::{
    GenerationRepairPlan, ReplicaGenerationManifest, bounded_json, error,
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
                if self.sequence >= 2 && self.progress_is_empty() => {}
            GenerationRepairWorkspacePhase::Initializing
            | GenerationRepairWorkspacePhase::Prepared => {
                return Err(invalid("repair initialization ledger progress is invalid"));
            }
            _ => {}
        }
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
    for (index, slot) in slots.iter().enumerate() {
        if matches!(slot, SlotState::Invalid) {
            io::remove_file(
                &control.join(LEDGER_FILES[index]),
                &store.governor,
                store.context,
            )?;
            io::sync_directory(control, &store.governor, store.context)?;
        }
    }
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

fn initial_coverage_digest(basis: &Digest, source: &Digest, execution: &Digest) -> Digest {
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
        GenerationRepairExecutionPlan,
    };

    #[test]
    fn ledger_v1_wire_has_an_architecture_stable_digest() {
        let execution_plan = GenerationRepairExecutionPlan {
            format_version: 2,
            logical_plan_digest: Digest::blake3(b"ledger-golden-logical"),
            source_generation_digest: Digest::blake3(b"ledger-golden-source"),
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
            "7796f63182669023db44a675e259af98376784daaf5610ad49b549a6979a68d4"
        );
    }
}
