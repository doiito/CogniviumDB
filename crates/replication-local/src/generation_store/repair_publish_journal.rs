use std::path::{Path, PathBuf};

use cognivium_common::{Digest, Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use serde::{Deserialize, Serialize};

use crate::{
    bounded_json,
    faults::{RepairPublicationFaultPoint, RepairPublicationHooks},
    generation_manifest::validate_digest,
    io,
};

use super::{
    FORMAT_CONTENT, GENERATION_FILE, GenerationRepairExecutionPlan,
    GenerationRepairSemanticReceipt, GenerationRepairWorkspace, LocalGenerationStore,
    LocalReplicationConfig, ReplicaGenerationManifest, current_generation_name, inventory,
    load_generation_manifest, read_directory, validate_generation_name,
};

pub(super) const REPAIR_PUBLICATION_BOOTSTRAP_BYTES: usize = 640;
pub(super) const REPAIR_PUBLICATION_BOOTSTRAP_FILE: &str = "PUBLISH.bin";
pub(super) const REPAIR_PUBLICATION_SLOT_FILES: [&str; 2] = ["SLOT-0.json", "SLOT-1.json"];
pub(super) const REPAIR_PUBLICATION_PREFIX: &str = "repair-publish-";
pub(super) const REPAIR_PUBLICATION_INITIAL_PREFIX: &str = "repair-publish-init-";

const BOOTSTRAP_HASH_OFFSET: usize = REPAIR_PUBLICATION_BOOTSTRAP_BYTES - 32;
const BOOTSTRAP_MAGIC: &[u8] = b"COGNIVIUM-REPAIR-PUBLISH";
const BOOTSTRAP_FORMAT_VERSION: u16 = 1;
const SLOT_FORMAT_VERSION: u16 = 1;
const GENERATION_NAME_BYTES: usize = 39;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RepairPublicationResources {
    pub(super) allocation_unit_bytes: u64,
    pub(super) maximum_manifest_bytes: u64,
    pub(super) maximum_control_bytes: u64,
    pub(super) maximum_io_request_bytes: u64,
    pub(super) maximum_slot_bytes: u64,
    pub(super) resident_bytes: u64,
    pub(super) capacity_bytes: u64,
    pub(super) device_read_bytes: u64,
    pub(super) device_write_bytes: u64,
    pub(super) device_total_bytes: u64,
    pub(super) metadata_operations: u64,
    pub(super) deadline_millis: u64,
}

impl RepairPublicationResources {
    pub(super) fn from_execution(execution: &GenerationRepairExecutionPlan) -> Result<Self> {
        execution.validate().map_err(map_invalid)?;
        Ok(Self {
            allocation_unit_bytes: execution.environment.allocation_unit_bytes,
            maximum_manifest_bytes: execution.environment.maximum_manifest_bytes,
            maximum_control_bytes: execution.environment.maximum_control_bytes,
            maximum_io_request_bytes: execution.environment.maximum_io_request_bytes,
            maximum_slot_bytes: execution.environment.maximum_control_bytes,
            resident_bytes: u64::try_from(execution.resident_bytes)
                .map_err(|_| limit("repair publication resident bytes exceed u64"))?,
            capacity_bytes: execution.capacity_bytes,
            device_read_bytes: execution.device_read_bytes,
            device_write_bytes: execution.device_write_bytes,
            device_total_bytes: execution.device_total_bytes,
            metadata_operations: execution.metadata_operation_upper_bound,
            deadline_millis: execution.limits.deadline_millis,
        })
    }

    fn validate(self) -> Result<()> {
        if self.allocation_unit_bytes == 0
            || self.maximum_manifest_bytes == 0
            || self.maximum_control_bytes == 0
            || self.maximum_io_request_bytes == 0
            || self.maximum_slot_bytes == 0
            || self.resident_bytes == 0
            || self.capacity_bytes == 0
            || self.device_read_bytes == 0
            || self.device_write_bytes == 0
            || self.device_total_bytes == 0
            || self.metadata_operations == 0
            || self.deadline_millis == 0
            || self.device_read_bytes.checked_add(self.device_write_bytes)
                != Some(self.device_total_bytes)
            || self.maximum_slot_bytes > self.maximum_control_bytes
        {
            return Err(invalid(
                "repair publication bootstrap resources are invalid",
            ));
        }
        Ok(())
    }

    fn values(self) -> [u64; 12] {
        [
            self.allocation_unit_bytes,
            self.maximum_manifest_bytes,
            self.maximum_control_bytes,
            self.maximum_io_request_bytes,
            self.maximum_slot_bytes,
            self.resident_bytes,
            self.capacity_bytes,
            self.device_read_bytes,
            self.device_write_bytes,
            self.device_total_bytes,
            self.metadata_operations,
            self.deadline_millis,
        ]
    }

    fn from_values(values: [u64; 12]) -> Result<Self> {
        let resources = Self {
            allocation_unit_bytes: values[0],
            maximum_manifest_bytes: values[1],
            maximum_control_bytes: values[2],
            maximum_io_request_bytes: values[3],
            maximum_slot_bytes: values[4],
            resident_bytes: values[5],
            capacity_bytes: values[6],
            device_read_bytes: values[7],
            device_write_bytes: values[8],
            device_total_bytes: values[9],
            metadata_operations: values[10],
            deadline_millis: values[11],
        };
        resources.validate()?;
        Ok(resources)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RepairPublicationBootstrap {
    store_format_digest: Digest,
    basis_generation_digest: Digest,
    source_generation_digest: Digest,
    source_receiver_state_digest: Digest,
    logical_plan_digest: Digest,
    execution_digest: Digest,
    coverage_digest: Digest,
    semantic_profile_digest: Digest,
    manifest_document_digest: Digest,
    target_generation_name: String,
    manifest_document_bytes: u64,
    ready_ledger_sequence: u64,
    resources: RepairPublicationResources,
}

impl RepairPublicationBootstrap {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        basis_generation_digest: Digest,
        source: &ReplicaGenerationManifest,
        logical_plan_digest: Digest,
        execution: &GenerationRepairExecutionPlan,
        coverage_digest: Digest,
        manifest_document_digest: Digest,
        ready_ledger_sequence: u64,
    ) -> Result<Self> {
        source.validate().map_err(map_invalid)?;
        execution.validate().map_err(map_invalid)?;
        let value = Self {
            store_format_digest: Digest::blake3(FORMAT_CONTENT),
            basis_generation_digest,
            source_generation_digest: source.generation_digest.clone(),
            source_receiver_state_digest: source.receiver_state_digest.clone(),
            logical_plan_digest,
            execution_digest: execution.execution_digest.clone(),
            coverage_digest,
            semantic_profile_digest: execution.semantic_profile.profile_digest.clone(),
            manifest_document_digest,
            target_generation_name: source.generation_name()?,
            manifest_document_bytes: execution.manifest_document_bytes,
            ready_ledger_sequence,
            resources: RepairPublicationResources::from_execution(execution)?,
        };
        value.validate()?;
        Ok(value)
    }

    pub(super) fn encode(&self) -> Result<[u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES]> {
        self.validate()?;
        let mut bytes = [0_u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES];
        bytes[..BOOTSTRAP_MAGIC.len()].copy_from_slice(BOOTSTRAP_MAGIC);
        let mut offset = 32;
        write_u16(&mut bytes, &mut offset, BOOTSTRAP_FORMAT_VERSION)?;
        write_u16(
            &mut bytes,
            &mut offset,
            super::GENERATION_REPAIR_EXECUTION_PLAN_VERSION,
        )?;
        offset = offset
            .checked_add(4)
            .ok_or_else(|| invalid("repair publication reserved offset overflows"))?;
        for digest in [
            &self.store_format_digest,
            &self.basis_generation_digest,
            &self.source_generation_digest,
            &self.source_receiver_state_digest,
            &self.logical_plan_digest,
            &self.execution_digest,
            &self.coverage_digest,
            &self.semantic_profile_digest,
            &self.manifest_document_digest,
        ] {
            write_digest(&mut bytes, &mut offset, digest)?;
        }
        write_u16(
            &mut bytes,
            &mut offset,
            u16::try_from(self.target_generation_name.len())
                .map_err(|_| limit("repair publication generation name exceeds u16"))?,
        )?;
        let mut name = [0_u8; GENERATION_NAME_BYTES];
        name.copy_from_slice(self.target_generation_name.as_bytes());
        write_fixed(&mut bytes, &mut offset, &name)?;
        write_u64(&mut bytes, &mut offset, self.manifest_document_bytes)?;
        write_u64(&mut bytes, &mut offset, self.ready_ledger_sequence)?;
        for value in self.resources.values() {
            write_u64(&mut bytes, &mut offset, value)?;
        }
        if offset > BOOTSTRAP_HASH_OFFSET {
            return Err(invalid(
                "repair publication fields exceed the fixed bootstrap",
            ));
        }
        let digest = bootstrap_digest(&bytes[..BOOTSTRAP_HASH_OFFSET]);
        bytes[BOOTSTRAP_HASH_OFFSET..].copy_from_slice(&digest);
        Ok(bytes)
    }

    pub(super) fn decode(bytes: &[u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES]) -> Result<Self> {
        if bytes[..BOOTSTRAP_MAGIC.len()] != *BOOTSTRAP_MAGIC
            || bytes[BOOTSTRAP_MAGIC.len()..32]
                .iter()
                .any(|byte| *byte != 0)
        {
            return Err(invalid("repair publication bootstrap magic is invalid"));
        }
        if bytes[BOOTSTRAP_HASH_OFFSET..] != bootstrap_digest(&bytes[..BOOTSTRAP_HASH_OFFSET]) {
            return Err(invalid("repair publication bootstrap digest differs"));
        }
        let mut offset = 32;
        let format_version = read_u16(bytes, &mut offset)?;
        let execution_version = read_u16(bytes, &mut offset)?;
        if format_version != BOOTSTRAP_FORMAT_VERSION
            || execution_version != super::GENERATION_REPAIR_EXECUTION_PLAN_VERSION
            || bytes[offset..offset + 4].iter().any(|byte| *byte != 0)
        {
            return Err(invalid("repair publication bootstrap version is invalid"));
        }
        offset += 4;
        let store_format_digest = read_digest(bytes, &mut offset)?;
        let basis_generation_digest = read_digest(bytes, &mut offset)?;
        let source_generation_digest = read_digest(bytes, &mut offset)?;
        let source_receiver_state_digest = read_digest(bytes, &mut offset)?;
        let logical_plan_digest = read_digest(bytes, &mut offset)?;
        let execution_digest = read_digest(bytes, &mut offset)?;
        let coverage_digest = read_digest(bytes, &mut offset)?;
        let semantic_profile_digest = read_digest(bytes, &mut offset)?;
        let manifest_document_digest = read_digest(bytes, &mut offset)?;
        let name_length = usize::from(read_u16(bytes, &mut offset)?);
        let name_bytes: [u8; GENERATION_NAME_BYTES] = read_fixed(bytes, &mut offset)?;
        if name_length != GENERATION_NAME_BYTES {
            return Err(invalid(
                "repair publication generation name length is invalid",
            ));
        }
        let target_generation_name = std::str::from_utf8(&name_bytes)
            .map_err(|_| invalid("repair publication generation name is not UTF-8"))?
            .to_owned();
        let manifest_document_bytes = read_u64(bytes, &mut offset)?;
        let ready_ledger_sequence = read_u64(bytes, &mut offset)?;
        let mut resource_values = [0_u64; 12];
        for value in &mut resource_values {
            *value = read_u64(bytes, &mut offset)?;
        }
        if bytes[offset..BOOTSTRAP_HASH_OFFSET]
            .iter()
            .any(|byte| *byte != 0)
        {
            return Err(invalid(
                "repair publication bootstrap reserved bytes are nonzero",
            ));
        }
        let value = Self {
            store_format_digest,
            basis_generation_digest,
            source_generation_digest,
            source_receiver_state_digest,
            logical_plan_digest,
            execution_digest,
            coverage_digest,
            semantic_profile_digest,
            manifest_document_digest,
            target_generation_name,
            manifest_document_bytes,
            ready_ledger_sequence,
            resources: RepairPublicationResources::from_values(resource_values)?,
        };
        value.validate()?;
        Ok(value)
    }

    pub(super) fn document_digest(&self) -> Result<Digest> {
        Ok(Digest::blake3(&self.encode()?))
    }

    pub(super) fn maximum_slot_bytes(&self) -> u64 {
        self.resources.maximum_slot_bytes
    }

    pub(super) fn execution_digest(&self) -> &Digest {
        &self.execution_digest
    }

    pub(super) fn source_generation_digest(&self) -> &Digest {
        &self.source_generation_digest
    }

    fn validate_execution(&self, execution: &GenerationRepairExecutionPlan) -> Result<()> {
        execution.validate().map_err(map_invalid)?;
        if self.execution_digest != execution.execution_digest
            || self.logical_plan_digest != execution.logical_plan_digest
            || self.source_generation_digest != execution.source_generation_digest
            || self.semantic_profile_digest != execution.semantic_profile.profile_digest
            || self.manifest_document_bytes != execution.manifest_document_bytes
            || self.resources != RepairPublicationResources::from_execution(execution)?
        {
            return Err(conflict(
                "repair publication bootstrap differs from its execution plan",
            ));
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        for (digest, label) in [
            (&self.store_format_digest, "publication store format"),
            (
                &self.basis_generation_digest,
                "publication basis generation",
            ),
            (
                &self.source_generation_digest,
                "publication source generation",
            ),
            (
                &self.source_receiver_state_digest,
                "publication receiver state",
            ),
            (&self.logical_plan_digest, "publication logical plan"),
            (&self.execution_digest, "publication execution"),
            (&self.coverage_digest, "publication coverage"),
            (
                &self.semantic_profile_digest,
                "publication semantic profile",
            ),
            (
                &self.manifest_document_digest,
                "publication manifest document",
            ),
        ] {
            require_blake3(digest, label)?;
        }
        validate_generation_name(&self.target_generation_name).map_err(map_invalid)?;
        self.resources.validate()?;
        if self.store_format_digest != Digest::blake3(FORMAT_CONTENT)
            || self.manifest_document_bytes == 0
            || self.manifest_document_bytes > self.resources.maximum_manifest_bytes
            || self.ready_ledger_sequence == 0
        {
            return Err(invalid("repair publication bootstrap identity is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum RepairPublicationPhase {
    Prepared,
    Sealed,
    ControlRemoved,
    GenerationMoved,
    CurrentVisible,
}

impl RepairPublicationPhase {
    const fn sequence(self) -> u64 {
        match self {
            Self::Prepared => 1,
            Self::Sealed => 2,
            Self::ControlRemoved => 3,
            Self::GenerationMoved => 4,
            Self::CurrentVisible => 5,
        }
    }

    const fn successor(self) -> Option<Self> {
        match self {
            Self::Prepared => Some(Self::Sealed),
            Self::Sealed => Some(Self::ControlRemoved),
            Self::ControlRemoved => Some(Self::GenerationMoved),
            Self::GenerationMoved => Some(Self::CurrentVisible),
            Self::CurrentVisible => None,
        }
    }

    const fn id(self) -> u8 {
        self.sequence() as u8
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct RepairPublicationSlot {
    format_version: u16,
    sequence: u64,
    phase: RepairPublicationPhase,
    bootstrap_digest: Digest,
    execution_digest: Digest,
    source_generation_digest: Digest,
    semantic_receipt_digest: Digest,
    slot_digest: Digest,
}

impl RepairPublicationSlot {
    pub(super) fn initial(
        bootstrap: &RepairPublicationBootstrap,
        semantic_receipt_digest: Digest,
    ) -> Result<Self> {
        require_blake3(&semantic_receipt_digest, "publication semantic receipt")?;
        let mut value = Self {
            format_version: SLOT_FORMAT_VERSION,
            sequence: 1,
            phase: RepairPublicationPhase::Prepared,
            bootstrap_digest: bootstrap.document_digest()?,
            execution_digest: bootstrap.execution_digest().clone(),
            source_generation_digest: bootstrap.source_generation_digest().clone(),
            semantic_receipt_digest,
            slot_digest: Digest::blake3(b"pending-repair-publication-slot"),
        };
        value.slot_digest = value.canonical_digest();
        value.validate(bootstrap)?;
        Ok(value)
    }

    pub(super) fn successor(&self, bootstrap: &RepairPublicationBootstrap) -> Result<Self> {
        self.validate(bootstrap)?;
        let phase = self
            .phase
            .successor()
            .ok_or_else(|| conflict("repair publication journal is already complete"))?;
        let mut next = self.clone();
        next.sequence = next
            .sequence
            .checked_add(1)
            .ok_or_else(|| limit("repair publication sequence overflows"))?;
        next.phase = phase;
        next.slot_digest = next.canonical_digest();
        next.validate(bootstrap)?;
        Ok(next)
    }

    pub(super) const fn sequence(&self) -> u64 {
        self.sequence
    }

    pub(super) const fn phase(&self) -> RepairPublicationPhase {
        self.phase
    }

    pub(super) fn semantic_receipt_digest(&self) -> &Digest {
        &self.semantic_receipt_digest
    }

    pub(super) fn slot_digest(&self) -> &Digest {
        &self.slot_digest
    }

    pub(super) fn encode(&self, bootstrap: &RepairPublicationBootstrap) -> Result<Vec<u8>> {
        self.validate(bootstrap)?;
        bounded_json::serialize(self, bootstrap.maximum_slot_bytes())
            .map_err(|value| limit(format!("repair publication slot encoding failed: {value}")))
    }

    pub(super) fn decode(bytes: &[u8], bootstrap: &RepairPublicationBootstrap) -> Result<Self> {
        if bytes.len() as u64 > bootstrap.maximum_slot_bytes() {
            return Err(limit("repair publication slot exceeds its bound"));
        }
        let value: Self = serde_json::from_slice(bytes)
            .map_err(|error| invalid(format!("repair publication slot is invalid: {error}")))?;
        value.validate(bootstrap)?;
        if bytes != value.encode(bootstrap)? {
            return Err(invalid("repair publication slot encoding is not canonical"));
        }
        Ok(value)
    }

    fn validate(&self, bootstrap: &RepairPublicationBootstrap) -> Result<()> {
        bootstrap.validate()?;
        for (digest, label) in [
            (&self.bootstrap_digest, "publication bootstrap"),
            (&self.execution_digest, "publication execution"),
            (
                &self.source_generation_digest,
                "publication source generation",
            ),
            (
                &self.semantic_receipt_digest,
                "publication semantic receipt",
            ),
            (&self.slot_digest, "publication slot"),
        ] {
            require_blake3(digest, label)?;
        }
        if self.format_version != SLOT_FORMAT_VERSION
            || self.sequence != self.phase.sequence()
            || self.bootstrap_digest != bootstrap.document_digest()?
            || self.execution_digest != *bootstrap.execution_digest()
            || self.source_generation_digest != *bootstrap.source_generation_digest()
            || self.slot_digest != self.canonical_digest()
        {
            return Err(invalid("repair publication slot identity is invalid"));
        }
        Ok(())
    }

    fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-repair-publication-slot-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        hasher.update(&self.sequence.to_be_bytes());
        hasher.update(&[self.phase.id()]);
        for digest in [
            &self.bootstrap_digest,
            &self.execution_digest,
            &self.source_generation_digest,
            &self.semantic_receipt_digest,
        ] {
            update_digest(&mut hasher, digest);
        }
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

enum SlotState {
    Missing,
    Valid(Box<RepairPublicationSlot>),
    Invalid,
}

pub(super) fn select_publication_slot(
    encoded: [Option<&[u8]>; 2],
    bootstrap: &RepairPublicationBootstrap,
) -> Result<RepairPublicationSlot> {
    let mut states = [SlotState::Missing, SlotState::Missing];
    for (index, bytes) in encoded.into_iter().enumerate() {
        let Some(bytes) = bytes else {
            continue;
        };
        states[index] = match RepairPublicationSlot::decode(bytes, bootstrap) {
            Ok(slot) if slot_for_sequence(slot.sequence()) == index => {
                SlotState::Valid(Box::new(slot))
            }
            Ok(_) | Err(_) => SlotState::Invalid,
        };
    }
    let valid: Vec<RepairPublicationSlot> = states
        .into_iter()
        .filter_map(|state| match state {
            SlotState::Valid(slot) => Some(*slot),
            SlotState::Missing | SlotState::Invalid => None,
        })
        .collect();
    match valid.as_slice() {
        [] => Err(invalid("repair publication journal has no valid slot")),
        [slot] if slot.phase() != RepairPublicationPhase::CurrentVisible => Ok(slot.clone()),
        [_] => Err(invalid(
            "repair publication terminal slot is missing its adjacent predecessor",
        )),
        [left, right] => {
            let (older, newer) = if left.sequence() < right.sequence() {
                (left, right)
            } else {
                (right, left)
            };
            if older.sequence().checked_add(1) != Some(newer.sequence())
                || older.phase().successor() != Some(newer.phase())
                || older.semantic_receipt_digest() != newer.semantic_receipt_digest()
            {
                return Err(invalid(
                    "repair publication slots are not adjacent successors",
                ));
            }
            Ok(newer.clone())
        }
        _ => unreachable!("repair publication journal has exactly two slots"),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RepairPublicationJournalState {
    pub(super) bootstrap_digest: Digest,
    pub(super) sequence: u64,
    pub(super) phase: RepairPublicationPhase,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RepairPublicationJournalInspection {
    pub(super) execution_digest: Digest,
    pub(super) phase: RepairPublicationPhase,
    pub(super) observed_phase: RepairPublicationPhase,
    bootstrap: RepairPublicationBootstrap,
    sequence: u64,
    semantic_receipt_digest: Digest,
    slot_digest: Digest,
}

impl RepairPublicationJournalInspection {
    pub(super) fn target_generation_name(&self) -> &str {
        &self.bootstrap.target_generation_name
    }

    pub(super) fn basis_generation_digest(&self) -> &Digest {
        &self.bootstrap.basis_generation_digest
    }

    pub(super) fn semantic_profile_digest(&self) -> &Digest {
        &self.bootstrap.semantic_profile_digest
    }

    pub(super) fn source_generation_digest(&self) -> &Digest {
        &self.bootstrap.source_generation_digest
    }

    pub(super) fn source_receiver_state_digest(&self) -> &Digest {
        &self.bootstrap.source_receiver_state_digest
    }

    pub(super) fn manifest_document_digest(&self) -> &Digest {
        &self.bootstrap.manifest_document_digest
    }

    pub(super) fn semantic_receipt_digest(&self) -> &Digest {
        &self.semantic_receipt_digest
    }

    pub(super) fn slot_digest(&self) -> &Digest {
        &self.slot_digest
    }

    pub(super) fn bootstrap_digest(&self) -> Result<Digest> {
        self.bootstrap.document_digest()
    }

    pub(super) fn sequence(&self) -> u64 {
        self.sequence
    }

    pub(super) fn resident_bytes(&self) -> Result<usize> {
        usize::try_from(self.bootstrap.resources.resident_bytes)
            .map_err(|_| limit("repair publication resident bytes exceed address space"))
    }

    pub(super) fn deadline_millis(&self) -> u64 {
        self.bootstrap.resources.deadline_millis
    }

    pub(super) fn source_root(&self, store: &LocalGenerationStore) -> Result<PathBuf> {
        match self.observed_phase {
            RepairPublicationPhase::Prepared
            | RepairPublicationPhase::Sealed
            | RepairPublicationPhase::ControlRemoved => {
                Ok(store.staging.join(workspace_name(&self.execution_digest)?))
            }
            RepairPublicationPhase::GenerationMoved | RepairPublicationPhase::CurrentVisible => {
                Ok(store
                    .generations
                    .join(&self.bootstrap.target_generation_name))
            }
        }
    }
}

pub(super) fn initialize_sealed_journal(
    workspace: &mut GenerationRepairWorkspace,
    manifest_document_digest: Digest,
    semantic_receipt: &GenerationRepairSemanticReceipt,
    hooks: &RepairPublicationHooks,
) -> Result<RepairPublicationJournalState> {
    workspace.require_usable()?;
    workspace.admission.check_deadline()?;
    let bootstrap = RepairPublicationBootstrap::new(
        workspace.logical_plan().basis.generation_digest.clone(),
        workspace.source_manifest(),
        workspace.logical_plan().plan_digest.clone(),
        workspace.execution_plan(),
        workspace.progress().coverage_digest.clone(),
        manifest_document_digest,
        workspace.sequence(),
    )?;
    semantic_receipt.validate_against(&crate::GenerationRepairSemanticRequest {
        candidate_root: workspace.path(),
        source_manifest: workspace.source_manifest(),
        execution_digest: &workspace.execution_plan().execution_digest,
        profile: &workspace.execution_plan().semantic_profile,
        deadline: workspace.admission.deadline(),
        memory: &workspace.admission.semantic_memory,
    })?;
    let staging = workspace
        .path
        .parent()
        .ok_or_else(|| invalid("repair publication workspace has no staging parent"))?;
    let result = (|| {
        let (path, mut slot) = initialize_or_open(
            staging,
            &bootstrap,
            semantic_receipt.receipt_digest.clone(),
            &workspace.governor,
            workspace.context,
            workspace.config,
            hooks,
        )?;
        if slot.phase() == RepairPublicationPhase::Prepared {
            let next = slot.successor(&bootstrap)?;
            publish_slot(
                &path,
                &next,
                &bootstrap,
                &workspace.governor,
                workspace.context,
                hooks,
            )?;
            slot = next;
        }
        if slot.phase() != RepairPublicationPhase::Sealed {
            return Err(conflict(
                "repair publication journal is not at the sealed workspace state",
            ));
        }
        io::sync_directory(&path, &workspace.governor, workspace.context)?;
        io::sync_directory(staging, &workspace.governor, workspace.context)?;
        Ok(RepairPublicationJournalState {
            bootstrap_digest: bootstrap.document_digest()?,
            sequence: slot.sequence(),
            phase: slot.phase(),
        })
    })();
    if result.is_err() {
        workspace.poisoned = true;
    }
    result
}

#[allow(clippy::too_many_arguments)]
pub(super) fn advance_journal(
    staging: &Path,
    execution: &GenerationRepairExecutionPlan,
    expected_bootstrap_digest: &Digest,
    expected_phase: RepairPublicationPhase,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    hooks: &RepairPublicationHooks,
) -> Result<RepairPublicationJournalState> {
    require_blake3(expected_bootstrap_digest, "publication bootstrap")?;
    let path = staging.join(publication_name(&execution.execution_digest)?);
    let (bootstrap, slot) = open_journal(&path, governor, context, config)?;
    bootstrap.validate_execution(execution)?;
    if bootstrap.document_digest()? != *expected_bootstrap_digest || slot.phase() != expected_phase
    {
        return Err(conflict(
            "repair publication journal differs from its expected phase",
        ));
    }
    let next = slot.successor(&bootstrap)?;
    publish_slot(&path, &next, &bootstrap, governor, context, hooks)?;
    Ok(RepairPublicationJournalState {
        bootstrap_digest: bootstrap.document_digest()?,
        sequence: next.sequence(),
        phase: next.phase(),
    })
}

pub(super) fn inspect_journal(
    staging: &Path,
    execution_digest: &Digest,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<RepairPublicationJournalInspection> {
    let path = staging.join(publication_name(execution_digest)?);
    let (bootstrap, slot) = open_journal(&path, governor, context, config)?;
    if bootstrap.execution_digest() != execution_digest {
        return Err(conflict(
            "repair publication journal name differs from its execution",
        ));
    }
    Ok(RepairPublicationJournalInspection {
        execution_digest: execution_digest.clone(),
        phase: slot.phase(),
        observed_phase: slot.phase(),
        bootstrap,
        sequence: slot.sequence(),
        semantic_receipt_digest: slot.semantic_receipt_digest().clone(),
        slot_digest: slot.slot_digest().clone(),
    })
}

pub(super) fn validate_journal_filesystem_facts(
    store: &LocalGenerationStore,
    inspection: &RepairPublicationJournalInspection,
) -> Result<RepairPublicationPhase> {
    validate_journal_filesystem_facts_with_ancestry(store, inspection, None)
}

pub(super) fn validate_journal_filesystem_facts_with_ancestry(
    store: &LocalGenerationStore,
    inspection: &RepairPublicationJournalInspection,
    current_ancestry: Option<&std::collections::BTreeSet<String>>,
) -> Result<RepairPublicationPhase> {
    let candidate = store
        .staging
        .join(workspace_name(&inspection.execution_digest)?);
    let final_path = store
        .generations
        .join(&inspection.bootstrap.target_generation_name);
    let candidate_exists = io::path_exists(&candidate, &store.governor, store.context)?;
    let final_exists = io::path_exists(&final_path, &store.governor, store.context)?;
    let observed_phase = if candidate_exists {
        // A no-replace collision can leave both namespaces present until the
        // already-existing target has received its own full content and
        // semantic proof. The journal still describes the candidate phase;
        // merely observing the target must never advance that phase.
        if final_exists {
            validate_bound_manifest(store, &final_path, &inspection.bootstrap, true)?;
        }
        validate_bound_manifest(store, &candidate, &inspection.bootstrap, false)?;
        if io::path_exists(
            &candidate.join(super::repair_workspace::CONTROL_DIRECTORY),
            &store.governor,
            store.context,
        )? {
            io::require_real_directory(
                &candidate.join(super::repair_workspace::CONTROL_DIRECTORY),
                &store.governor,
                store.context,
            )?;
            RepairPublicationPhase::Sealed
        } else {
            validate_bound_manifest(store, &candidate, &inspection.bootstrap, true)?;
            RepairPublicationPhase::ControlRemoved
        }
    } else if !candidate_exists && final_exists {
        validate_bound_manifest(store, &final_path, &inspection.bootstrap, true)?;
        RepairPublicationPhase::GenerationMoved
    } else {
        return Err(conflict(
            "repair publication candidate/final facts are ambiguous",
        ));
    };

    let current_name =
        current_generation_name(&store.root, &store.governor, store.context, store.config)?
            .ok_or_else(|| conflict("repair publication CURRENT is absent"))?;
    let current = load_generation_manifest(
        &store.generations,
        &current_name,
        &store.governor,
        store.context,
        store.config,
    )?;
    let current_is_basis =
        current.manifest.generation_digest == inspection.bootstrap.basis_generation_digest;
    let current_is_source = current_name == inspection.bootstrap.target_generation_name
        && current.manifest.generation_digest == inspection.bootstrap.source_generation_digest;
    let observed_phase = match observed_phase {
        RepairPublicationPhase::Sealed | RepairPublicationPhase::ControlRemoved => {
            if !current_is_basis {
                return Err(conflict(
                    "repair publication pre-move CURRENT differs from its basis",
                ));
            }
            observed_phase
        }
        RepairPublicationPhase::GenerationMoved if current_is_source => {
            RepairPublicationPhase::CurrentVisible
        }
        RepairPublicationPhase::GenerationMoved
            if inspection.phase == RepairPublicationPhase::CurrentVisible
                && current_ancestry.is_some_and(|ancestry| {
                    ancestry.contains(&inspection.bootstrap.source_generation_digest.value)
                }) =>
        {
            RepairPublicationPhase::CurrentVisible
        }
        RepairPublicationPhase::GenerationMoved
            if inspection.phase == RepairPublicationPhase::CurrentVisible
                && current_ancestry.is_none()
                && current_descends_from(
                    store,
                    &current.manifest,
                    &inspection.bootstrap.source_generation_digest,
                )? =>
        {
            RepairPublicationPhase::CurrentVisible
        }
        RepairPublicationPhase::GenerationMoved if current_is_basis => {
            RepairPublicationPhase::GenerationMoved
        }
        RepairPublicationPhase::GenerationMoved => {
            return Err(conflict(
                "repair publication moved CURRENT is neither basis nor source",
            ));
        }
        RepairPublicationPhase::Prepared | RepairPublicationPhase::CurrentVisible => {
            unreachable!("observed publication facts have only three physical shapes")
        }
    };
    if inspection.phase != observed_phase
        && inspection.phase.successor() != Some(observed_phase)
        && !(inspection.phase == RepairPublicationPhase::Prepared
            && observed_phase == RepairPublicationPhase::Sealed)
    {
        return Err(conflict(
            "repair publication facts are not the journal phase or its successor",
        ));
    }
    Ok(observed_phase)
}

pub(super) fn authenticated_current_ancestry(
    store: &LocalGenerationStore,
) -> Result<std::collections::BTreeSet<String>> {
    let current_name =
        current_generation_name(&store.root, &store.governor, store.context, store.config)?
            .ok_or_else(|| conflict("repair publication CURRENT is absent"))?;
    let current = load_generation_manifest(
        &store.generations,
        &current_name,
        &store.governor,
        store.context,
        store.config,
    )?;
    current_ancestry(store, &current.manifest)
}

fn current_descends_from(
    store: &LocalGenerationStore,
    current: &ReplicaGenerationManifest,
    ancestor: &Digest,
) -> Result<bool> {
    Ok(current_ancestry(store, current)?.contains(&ancestor.value))
}

fn current_ancestry(
    store: &LocalGenerationStore,
    current: &ReplicaGenerationManifest,
) -> Result<std::collections::BTreeSet<String>> {
    let entries = super::validated_generation_entries(
        &store.generations,
        &store.governor,
        store.context,
        store.config,
    )?;
    let mut manifests = std::collections::BTreeMap::new();
    for (name, _, _) in entries {
        let installed = load_generation_manifest(
            &store.generations,
            &name,
            &store.governor,
            store.context,
            store.config,
        )?;
        let key = installed.manifest.generation_digest.value.clone();
        if manifests.insert(key, installed.manifest).is_some() {
            return Err(conflict(
                "repair publication generation chain contains duplicate digests",
            ));
        }
    }
    let mut cursor = current;
    let mut seen = std::collections::BTreeSet::new();
    loop {
        if !seen.insert(cursor.generation_digest.value.clone()) {
            return Err(conflict(
                "repair publication generation chain contains a cycle",
            ));
        }
        let Some(parent) = cursor.parent_generation_digest.as_ref() else {
            return Ok(seen);
        };
        cursor = manifests.get(&parent.value).ok_or_else(|| {
            conflict("repair publication generation chain is missing an ancestor")
        })?;
    }
}

pub(super) fn advance_inspected_journal(
    staging: &Path,
    inspection: &RepairPublicationJournalInspection,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    hooks: &RepairPublicationHooks,
) -> Result<RepairPublicationJournalInspection> {
    let path = staging.join(publication_name(&inspection.execution_digest)?);
    let (bootstrap, slot) = open_journal(&path, governor, context, config)?;
    if bootstrap != inspection.bootstrap
        || slot.phase() != inspection.phase
        || slot.sequence() != inspection.sequence
    {
        return Err(conflict(
            "repair publication journal changed during recovery",
        ));
    }
    let next = slot.successor(&bootstrap)?;
    publish_slot(&path, &next, &bootstrap, governor, context, hooks)?;
    Ok(RepairPublicationJournalInspection {
        execution_digest: inspection.execution_digest.clone(),
        phase: next.phase(),
        observed_phase: inspection.observed_phase,
        bootstrap,
        sequence: next.sequence(),
        semantic_receipt_digest: next.semantic_receipt_digest().clone(),
        slot_digest: next.slot_digest().clone(),
    })
}

pub(super) fn journal_path(staging: &Path, execution_digest: &Digest) -> Result<PathBuf> {
    Ok(staging.join(publication_name(execution_digest)?))
}

fn validate_bound_manifest(
    store: &LocalGenerationStore,
    root: &Path,
    bootstrap: &RepairPublicationBootstrap,
    require_generation_namespace: bool,
) -> Result<ReplicaGenerationManifest> {
    let bytes = io::read_bounded(
        &root.join(GENERATION_FILE),
        bootstrap.manifest_document_bytes,
        "repair publication generation manifest",
        &store.governor,
        store.context,
    )?;
    if bytes.len() as u64 != bootstrap.manifest_document_bytes
        || Digest::blake3(&bytes) != bootstrap.manifest_document_digest
    {
        return Err(invalid(
            "repair publication manifest document differs from its bootstrap",
        ));
    }
    let manifest: ReplicaGenerationManifest = serde_json::from_slice(&bytes)
        .map_err(|value| invalid(format!("repair publication manifest is invalid: {value}")))?;
    manifest.validate().map_err(map_invalid)?;
    if manifest.generation_digest != bootstrap.source_generation_digest
        || manifest.receiver_state_digest != bootstrap.source_receiver_state_digest
        || manifest.generation_name()? != bootstrap.target_generation_name
        || bounded_json::serialize(&manifest, bootstrap.resources.maximum_manifest_bytes).map_err(
            |value| {
                invalid(format!(
                    "repair publication manifest canonical encoding failed: {value}"
                ))
            },
        )? != bytes
    {
        return Err(invalid(
            "repair publication manifest identity differs from its bootstrap",
        ));
    }
    if require_generation_namespace {
        inventory::verify_namespace(
            root,
            &manifest,
            &store.governor,
            store.context,
            store.config,
        )?;
    }
    Ok(manifest)
}

pub(super) fn source_manifest_for_inspection(
    store: &LocalGenerationStore,
    inspection: &RepairPublicationJournalInspection,
) -> Result<ReplicaGenerationManifest> {
    let root = inspection.source_root(store)?;
    validate_bound_manifest(store, &root, &inspection.bootstrap, true)
}

fn initialize_or_open(
    staging: &Path,
    bootstrap: &RepairPublicationBootstrap,
    semantic_receipt_digest: Digest,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    hooks: &RepairPublicationHooks,
) -> Result<(PathBuf, RepairPublicationSlot)> {
    io::require_real_directory(staging, governor, context)?;
    let final_path = staging.join(publication_name(bootstrap.execution_digest())?);
    if io::path_exists(&final_path, governor, context)? {
        let (actual, slot) = open_journal(&final_path, governor, context, config)?;
        if &actual != bootstrap {
            return Err(conflict(
                "existing repair publication journal differs from this execution",
            ));
        }
        return Ok((final_path, slot));
    }

    let initial_path = staging.join(format!(
        "{REPAIR_PUBLICATION_INITIAL_PREFIX}{}",
        uuid::Uuid::now_v7()
    ));
    io::create_directory(&initial_path, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::InitialDirectoryCreated)?;
    let mut pending = PendingJournal::new(initial_path.clone());
    let bootstrap_bytes = bootstrap.encode()?;
    let mut bootstrap_file = io::create_new_file(
        &initial_path.join(REPAIR_PUBLICATION_BOOTSTRAP_FILE),
        governor,
        context,
    )?;
    hooks.hit(RepairPublicationFaultPoint::BootstrapCreated)?;
    io::write_bytes(&mut bootstrap_file, &bootstrap_bytes, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::BootstrapWritten)?;
    io::sync_file(&bootstrap_file, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::BootstrapSynced)?;
    drop(bootstrap_file);

    let slot = RepairPublicationSlot::initial(bootstrap, semantic_receipt_digest)?;
    let slot_bytes = slot.encode(bootstrap)?;
    let mut slot_file = io::create_new_file(
        &initial_path.join(REPAIR_PUBLICATION_SLOT_FILES[0]),
        governor,
        context,
    )?;
    hooks.hit(RepairPublicationFaultPoint::InitialSlotCreated)?;
    io::write_bytes(&mut slot_file, &slot_bytes, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::InitialSlotWritten)?;
    io::sync_file(&slot_file, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::InitialSlotSynced)?;
    drop(slot_file);
    io::sync_directory(&initial_path, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::InitialDirectorySynced)?;
    if io::rename_no_replace(&initial_path, &final_path, governor, context)? {
        pending.installed = true;
        hooks.hit(RepairPublicationFaultPoint::JournalRenamed)?;
        io::sync_directory(staging, governor, context)?;
        hooks.hit(RepairPublicationFaultPoint::StagingDirectorySynced)?;
        return Ok((final_path, slot));
    }

    io::remove_directory_all(&initial_path, governor, context)?;
    pending.installed = true;
    io::sync_directory(staging, governor, context)?;
    let (actual, selected) = open_journal(&final_path, governor, context, config)?;
    if &actual != bootstrap {
        return Err(conflict(
            "concurrent repair publication journal differs from this execution",
        ));
    }
    Ok((final_path, selected))
}

fn open_journal(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<(RepairPublicationBootstrap, RepairPublicationSlot)> {
    validate_journal_inventory(path, governor, context, config, false)?;
    let bootstrap_bytes = io::read_exact_file::<REPAIR_PUBLICATION_BOOTSTRAP_BYTES>(
        &path.join(REPAIR_PUBLICATION_BOOTSTRAP_FILE),
        "repair publication bootstrap",
        governor,
        context,
    )?;
    let bootstrap = RepairPublicationBootstrap::decode(&bootstrap_bytes)?;
    let mut slot_bytes = [None, None];
    let mut owned = [None, None];
    for (index, name) in REPAIR_PUBLICATION_SLOT_FILES.iter().enumerate() {
        let slot_path = path.join(name);
        if io::path_exists(&slot_path, governor, context)? {
            owned[index] = Some(io::read_bounded(
                &slot_path,
                bootstrap.maximum_slot_bytes(),
                "repair publication slot",
                governor,
                context,
            )?);
        }
    }
    for index in 0..2 {
        slot_bytes[index] = owned[index].as_deref();
    }
    let selected = select_publication_slot(slot_bytes, &bootstrap)?;
    let selected_path =
        path.join(REPAIR_PUBLICATION_SLOT_FILES[slot_for_sequence(selected.sequence())]);
    let selected_file = io::open_regular(&selected_path, governor, context)?;
    io::sync_file(&selected_file, governor, context)?;
    drop(selected_file);
    io::sync_directory(path, governor, context)?;
    Ok((bootstrap, selected))
}

pub(super) fn persisted_journal_allocation(
    staging: &Path,
    execution: &GenerationRepairExecutionPlan,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<u64> {
    let path = staging.join(publication_name(&execution.execution_digest)?);
    if !io::path_exists(&path, governor, context)? {
        return Ok(0);
    }
    let (bootstrap, _) = open_journal(&path, governor, context, config)?;
    bootstrap.validate_execution(execution)?;
    let unit = execution.environment.allocation_unit_bytes;
    let mut allocation = unit;
    let bootstrap_length = io::regular_file_length(
        &path.join(REPAIR_PUBLICATION_BOOTSTRAP_FILE),
        governor,
        context,
    )?;
    if bootstrap_length != REPAIR_PUBLICATION_BOOTSTRAP_BYTES as u64 {
        return Err(invalid(
            "repair publication bootstrap allocation length differs",
        ));
    }
    allocation = add_allocation(allocation, bootstrap_length, unit)?;
    for name in REPAIR_PUBLICATION_SLOT_FILES {
        let slot_path = path.join(name);
        if !io::path_exists(&slot_path, governor, context)? {
            continue;
        }
        let length = io::regular_file_length(&slot_path, governor, context)?;
        if length > bootstrap.maximum_slot_bytes() {
            return Err(invalid(
                "repair publication slot allocation exceeds its bound",
            ));
        }
        allocation = add_allocation(allocation, length, unit)?;
    }
    let maximum = round_up_allocation(REPAIR_PUBLICATION_BOOTSTRAP_BYTES as u64, unit)?
        .checked_add(
            round_up_allocation(execution.environment.maximum_control_bytes, unit)?
                .checked_mul(2)
                .ok_or_else(|| limit("repair publication maximum slot allocation overflows"))?,
        )
        .and_then(|value| value.checked_add(unit))
        .ok_or_else(|| limit("repair publication maximum allocation overflows"))?;
    if allocation > maximum || allocation > execution.publication_allocation_bytes {
        return Err(invalid(
            "repair publication persisted allocation exceeds its plan",
        ));
    }
    Ok(allocation)
}

fn add_allocation(total: u64, bytes: u64, unit: u64) -> Result<u64> {
    total
        .checked_add(round_up_allocation(bytes, unit)?)
        .ok_or_else(|| limit("repair publication persisted allocation overflows"))
}

fn round_up_allocation(bytes: u64, unit: u64) -> Result<u64> {
    crate::capacity::round_up(bytes, unit).map_err(|value| {
        limit(format!(
            "repair publication allocation rounding failed: {value}"
        ))
    })
}

fn publish_slot(
    path: &Path,
    slot: &RepairPublicationSlot,
    bootstrap: &RepairPublicationBootstrap,
    governor: &DeviceIoGovernor,
    context: IoContext,
    hooks: &RepairPublicationHooks,
) -> Result<()> {
    let slot_path = path.join(REPAIR_PUBLICATION_SLOT_FILES[slot_for_sequence(slot.sequence())]);
    if io::path_exists(&slot_path, governor, context)? {
        io::remove_file(&slot_path, governor, context)?;
        hooks.hit(RepairPublicationFaultPoint::ObsoleteSlotRemoved)?;
        io::sync_directory(path, governor, context)?;
        hooks.hit(RepairPublicationFaultPoint::SlotRemovalDirectorySynced)?;
    }
    let bytes = slot.encode(bootstrap)?;
    let mut file = io::create_new_file(&slot_path, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::CandidateSlotCreated)?;
    io::write_bytes(&mut file, &bytes, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::CandidateSlotWritten)?;
    io::sync_file(&file, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::CandidateSlotSynced)?;
    drop(file);
    io::sync_directory(path, governor, context)?;
    hooks.hit(RepairPublicationFaultPoint::JournalDirectorySynced)
}

pub(super) enum PrivatePublicationNamespace {
    Initial,
    Durable,
}

pub(super) fn classify_private_namespace(
    name: &str,
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<Option<PrivatePublicationNamespace>> {
    if valid_initial_name(name) {
        validate_journal_inventory(path, governor, context, config, true)?;
        return Ok(Some(PrivatePublicationNamespace::Initial));
    }
    if valid_publication_name(name) {
        let (bootstrap, _) = open_journal(path, governor, context, config)?;
        if publication_name(bootstrap.execution_digest())? != name {
            return Err(invalid(
                "repair publication journal name differs from its bootstrap",
            ));
        }
        return Ok(Some(PrivatePublicationNamespace::Durable));
    }
    Ok(None)
}

fn validate_journal_inventory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    allow_partial: bool,
) -> Result<()> {
    io::require_real_directory(path, governor, context)?;
    let entries = read_directory(path, governor, context)?;
    if entries.len() > 3 || entries.len() > config.max_inventory_entries {
        return Err(limit(
            "repair publication journal inventory exceeds its bound",
        ));
    }
    let mut seen_bootstrap = false;
    let mut seen_slot = false;
    for (name, _, kind) in entries {
        if kind.is_symlink() || !kind.is_file() {
            return Err(invalid(
                "repair publication journal contains a special member",
            ));
        }
        match name.as_str() {
            REPAIR_PUBLICATION_BOOTSTRAP_FILE if !seen_bootstrap => seen_bootstrap = true,
            name if REPAIR_PUBLICATION_SLOT_FILES.contains(&name) => seen_slot = true,
            _ => {
                return Err(invalid(
                    "repair publication journal contains an unknown member",
                ));
            }
        }
    }
    if !allow_partial && (!seen_bootstrap || !seen_slot) {
        return Err(invalid(
            "repair publication journal is missing a required member",
        ));
    }
    Ok(())
}

fn publication_name(digest: &Digest) -> Result<String> {
    require_blake3(digest, "publication execution")?;
    Ok(format!("{REPAIR_PUBLICATION_PREFIX}{}", digest.value))
}

fn workspace_name(digest: &Digest) -> Result<String> {
    require_blake3(digest, "publication execution")?;
    Ok(format!("repair-{}", digest.value))
}

pub(super) fn execution_digest_from_workspace_name(name: &str) -> Option<Digest> {
    name.strip_prefix("repair-")
        .filter(|value| valid_lower_blake3_hex(value))
        .map(|value| Digest {
            algorithm: "blake3".to_owned(),
            value: value.to_owned(),
        })
}

fn valid_publication_name(name: &str) -> bool {
    name.strip_prefix(REPAIR_PUBLICATION_PREFIX)
        .is_some_and(valid_lower_blake3_hex)
}

fn valid_initial_name(name: &str) -> bool {
    name.strip_prefix(REPAIR_PUBLICATION_INITIAL_PREFIX)
        .is_some_and(|value| {
            uuid::Uuid::parse_str(value).is_ok_and(|parsed| parsed.to_string() == value)
        })
}

fn valid_lower_blake3_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

struct PendingJournal {
    path: PathBuf,
    installed: bool,
}

impl PendingJournal {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            installed: false,
        }
    }
}

impl Drop for PendingJournal {
    fn drop(&mut self) {
        if !self.installed {
            io::remove_private(&self.path);
        }
    }
}

fn slot_for_sequence(sequence: u64) -> usize {
    ((sequence - 1) & 1) as usize
}

fn require_blake3(digest: &Digest, label: &'static str) -> Result<()> {
    validate_digest(digest, label).map_err(map_invalid)?;
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || digest
            .value
            .as_bytes()
            .iter()
            .any(|byte| !byte.is_ascii_hexdigit() || byte.is_ascii_uppercase())
    {
        return Err(invalid(format!(
            "repair {label} digest is not canonical BLAKE3"
        )));
    }
    Ok(())
}

fn write_digest(
    target: &mut [u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES],
    offset: &mut usize,
    digest: &Digest,
) -> Result<()> {
    require_blake3(digest, "publication bootstrap")?;
    let mut decoded = [0_u8; 32];
    for (index, output) in decoded.iter_mut().enumerate() {
        let high = hex_nibble(digest.value.as_bytes()[index * 2])?;
        let low = hex_nibble(digest.value.as_bytes()[index * 2 + 1])?;
        *output = (high << 4) | low;
    }
    write_fixed(target, offset, &decoded)
}

fn read_digest(
    source: &[u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES],
    offset: &mut usize,
) -> Result<Digest> {
    Ok(Digest::from_blake3_bytes(read_fixed(source, offset)?))
}

fn hex_nibble(value: u8) -> Result<u8> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        _ => Err(invalid("repair publication digest hex is invalid")),
    }
}

fn write_u16(
    target: &mut [u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES],
    offset: &mut usize,
    value: u16,
) -> Result<()> {
    write_fixed(target, offset, &value.to_be_bytes())
}

fn write_u64(
    target: &mut [u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES],
    offset: &mut usize,
    value: u64,
) -> Result<()> {
    write_fixed(target, offset, &value.to_be_bytes())
}

fn write_fixed(
    target: &mut [u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES],
    offset: &mut usize,
    value: &[u8],
) -> Result<()> {
    let end = offset
        .checked_add(value.len())
        .ok_or_else(|| invalid("repair publication field offset overflows"))?;
    target
        .get_mut(*offset..end)
        .ok_or_else(|| invalid("repair publication field exceeds bootstrap"))?
        .copy_from_slice(value);
    *offset = end;
    Ok(())
}

fn read_u16(source: &[u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES], offset: &mut usize) -> Result<u16> {
    Ok(u16::from_be_bytes(read_fixed(source, offset)?))
}

fn read_u64(source: &[u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES], offset: &mut usize) -> Result<u64> {
    Ok(u64::from_be_bytes(read_fixed(source, offset)?))
}

fn read_fixed<const N: usize>(
    source: &[u8; REPAIR_PUBLICATION_BOOTSTRAP_BYTES],
    offset: &mut usize,
) -> Result<[u8; N]> {
    let end = offset
        .checked_add(N)
        .ok_or_else(|| invalid("repair publication field offset overflows"))?;
    let value = source
        .get(*offset..end)
        .ok_or_else(|| invalid("repair publication field is truncated"))?
        .try_into()
        .map_err(|_| invalid("repair publication field length is invalid"))?;
    *offset = end;
    Ok(value)
}

fn bootstrap_digest(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-publication-bootstrap-v1\0");
    hasher.update(bytes);
    *hasher.finalize().as_bytes()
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
    invalid(format!("repair publication input is invalid: {value}"))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_PUBLICATION_JOURNAL_INVALID", message)
}

fn conflict(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_PUBLICATION_JOURNAL_CONFLICT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_PUBLICATION_JOURNAL_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::{fs, path::Path};

    use cognivium_resource_governor::IoGovernorConfig;

    use super::*;
    use crate::{
        GenerationRepairExecutionLimits, generation_repair_tests, plan_generation_repair,
        plan_generation_repair_execution,
    };

    fn fixture() -> RepairPublicationBootstrap {
        let fixture = generation_repair_tests::fixture();
        let logical = plan_generation_repair(
            &fixture.basis,
            &fixture.source,
            fixture.differences,
            fixture.limits,
        )
        .unwrap();
        let runtime = generation_repair_tests::execution_runtime();
        let execution = plan_generation_repair_execution(
            &logical,
            &fixture.basis,
            &fixture.source,
            generation_repair_tests::execution_environment(),
            Some(&runtime),
            generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
        )
        .unwrap();
        RepairPublicationBootstrap::new(
            fixture.basis.generation_digest,
            &fixture.source,
            logical.plan_digest,
            &execution,
            Digest::blake3(b"complete-coverage"),
            Digest::blake3(b"canonical-manifest"),
            19,
        )
        .unwrap()
    }

    #[test]
    fn fixed_bootstrap_round_trips_and_rejects_every_region_tamper() {
        let expected = fixture();
        let bytes = expected.encode().unwrap();
        assert_eq!(
            RepairPublicationBootstrap::decode(&bytes).unwrap(),
            expected
        );
        for index in [0, 27, 32, 39, 87, 231, 367, 455, 607, 639] {
            let mut damaged = bytes;
            damaged[index] ^= 1;
            assert!(RepairPublicationBootstrap::decode(&damaged).is_err());
        }
    }

    #[test]
    fn bootstrap_and_slots_have_stable_wire_digests() {
        let bootstrap = fixture();
        let bootstrap_bytes = bootstrap.encode().unwrap();
        let first = RepairPublicationSlot::initial(&bootstrap, Digest::blake3(b"semantic-receipt"))
            .unwrap();
        let first_bytes = first.encode(&bootstrap).unwrap();
        assert_eq!(
            Digest::blake3(&bootstrap_bytes).value,
            "f2102414176eaf934de2cfcf20c4e1f25f3f84e6a672bae057e5a6ed137da81c"
        );
        assert_eq!(
            Digest::blake3(&first_bytes).value,
            "e3d981bf696a399cacad008ad00543c291c6c2a67edf9fe28117505fbff460c9"
        );
    }

    #[test]
    fn slot_successors_are_exact_and_selection_uses_only_adjacent_slots() {
        let bootstrap = fixture();
        let mut slots = Vec::new();
        let mut current =
            RepairPublicationSlot::initial(&bootstrap, Digest::blake3(b"semantic-receipt"))
                .unwrap();
        slots.push(current.clone());
        while current.phase() != RepairPublicationPhase::CurrentVisible {
            current = current.successor(&bootstrap).unwrap();
            slots.push(current.clone());
        }
        assert_eq!(slots.len(), 5);
        assert!(current.successor(&bootstrap).is_err());
        for pair in slots.windows(2) {
            let older = pair[0].encode(&bootstrap).unwrap();
            let newer = pair[1].encode(&bootstrap).unwrap();
            let mut encoded = [None, None];
            encoded[slot_for_sequence(pair[0].sequence())] = Some(older.as_slice());
            encoded[slot_for_sequence(pair[1].sequence())] = Some(newer.as_slice());
            assert_eq!(
                select_publication_slot(encoded, &bootstrap).unwrap(),
                pair[1]
            );
        }
        let first = slots[0].encode(&bootstrap).unwrap();
        let fourth = slots[3].encode(&bootstrap).unwrap();
        let mut gap = [None, None];
        gap[slot_for_sequence(slots[0].sequence())] = Some(first.as_slice());
        gap[slot_for_sequence(slots[3].sequence())] = Some(fourth.as_slice());
        assert!(select_publication_slot(gap, &bootstrap).is_err());
    }

    #[test]
    fn slot_decode_rejects_noncanonical_unknown_and_identity_changes() {
        let bootstrap = fixture();
        let slot = RepairPublicationSlot::initial(&bootstrap, Digest::blake3(b"semantic-receipt"))
            .unwrap();
        let bytes = slot.encode(&bootstrap).unwrap();
        let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        value["unknown"] = serde_json::json!(true);
        assert!(
            RepairPublicationSlot::decode(&serde_json::to_vec(&value).unwrap(), &bootstrap)
                .is_err()
        );

        let mut damaged = bytes.clone();
        let index = damaged.iter().position(|byte| *byte == b'a').unwrap();
        damaged[index] = b'b';
        assert!(RepairPublicationSlot::decode(&damaged, &bootstrap).is_err());

        let other = RepairPublicationBootstrap {
            coverage_digest: Digest::blake3(b"other-coverage"),
            ..bootstrap.clone()
        };
        assert!(RepairPublicationSlot::decode(&bytes, &other).is_err());
    }

    #[test]
    fn selection_recovers_from_one_torn_inactive_slot_but_not_two() {
        let bootstrap = fixture();
        let slot = RepairPublicationSlot::initial(&bootstrap, Digest::blake3(b"semantic-receipt"))
            .unwrap();
        let valid = slot.encode(&bootstrap).unwrap();
        let torn = br#"{"format_version":1"#;
        assert_eq!(
            select_publication_slot([Some(valid.as_slice()), Some(torn)], &bootstrap).unwrap(),
            slot
        );
        assert!(select_publication_slot([Some(torn), Some(torn)], &bootstrap).is_err());

        let terminal = slot
            .successor(&bootstrap)
            .unwrap()
            .successor(&bootstrap)
            .unwrap()
            .successor(&bootstrap)
            .unwrap()
            .successor(&bootstrap)
            .unwrap()
            .encode(&bootstrap)
            .unwrap();
        let mut terminal_only = [None, None];
        terminal_only[0] = Some(terminal.as_slice());
        assert!(select_publication_slot(terminal_only, &bootstrap).is_err());
    }

    #[test]
    fn journal_directory_is_durable_idempotent_and_strictly_classified() {
        let temporary = persistent_test_directory();
        let staging = temporary.path().join("staging");
        fs::create_dir(&staging).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let context = IoContext::maintenance();
        let config = LocalReplicationConfig {
            capacity_emergency_reserve_bytes: 0,
            ..LocalReplicationConfig::default()
        };
        let hooks = RepairPublicationHooks::default();
        let bootstrap = fixture();
        let receipt = Digest::blake3(b"semantic-receipt");
        let (path, prepared) = initialize_or_open(
            &staging,
            &bootstrap,
            receipt.clone(),
            &governor,
            context,
            config,
            &hooks,
        )
        .unwrap();
        assert_eq!(prepared.phase(), RepairPublicationPhase::Prepared);
        let sealed = prepared.successor(&bootstrap).unwrap();
        publish_slot(&path, &sealed, &bootstrap, &governor, context, &hooks).unwrap();
        let (same_path, selected) = initialize_or_open(
            &staging,
            &bootstrap,
            Digest::blake3(b"fresh-restart-receipt"),
            &governor,
            context,
            config,
            &hooks,
        )
        .unwrap();
        assert_eq!(same_path, path);
        assert_eq!(selected, sealed);
        let name = path.file_name().unwrap().to_str().unwrap();
        assert!(matches!(
            classify_private_namespace(name, &path, &governor, context, config).unwrap(),
            Some(PrivatePublicationNamespace::Durable)
        ));

        let bootstrap_path = path.join(REPAIR_PUBLICATION_BOOTSTRAP_FILE);
        let mut damaged = fs::read(&bootstrap_path).unwrap();
        damaged[80] ^= 1;
        fs::write(&bootstrap_path, damaged).unwrap();
        fs::File::open(&bootstrap_path).unwrap().sync_all().unwrap();
        assert!(open_journal(&path, &governor, context, config).is_err());
    }

    fn persistent_test_directory() -> tempfile::TempDir {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
        tempfile::tempdir_in(&root)
            .or_else(|_| {
                fs::create_dir_all(&root)?;
                tempfile::tempdir_in(&root)
            })
            .unwrap()
    }
}
