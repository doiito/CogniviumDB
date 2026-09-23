use std::{collections::BTreeSet, path::PathBuf, time::Duration};

use cognivium_common::{
    Deadline, Digest, MemoryReservation, Result, SharedMemoryBudget, StableError,
};
use cognivium_integrity_tree::TreePageCacheConfig;
use cognivium_resource_governor::{
    DeviceCapacityPermit, filesystem_capacity, stream_io::metadata_result_operation,
};
use serde::{Deserialize, Serialize};

use crate::{
    GenerationIntegrityRuntime, GenerationRepairFileAction, GenerationRepairPlan,
    ReplicaGenerationManifest, bounded_json, capacity,
    generation_manifest::{validate_digest, validate_path},
};

use super::{
    InstalledGeneration, LocalGenerationStore, current_generation_name, load_generation_manifest,
    repair_contract::REPAIR_WORKSPACE_CONTRACT_BYTES,
    repair_semantic::GenerationRepairSemanticProfile,
    repair_source::GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
};

pub const GENERATION_REPAIR_EXECUTION_PLAN_VERSION: u16 = 7;

const FIXED_LEDGER_CHECKPOINTS: u64 = 5;
const FIXED_METADATA_OPERATIONS: u64 = 64;
const PUBLICATION_METADATA_OPERATIONS: u64 = 160;
const PUBLICATION_JOURNAL_SLOT_COUNT: u64 = 2;
const PUBLICATION_JOURNAL_WRITE_COUNT: u64 = 5;
const PUBLICATION_JOURNAL_READ_PASSES: u64 = 4;
const PUBLICATION_CURRENT_READ_PASSES: u64 = 4;
const PUBLICATION_AUDIT_READ_PASSES: u64 = 2;
const MAXIMUM_EXECUTION_DEADLINE_MILLIS: u64 = 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairExecutionLimits {
    pub transfer_buffer_bytes: usize,
    pub tree_page_bytes: usize,
    pub tree_cache_slots: usize,
    pub maximum_plan_bytes: u64,
    pub maximum_ledger_slot_bytes: u64,
    pub maximum_resident_bytes: usize,
    pub maximum_capacity_bytes: u64,
    pub maximum_device_read_bytes: u64,
    pub maximum_device_write_bytes: u64,
    pub maximum_device_total_bytes: u64,
    pub maximum_metadata_operations: u64,
    pub deadline_millis: u64,
}

impl Default for GenerationRepairExecutionLimits {
    fn default() -> Self {
        Self {
            transfer_buffer_bytes: 1024 * 1024,
            tree_page_bytes: 64 * 1024,
            tree_cache_slots: 2,
            maximum_plan_bytes: 64 * 1024 * 1024,
            maximum_ledger_slot_bytes: 1024 * 1024,
            maximum_resident_bytes: 256 * 1024 * 1024,
            maximum_capacity_bytes: 256 * 1024 * 1024 * 1024 * 1024,
            maximum_device_read_bytes: 512 * 1024 * 1024 * 1024 * 1024,
            maximum_device_write_bytes: 512 * 1024 * 1024 * 1024 * 1024,
            maximum_device_total_bytes: 1024 * 1024 * 1024 * 1024 * 1024,
            maximum_metadata_operations: 100_000_000,
            deadline_millis: 60 * 60 * 1_000,
        }
    }
}

impl GenerationRepairExecutionLimits {
    pub fn validate(self) -> Result<Self> {
        TreePageCacheConfig {
            page_bytes: self.tree_page_bytes,
            slots: self.tree_cache_slots,
        }
        .validate()
        .map_err(|value| invalid(format!("repair tree page cache is invalid: {value}")))?;
        if self.transfer_buffer_bytes == 0
            || self.maximum_plan_bytes == 0
            || self.maximum_ledger_slot_bytes == 0
            || self.maximum_resident_bytes == 0
            || self.maximum_capacity_bytes == 0
            || self.maximum_device_read_bytes == 0
            || self.maximum_device_write_bytes == 0
            || self.maximum_device_total_bytes == 0
            || self.maximum_metadata_operations == 0
            || self.deadline_millis == 0
            || self.deadline_millis > MAXIMUM_EXECUTION_DEADLINE_MILLIS
        {
            return Err(invalid("generation repair execution limits are invalid"));
        }
        Ok(self)
    }

    const fn page_cache(self) -> TreePageCacheConfig {
        TreePageCacheConfig {
            page_bytes: self.tree_page_bytes,
            slots: self.tree_cache_slots,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairExecutionEnvironment {
    pub allocation_unit_bytes: u64,
    pub maximum_manifest_bytes: u64,
    pub maximum_control_bytes: u64,
    pub maximum_io_request_bytes: u64,
}

impl GenerationRepairExecutionEnvironment {
    pub fn validate(self) -> Result<Self> {
        if self.allocation_unit_bytes == 0
            || self.maximum_manifest_bytes == 0
            || self.maximum_control_bytes == 0
            || self.maximum_io_request_bytes == 0
        {
            return Err(invalid(
                "generation repair execution environment is invalid",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairExecutionPlan {
    pub format_version: u16,
    pub logical_plan_digest: Digest,
    pub source_generation_digest: Digest,
    pub semantic_profile: GenerationRepairSemanticProfile,
    pub limits: GenerationRepairExecutionLimits,
    pub environment: GenerationRepairExecutionEnvironment,
    pub workspace_contract_bytes: u64,
    pub plan_document_bytes: u64,
    pub manifest_document_bytes: u64,
    pub directory_count: u64,
    pub ledger_checkpoint_count: u64,
    pub payload_allocation_bytes: u64,
    pub sidecar_allocation_bytes: u64,
    pub directory_allocation_bytes: u64,
    pub repair_control_allocation_bytes: u64,
    pub publication_allocation_bytes: u64,
    pub capacity_bytes: u64,
    pub resident_bytes: usize,
    pub basis_read_bytes: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub basis_sidecar_recovery_bytes: u64,
    pub patch_readback_bytes: u64,
    pub final_readback_bytes: u64,
    pub output_write_bytes: u64,
    pub device_read_bytes: u64,
    pub device_write_bytes: u64,
    pub device_total_bytes: u64,
    pub metadata_operation_upper_bound: u64,
    pub execution_digest: Digest,
}

impl GenerationRepairExecutionPlan {
    pub fn validate(&self) -> Result<()> {
        self.limits.validate()?;
        self.environment.validate()?;
        self.semantic_profile.validate().map_err(map_invalid)?;
        validate_digest(&self.logical_plan_digest, "repair logical plan").map_err(map_invalid)?;
        validate_digest(&self.source_generation_digest, "repair source generation")
            .map_err(map_invalid)?;
        validate_digest(&self.execution_digest, "repair execution plan").map_err(map_invalid)?;
        if self.format_version != GENERATION_REPAIR_EXECUTION_PLAN_VERSION
            || self.plan_document_bytes == 0
            || self.workspace_contract_bytes != REPAIR_WORKSPACE_CONTRACT_BYTES as u64
            || self.manifest_document_bytes == 0
            || self.directory_count == 0
            || self.ledger_checkpoint_count < FIXED_LEDGER_CHECKPOINTS
            || self.resident_bytes == 0
            || self.metadata_operation_upper_bound == 0
            || u64::try_from(self.limits.transfer_buffer_bytes).map_or(true, |bytes| {
                bytes > self.environment.maximum_io_request_bytes
            })
        {
            return Err(invalid("generation repair execution plan shape is invalid"));
        }
        let semantic_deadline_micros = self
            .limits
            .deadline_millis
            .checked_mul(1_000)
            .ok_or_else(|| limit("generation repair deadline conversion overflows"))?;
        if self.semantic_profile.limits.maximum_elapsed_micros > semantic_deadline_micros {
            return Err(invalid(
                "repair semantic deadline exceeds the execution deadline",
            ));
        }
        let unit = self.environment.allocation_unit_bytes;
        let expected_directory_allocation = self
            .directory_count
            .checked_mul(unit)
            .ok_or_else(|| limit("generation repair directory allocation overflows"))?;
        let expected_repair_control = checked_add(
            round_up(self.workspace_contract_bytes, unit)?,
            checked_add(
                round_up(self.plan_document_bytes, unit)?,
                round_up(self.limits.maximum_ledger_slot_bytes, unit)?
                    .checked_mul(2)
                    .ok_or_else(|| limit("generation repair ledger allocation overflows"))?,
                "generation repair plan and ledger allocation",
            )?,
            "generation repair control allocation",
        )?;
        let expected_publication =
            publication_allocation_bytes(self.manifest_document_bytes, self.environment)?;
        let publication_reads = publication_control_read_bytes(self.environment)?;
        let publication_writes = publication_control_write_bytes(self.environment)?;
        let expected_device_read = checked_sum(
            [
                self.basis_read_bytes,
                self.basis_sidecar_recovery_bytes,
                self.patch_readback_bytes,
                self.final_readback_bytes,
                self.final_readback_bytes,
                self.workspace_contract_bytes,
                self.plan_document_bytes,
                self.limits
                    .maximum_ledger_slot_bytes
                    .checked_mul(2)
                    .ok_or_else(|| limit("generation repair ledger read bound overflows"))?,
                self.manifest_document_bytes,
                self.manifest_document_bytes
                    .checked_mul(7)
                    .ok_or_else(|| limit("repair manifest read bound overflows"))?,
                publication_reads,
                self.semantic_profile.limits.maximum_backend_read_bytes,
            ],
            "generation repair device reads",
        )?;
        let expected_device_write = checked_sum(
            [
                self.output_write_bytes,
                self.patch_readback_bytes,
                self.workspace_contract_bytes,
                self.plan_document_bytes,
                self.ledger_checkpoint_count
                    .checked_mul(self.limits.maximum_ledger_slot_bytes)
                    .ok_or_else(|| limit("generation repair ledger write bound overflows"))?,
                self.manifest_document_bytes,
                publication_writes,
            ],
            "generation repair device writes",
        )?;
        let allocation = checked_sum(
            [
                self.payload_allocation_bytes,
                self.sidecar_allocation_bytes,
                self.directory_allocation_bytes,
                self.repair_control_allocation_bytes,
                self.publication_allocation_bytes,
            ],
            "generation repair capacity",
        )?;
        let device_total = checked_add(
            self.device_read_bytes,
            self.device_write_bytes,
            "generation repair device total",
        )?;
        let transfer_with_header = self.limits.transfer_buffer_bytes.saturating_add(
            usize::try_from(GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).unwrap_or(usize::MAX),
        );
        let minimum_temporary = [
            transfer_with_header,
            usize::try_from(self.limits.maximum_ledger_slot_bytes).unwrap_or(usize::MAX),
            usize::try_from(GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).unwrap_or(usize::MAX),
            REPAIR_WORKSPACE_CONTRACT_BYTES,
            usize::try_from(self.plan_document_bytes).unwrap_or(usize::MAX),
            usize::try_from(self.manifest_document_bytes).unwrap_or(usize::MAX),
            usize::try_from(self.environment.maximum_control_bytes).unwrap_or(usize::MAX),
            usize::try_from(self.semantic_profile.limits.maximum_resident_bytes)
                .unwrap_or(usize::MAX),
        ]
        .into_iter()
        .max()
        .unwrap_or(0);
        let minimum_resident = self
            .plan_document_bytes
            .checked_add(self.manifest_document_bytes)
            .and_then(|bytes| bytes.checked_add(minimum_temporary as u64))
            .and_then(|bytes| usize::try_from(bytes).ok())
            .unwrap_or(usize::MAX);
        if expected_directory_allocation != self.directory_allocation_bytes
            || expected_repair_control != self.repair_control_allocation_bytes
            || expected_publication != self.publication_allocation_bytes
            || expected_device_read != self.device_read_bytes
            || expected_device_write != self.device_write_bytes
            || allocation != self.capacity_bytes
            || device_total != self.device_total_bytes
            || self.resident_bytes < minimum_resident
            || self.output_write_bytes != self.final_readback_bytes
        {
            return Err(invalid(
                "generation repair execution aggregate is inconsistent",
            ));
        }
        enforce_limits(self)?;
        if self.execution_digest != self.canonical_digest() {
            return Err(invalid("generation repair execution digest differs"));
        }
        Ok(())
    }

    pub fn validate_against(
        &self,
        logical: &GenerationRepairPlan,
        basis: &ReplicaGenerationManifest,
        source: &ReplicaGenerationManifest,
        integrity_runtime: Option<&GenerationIntegrityRuntime>,
    ) -> Result<()> {
        self.validate()?;
        let expected = plan_generation_repair_execution(
            logical,
            basis,
            source,
            self.environment,
            integrity_runtime,
            self.semantic_profile.clone(),
            self.limits,
        )?;
        if &expected != self {
            return Err(conflict(
                "generation repair execution plan is bound to different inputs",
            ));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-repair-execution-plan-v7\0");
        hasher.update(&self.format_version.to_be_bytes());
        update_digest(&mut hasher, &self.logical_plan_digest);
        update_digest(&mut hasher, &self.source_generation_digest);
        update_digest(&mut hasher, &self.semantic_profile.profile_digest);
        update_limits(&mut hasher, self.limits);
        update_environment(&mut hasher, self.environment);
        for value in [
            self.workspace_contract_bytes,
            self.plan_document_bytes,
            self.manifest_document_bytes,
            self.directory_count,
            self.ledger_checkpoint_count,
            self.payload_allocation_bytes,
            self.sidecar_allocation_bytes,
            self.directory_allocation_bytes,
            self.repair_control_allocation_bytes,
            self.publication_allocation_bytes,
            self.capacity_bytes,
            self.resident_bytes as u64,
            self.basis_read_bytes,
            self.basis_sidecar_recovery_bytes,
            self.patch_readback_bytes,
            self.final_readback_bytes,
            self.output_write_bytes,
            self.device_read_bytes,
            self.device_write_bytes,
            self.device_total_bytes,
            self.metadata_operation_upper_bound,
        ] {
            hasher.update(&value.to_be_bytes());
        }
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

#[derive(Debug)]
pub struct GenerationRepairAdmission {
    pub(super) root: PathBuf,
    logical_plan: GenerationRepairPlan,
    source_manifest: ReplicaGenerationManifest,
    execution_plan: GenerationRepairExecutionPlan,
    deadline: Deadline,
    pub(super) semantic_memory: SharedMemoryBudget,
    capacity: DeviceCapacityPermit,
}

impl GenerationRepairAdmission {
    pub(super) fn recovered(
        root: PathBuf,
        logical_plan: GenerationRepairPlan,
        source_manifest: ReplicaGenerationManifest,
        execution_plan: GenerationRepairExecutionPlan,
        deadline: Deadline,
        memory: MemoryReservation,
        capacity: DeviceCapacityPermit,
    ) -> Result<Self> {
        execution_plan.validate()?;
        if memory.bytes() != execution_plan.resident_bytes
            || capacity.reserved_bytes() == 0
            || capacity.reserved_bytes() > execution_plan.capacity_bytes
        {
            return Err(invalid(
                "recovered generation repair resources differ from their plan",
            ));
        }
        deadline.check().map_err(|_| timeout())?;
        let semantic_memory = semantic_memory_scope(memory, &execution_plan)?;
        Ok(Self {
            root,
            logical_plan,
            source_manifest,
            execution_plan,
            deadline,
            semantic_memory,
            capacity,
        })
    }

    pub fn logical_plan(&self) -> &GenerationRepairPlan {
        &self.logical_plan
    }

    pub fn execution_plan(&self) -> &GenerationRepairExecutionPlan {
        &self.execution_plan
    }

    pub fn source_manifest(&self) -> &ReplicaGenerationManifest {
        &self.source_manifest
    }

    pub const fn deadline(&self) -> Deadline {
        self.deadline
    }

    pub const fn reserved_memory_bytes(&self) -> usize {
        self.execution_plan.resident_bytes
    }

    pub fn reserved_capacity_bytes(&self) -> u64 {
        self.capacity.reserved_bytes()
    }

    pub fn check_deadline(&self) -> Result<()> {
        self.deadline.check().map_err(|_| timeout())
    }
}

pub fn plan_generation_repair_execution(
    logical: &GenerationRepairPlan,
    basis: &ReplicaGenerationManifest,
    source: &ReplicaGenerationManifest,
    environment: GenerationRepairExecutionEnvironment,
    integrity_runtime: Option<&GenerationIntegrityRuntime>,
    semantic_profile: GenerationRepairSemanticProfile,
    limits: GenerationRepairExecutionLimits,
) -> Result<GenerationRepairExecutionPlan> {
    let limits = limits.validate()?;
    let environment = environment.validate()?;
    semantic_profile.validate().map_err(map_invalid)?;
    logical.validate_against(basis, source)?;
    let semantic_deadline_micros = limits
        .deadline_millis
        .checked_mul(1_000)
        .ok_or_else(|| limit("generation repair deadline conversion overflows"))?;
    if semantic_profile.limits.maximum_elapsed_micros > semantic_deadline_micros {
        return Err(limit(
            "repair semantic deadline exceeds the execution deadline",
        ));
    }
    if u64::try_from(limits.transfer_buffer_bytes)
        .map_or(true, |bytes| bytes > environment.maximum_io_request_bytes)
    {
        return Err(limit(
            "generation repair transfer buffer exceeds the device request limit",
        ));
    }

    let plan_document =
        bounded_json::serialize(logical, limits.maximum_plan_bytes).map_err(|value| {
            limit(format!(
                "generation repair plan document exceeds its bound: {value}"
            ))
        })?;
    let manifest_document = bounded_json::serialize(source, environment.maximum_manifest_bytes)
        .map_err(|value| {
            limit(format!(
                "generation repair source manifest exceeds its bound: {value}"
            ))
        })?;
    let plan_document_bytes = plan_document.len() as u64;
    let manifest_document_bytes = manifest_document.len() as u64;
    let output_bytes = source
        .total_bytes
        .checked_add(source.integrity_total_bytes)
        .ok_or_else(|| limit("generation repair output bytes overflow"))?;
    if output_bytes != logical.output_bytes {
        return Err(conflict(
            "generation repair source output differs from its logical plan",
        ));
    }

    let unit = environment.allocation_unit_bytes;
    let payload_allocation_bytes = rounded_sum(source.files.iter().map(|file| file.bytes), unit)?;
    let sidecar_allocation_bytes = rounded_sum(
        source
            .files
            .iter()
            .filter_map(|file| file.merkle.as_ref().map(|tree| tree.sidecar_bytes)),
        unit,
    )?;
    let directory_count = generation_directory_count(source)?;
    let directory_allocation_bytes = directory_count
        .checked_mul(unit)
        .ok_or_else(|| limit("generation repair directory allocation overflows"))?;
    let repair_control_allocation_bytes = checked_add(
        round_up(REPAIR_WORKSPACE_CONTRACT_BYTES as u64, unit)?,
        checked_add(
            round_up(plan_document_bytes, unit)?,
            round_up(limits.maximum_ledger_slot_bytes, unit)?
                .checked_mul(2)
                .ok_or_else(|| limit("generation repair ledger allocation overflows"))?,
            "generation repair plan and ledger allocation",
        )?,
        "generation repair control allocation",
    )?;
    let publication_allocation_bytes =
        publication_allocation_bytes(manifest_document_bytes, environment)?;
    let capacity_bytes = checked_sum(
        [
            payload_allocation_bytes,
            sidecar_allocation_bytes,
            directory_allocation_bytes,
            repair_control_allocation_bytes,
            publication_allocation_bytes,
        ],
        "generation repair capacity",
    )?;

    let patch_readback_bytes = logical.files.iter().try_fold(0_u64, |total, file| {
        let bytes = match &file.action {
            GenerationRepairFileAction::PatchMerkleRanges {
                payload_transfer_bytes,
                ..
            } => *payload_transfer_bytes,
            GenerationRepairFileAction::ReuseWhole | GenerationRepairFileAction::ReplaceWhole => 0,
        };
        checked_add(total, bytes, "generation repair patch readback")
    })?;
    let basis_sidecar_recovery_bytes = logical.files.iter().try_fold(0_u64, |total, file| {
        let bytes = match &file.action {
            GenerationRepairFileAction::PatchMerkleRanges { .. } => {
                file.basis
                    .as_ref()
                    .and_then(|identity| identity.merkle.as_ref())
                    .ok_or_else(|| conflict("generation repair patch basis sidecar is absent"))?
                    .sidecar_bytes
            }
            GenerationRepairFileAction::ReuseWhole | GenerationRepairFileAction::ReplaceWhole => 0,
        };
        checked_add(total, bytes, "generation repair basis sidecar recovery")
    })?;
    let final_readback_bytes = output_bytes;
    let control_read_bytes = checked_sum(
        [
            REPAIR_WORKSPACE_CONTRACT_BYTES as u64,
            plan_document_bytes,
            limits
                .maximum_ledger_slot_bytes
                .checked_mul(2)
                .ok_or_else(|| limit("generation repair ledger read bound overflows"))?,
            manifest_document_bytes
                .checked_mul(7)
                .ok_or_else(|| limit("repair manifest read bound overflows"))?,
            publication_control_read_bytes(environment)?,
        ],
        "generation repair control reads",
    )?;
    let device_read_bytes = checked_sum(
        [
            logical.basis_copy_bytes,
            basis_sidecar_recovery_bytes,
            patch_readback_bytes,
            final_readback_bytes,
            final_readback_bytes,
            control_read_bytes,
            manifest_document_bytes,
            semantic_profile.limits.maximum_backend_read_bytes,
        ],
        "generation repair device reads",
    )?;
    let ledger_checkpoint_count = logical
        .file_count
        .checked_add(logical.range_count)
        .and_then(|value| value.checked_add(FIXED_LEDGER_CHECKPOINTS))
        .ok_or_else(|| limit("generation repair ledger checkpoint count overflows"))?;
    let ledger_write_bytes = ledger_checkpoint_count
        .checked_mul(limits.maximum_ledger_slot_bytes)
        .ok_or_else(|| limit("generation repair ledger write bound overflows"))?;
    let device_write_bytes = checked_sum(
        [
            output_bytes,
            patch_readback_bytes,
            REPAIR_WORKSPACE_CONTRACT_BYTES as u64,
            plan_document_bytes,
            ledger_write_bytes,
            manifest_document_bytes,
            publication_control_write_bytes(environment)?,
        ],
        "generation repair device writes",
    )?;
    let device_total_bytes = checked_add(
        device_read_bytes,
        device_write_bytes,
        "generation repair device total",
    )?;

    let maximum_tree_reader_bytes = maximum_tree_reader_bytes(source, integrity_runtime, limits)?;
    let merkle_transfer_peak = maximum_tree_reader_bytes
        .checked_add(limits.transfer_buffer_bytes)
        .and_then(|bytes| {
            bytes.checked_add(
                usize::try_from(GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).unwrap_or(usize::MAX),
            )
        })
        .ok_or_else(|| limit("generation repair Merkle transfer memory overflows"))?;
    let temporary_resident_bytes = [
        merkle_transfer_peak,
        maximum_tree_reader_bytes,
        usize::try_from(limits.maximum_ledger_slot_bytes).unwrap_or(usize::MAX),
        usize::try_from(GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).unwrap_or(usize::MAX),
        REPAIR_WORKSPACE_CONTRACT_BYTES,
        plan_document.len(),
        manifest_document.len(),
        usize::try_from(environment.maximum_control_bytes).unwrap_or(usize::MAX),
        usize::try_from(semantic_profile.limits.maximum_resident_bytes)
            .map_err(|_| limit("repair semantic resident bytes exceed address space"))?,
    ]
    .into_iter()
    .max()
    .unwrap_or(0);
    let resident_bytes = plan_document
        .len()
        .checked_add(manifest_document.len())
        .and_then(|bytes| bytes.checked_add(temporary_resident_bytes))
        .ok_or_else(|| limit("generation repair resident bytes overflow"))?;

    let integrity_files = source.integrity_file_count;
    let metadata_operation_upper_bound = logical
        .file_count
        .checked_mul(24)
        .and_then(|value| value.checked_add(integrity_files.checked_mul(24)?))
        .and_then(|value| value.checked_add(directory_count.checked_mul(16)?))
        .and_then(|value| value.checked_add(ledger_checkpoint_count.checked_mul(6)?))
        .and_then(|value| value.checked_add(semantic_profile.limits.maximum_metadata_operations))
        .and_then(|value| value.checked_add(FIXED_METADATA_OPERATIONS))
        .and_then(|value| value.checked_add(PUBLICATION_METADATA_OPERATIONS))
        .ok_or_else(|| limit("generation repair metadata operation bound overflows"))?;

    let mut plan = GenerationRepairExecutionPlan {
        format_version: GENERATION_REPAIR_EXECUTION_PLAN_VERSION,
        logical_plan_digest: logical.plan_digest.clone(),
        source_generation_digest: source.generation_digest.clone(),
        semantic_profile,
        limits,
        environment,
        workspace_contract_bytes: REPAIR_WORKSPACE_CONTRACT_BYTES as u64,
        plan_document_bytes,
        manifest_document_bytes,
        directory_count,
        ledger_checkpoint_count,
        payload_allocation_bytes,
        sidecar_allocation_bytes,
        directory_allocation_bytes,
        repair_control_allocation_bytes,
        publication_allocation_bytes,
        capacity_bytes,
        resident_bytes,
        basis_read_bytes: logical.basis_copy_bytes,
        basis_sidecar_recovery_bytes,
        patch_readback_bytes,
        final_readback_bytes,
        output_write_bytes: output_bytes,
        device_read_bytes,
        device_write_bytes,
        device_total_bytes,
        metadata_operation_upper_bound,
        execution_digest: Digest::blake3(&[]),
    };
    enforce_limits(&plan)?;
    plan.execution_digest = plan.canonical_digest();
    plan.validate()?;
    Ok(plan)
}

impl LocalGenerationStore {
    /// Reconstructs the deterministic execution contract without reserving
    /// memory or capacity. This is only an identity preview; callers must
    /// still admit a new workspace or resume its authenticated bootstrap.
    pub fn preview_generation_repair_execution(
        &self,
        basis: &InstalledGeneration,
        source: &ReplicaGenerationManifest,
        logical_plan: &GenerationRepairPlan,
        semantic_profile: GenerationRepairSemanticProfile,
        limits: GenerationRepairExecutionLimits,
    ) -> Result<GenerationRepairExecutionPlan> {
        self.require_healthy()?;
        self.require_repair_basis(basis)?;
        logical_plan.validate_against(&basis.manifest, source)?;
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.root)
        })?;
        let environment = GenerationRepairExecutionEnvironment {
            allocation_unit_bytes: filesystem.allocation_unit_bytes,
            maximum_manifest_bytes: self.config.max_manifest_bytes,
            maximum_control_bytes: self.config.max_control_bytes,
            maximum_io_request_bytes: self.governor.config().max_request_bytes,
        };
        plan_generation_repair_execution(
            logical_plan,
            &basis.manifest,
            source,
            environment,
            self.integrity_runtime.as_ref(),
            semantic_profile,
            limits,
        )
    }

    pub fn admit_generation_repair(
        &self,
        basis: &InstalledGeneration,
        source: ReplicaGenerationManifest,
        logical_plan: GenerationRepairPlan,
        semantic_profile: GenerationRepairSemanticProfile,
        limits: GenerationRepairExecutionLimits,
        memory: &SharedMemoryBudget,
    ) -> Result<GenerationRepairAdmission> {
        let execution_plan = self.preview_generation_repair_execution(
            basis,
            &source,
            &logical_plan,
            semantic_profile,
            limits,
        )?;
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.root)
        })?;
        let deadline = Deadline::after(Duration::from_millis(limits.deadline_millis));
        deadline.check().map_err(|_| timeout())?;
        let memory = memory.reserve(execution_plan.resident_bytes)?;
        deadline.check().map_err(|_| timeout())?;
        let capacity = self.governor.reserve_capacity(
            filesystem.available_bytes,
            execution_plan.capacity_bytes,
            self.config.capacity_emergency_reserve_bytes,
        )?;
        deadline.check().map_err(|_| timeout())?;
        let semantic_memory = semantic_memory_scope(memory, &execution_plan)?;
        Ok(GenerationRepairAdmission {
            root: self.root.clone(),
            logical_plan,
            source_manifest: source,
            execution_plan,
            deadline,
            semantic_memory,
            capacity,
        })
    }

    fn require_repair_basis(&self, basis: &InstalledGeneration) -> Result<()> {
        let expected_name = basis.manifest.generation_name()?;
        if basis.path != self.generations.join(&expected_name)
            || current_generation_name(&self.root, &self.governor, self.context, self.config)?
                .as_deref()
                != Some(expected_name.as_str())
        {
            return Err(conflict(
                "generation repair basis is not the current generation",
            ));
        }
        let persisted = load_generation_manifest(
            &self.generations,
            &expected_name,
            &self.governor,
            self.context,
            self.config,
        )?;
        if persisted != *basis {
            return Err(conflict(
                "generation repair basis differs from its persisted manifest",
            ));
        }
        Ok(())
    }
}

fn semantic_memory_scope(
    memory: MemoryReservation,
    execution_plan: &GenerationRepairExecutionPlan,
) -> Result<SharedMemoryBudget> {
    let limit = usize::try_from(
        execution_plan
            .semantic_profile
            .limits
            .maximum_resident_bytes,
    )
    .map_err(|_| limit("repair semantic resident bytes exceed address space"))?;
    if limit > memory.bytes() {
        return Err(invalid(
            "repair semantic resident limit exceeds its prepaid admission",
        ));
    }
    Ok(memory.into_prepaid_budget().child(limit))
}

fn maximum_tree_reader_bytes(
    source: &ReplicaGenerationManifest,
    runtime: Option<&GenerationIntegrityRuntime>,
    limits: GenerationRepairExecutionLimits,
) -> Result<usize> {
    let mut maximum = 0usize;
    for file in &source.files {
        let Some(tree) = &file.merkle else {
            continue;
        };
        let runtime = runtime.ok_or_else(|| {
            conflict("generation repair Merkle source requires an integrity runtime")
        })?;
        let plan = runtime
            .paged_plan(tree, limits.page_cache())
            .map_err(|value| conflict(format!("generation repair tree is unavailable: {value}")))?;
        maximum = maximum.max(plan.resident_bytes());
    }
    Ok(maximum)
}

fn generation_directory_count(source: &ReplicaGenerationManifest) -> Result<u64> {
    let mut directories = BTreeSet::new();
    directories.insert(PathBuf::new());
    directories.insert(PathBuf::from("repair-control"));
    for file in &source.files {
        validate_path(&file.relative_path).map_err(map_invalid)?;
        let path = PathBuf::from(&file.relative_path);
        let mut parent = path.parent();
        while let Some(directory) = parent {
            if directory.as_os_str().is_empty() {
                break;
            }
            directories.insert(directory.to_path_buf());
            parent = directory.parent();
        }
    }
    if source.integrity_file_count != 0 {
        directories.insert(PathBuf::from("integrity"));
    }
    u64::try_from(directories.len())
        .map_err(|_| limit("generation repair directory count exceeds u64"))
}

fn rounded_sum(values: impl IntoIterator<Item = u64>, unit: u64) -> Result<u64> {
    values.into_iter().try_fold(0_u64, |total, bytes| {
        checked_add(
            total,
            round_up(bytes, unit)?,
            "generation repair rounded allocation",
        )
    })
}

fn round_up(bytes: u64, unit: u64) -> Result<u64> {
    capacity::round_up(bytes, unit).map_err(|value| {
        limit(format!(
            "generation repair allocation rounding failed: {value}"
        ))
    })
}

fn publication_allocation_bytes(
    manifest_document_bytes: u64,
    environment: GenerationRepairExecutionEnvironment,
) -> Result<u64> {
    let unit = environment.allocation_unit_bytes;
    let journal_slots = round_up(environment.maximum_control_bytes, unit)?
        .checked_mul(PUBLICATION_JOURNAL_SLOT_COUNT)
        .ok_or_else(|| limit("generation repair publication slot allocation overflows"))?;
    checked_sum(
        [
            round_up(manifest_document_bytes, unit)?,
            round_up(environment.maximum_control_bytes, unit)?,
            round_up(
                super::repair_publish_journal::REPAIR_PUBLICATION_BOOTSTRAP_BYTES as u64,
                unit,
            )?,
            journal_slots,
            unit,
        ],
        "generation repair publication allocation",
    )
}

fn publication_control_read_bytes(
    environment: GenerationRepairExecutionEnvironment,
) -> Result<u64> {
    let bootstrap = (super::repair_publish_journal::REPAIR_PUBLICATION_BOOTSTRAP_BYTES as u64)
        .checked_mul(PUBLICATION_JOURNAL_READ_PASSES)
        .ok_or_else(|| limit("generation repair publication bootstrap reads overflow"))?;
    let slot_reads = environment
        .maximum_control_bytes
        .checked_mul(PUBLICATION_JOURNAL_SLOT_COUNT)
        .and_then(|value| value.checked_mul(PUBLICATION_JOURNAL_READ_PASSES))
        .ok_or_else(|| limit("generation repair publication slot reads overflow"))?;
    let current_reads = environment
        .maximum_control_bytes
        .checked_mul(PUBLICATION_CURRENT_READ_PASSES)
        .ok_or_else(|| limit("generation repair CURRENT reads overflow"))?;
    let audit_reads = environment
        .maximum_control_bytes
        .checked_mul(PUBLICATION_AUDIT_READ_PASSES)
        .ok_or_else(|| limit("generation repair audit reads overflow"))?;
    checked_sum(
        [bootstrap, slot_reads, current_reads, audit_reads],
        "generation repair publication control reads",
    )
}

fn publication_control_write_bytes(
    environment: GenerationRepairExecutionEnvironment,
) -> Result<u64> {
    let slot_writes = environment
        .maximum_control_bytes
        .checked_mul(PUBLICATION_JOURNAL_WRITE_COUNT)
        .ok_or_else(|| limit("generation repair publication slot writes overflow"))?;
    checked_sum(
        [
            super::repair_publish_journal::REPAIR_PUBLICATION_BOOTSTRAP_BYTES as u64,
            slot_writes,
            environment.maximum_control_bytes,
            environment.maximum_control_bytes,
        ],
        "generation repair publication control writes",
    )
}

fn enforce_limits(plan: &GenerationRepairExecutionPlan) -> Result<()> {
    let limits = plan.limits;
    if plan.plan_document_bytes > limits.maximum_plan_bytes
        || plan.resident_bytes > limits.maximum_resident_bytes
        || plan.capacity_bytes > limits.maximum_capacity_bytes
        || plan.device_read_bytes > limits.maximum_device_read_bytes
        || plan.device_write_bytes > limits.maximum_device_write_bytes
        || plan.device_total_bytes > limits.maximum_device_total_bytes
        || plan.metadata_operation_upper_bound > limits.maximum_metadata_operations
    {
        return Err(limit(
            "generation repair physical execution exceeds a configured limit",
        ));
    }
    Ok(())
}

fn checked_sum<const N: usize>(values: [u64; N], label: &'static str) -> Result<u64> {
    values
        .into_iter()
        .try_fold(0_u64, |total, value| checked_add(total, value, label))
}

fn checked_add(left: u64, right: u64, label: &'static str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit(format!("{label} overflows")))
}

fn update_limits(hasher: &mut blake3::Hasher, limits: GenerationRepairExecutionLimits) {
    for value in [
        limits.transfer_buffer_bytes as u64,
        limits.tree_page_bytes as u64,
        limits.tree_cache_slots as u64,
        limits.maximum_plan_bytes,
        limits.maximum_ledger_slot_bytes,
        limits.maximum_resident_bytes as u64,
        limits.maximum_capacity_bytes,
        limits.maximum_device_read_bytes,
        limits.maximum_device_write_bytes,
        limits.maximum_device_total_bytes,
        limits.maximum_metadata_operations,
        limits.deadline_millis,
    ] {
        hasher.update(&value.to_be_bytes());
    }
}

fn update_environment(
    hasher: &mut blake3::Hasher,
    environment: GenerationRepairExecutionEnvironment,
) {
    for value in [
        environment.allocation_unit_bytes,
        environment.maximum_manifest_bytes,
        environment.maximum_control_bytes,
        environment.maximum_io_request_bytes,
    ] {
        hasher.update(&value.to_be_bytes());
    }
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_bytes(hasher, digest.algorithm.as_bytes());
    update_bytes(hasher, digest.value.as_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

const fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

fn map_invalid(value: StableError) -> StableError {
    invalid(format!(
        "generation repair execution input is invalid: {value}"
    ))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_EXECUTION_INVALID", message)
}

fn conflict(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_EXECUTION_CONFLICT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_EXECUTION_LIMIT", message)
}

fn timeout() -> StableError {
    StableError {
        code: "REPLICA_REPAIR_EXECUTION_TIMEOUT".into(),
        message: "generation repair execution deadline expired".into(),
        retryable: true,
    }
}
