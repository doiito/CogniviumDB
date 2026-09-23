use std::path::{Path, PathBuf};

use std::time::Duration;

use crate::{
    GenerationRepairPlan, LocalReplicationConfig, ReplicaGenerationManifest, bounded_json, error,
    faults::{RepairWorkspaceFaultPoint, RepairWorkspaceHooks},
    generation_manifest::validate_digest,
    io,
};
use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget, StableError};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, filesystem_capacity, stream_io::metadata_result_operation,
};

use super::{
    GenerationRepairAdmission, GenerationRepairExecutionEnvironment, GenerationRepairExecutionPlan,
    LocalGenerationStore, current_generation_name, load_generation_manifest,
    plan_generation_repair_execution, read_directory,
    repair_contract::{
        REPAIR_WORKSPACE_CONTRACT_BYTES, RepairWorkspaceContract, RepairWorkspaceContractIdentity,
        RepairWorkspaceContractResources,
    },
    repair_coverage::{RepairAttemptCoverage, VerifiedRepairFileIdentities},
    repair_executor::{validate_repair_namespace, verify_completed_prefix},
    repair_ledger::{
        GenerationRepairWorkspacePhase, GenerationRepairWorkspaceProgress, LEDGER_FILES,
        RepairLedger, encode_ledger, publish_ledger, select_ledger,
    },
    repair_semantic::{
        GenerationRepairSemanticReceipt, GenerationRepairSemanticRequest,
        GenerationRepairSemanticVerifier, verify_repair_semantics,
    },
};

const WORKSPACE_PREFIX: &str = "repair-";
const INITIAL_PREFIX: &str = "repair-init-";
pub(super) const CONTROL_DIRECTORY: &str = "repair-control";
pub(super) const CONTRACT_FILE: &str = "WORKSPACE.bin";
pub(super) const PLAN_FILE: &str = "PLAN.json";
pub(super) const SOURCE_FILE: &str = "SOURCE.json";
#[derive(Debug)]
pub struct GenerationRepairWorkspace {
    pub(super) path: PathBuf,
    pub(super) control: PathBuf,
    pub(super) admission: GenerationRepairAdmission,
    pub(super) ledger: RepairLedger,
    pub(super) governor: DeviceIoGovernor,
    pub(super) context: IoContext,
    pub(super) hooks: RepairWorkspaceHooks,
    pub(super) poisoned: bool,
    pub(super) basis: super::InstalledGeneration,
    pub(super) config: LocalReplicationConfig,
    pub(super) integrity_runtime: Option<crate::GenerationIntegrityRuntime>,
    pub(super) merkle_session: Option<super::repair_merkle::MerkleRepairSession>,
    pub(super) attempt_coverage: Option<RepairAttemptCoverage>,
    pub(super) semantic_receipt: Option<GenerationRepairSemanticReceipt>,
}

impl GenerationRepairWorkspace {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn sequence(&self) -> u64 {
        self.ledger.sequence()
    }

    pub fn progress(&self) -> &GenerationRepairWorkspaceProgress {
        self.ledger.progress()
    }

    pub fn execution_plan(&self) -> &GenerationRepairExecutionPlan {
        self.admission.execution_plan()
    }

    pub fn logical_plan(&self) -> &GenerationRepairPlan {
        self.admission.logical_plan()
    }

    pub fn source_manifest(&self) -> &ReplicaGenerationManifest {
        self.admission.source_manifest()
    }

    pub fn verify_current_attempt_coverage(&self) -> Result<()> {
        self.require_usable()?;
        let coverage = self.attempt_coverage.as_ref().ok_or_else(|| {
            workspace_conflict("repair attempt coverage is absent and must be rebuilt by reopening")
        })?;
        coverage.validate_complete(
            self.logical_plan(),
            self.source_manifest(),
            &self.execution_plan().execution_digest,
            self.progress(),
        )?;
        coverage.verify_current_identities(
            &self.path,
            self.source_manifest(),
            &self.governor,
            self.context,
        )
    }

    pub fn begin_generation_verification(&mut self) -> Result<()> {
        self.verify_current_attempt_coverage()?;
        match self.progress().phase {
            GenerationRepairWorkspacePhase::BuildingFiles => {
                let next = self.ledger.verifying_generation_successor(
                    self.logical_plan(),
                    self.source_manifest(),
                    self.execution_plan(),
                )?;
                self.commit_ledger(next)?;
                self.semantic_receipt = None;
                Ok(())
            }
            GenerationRepairWorkspacePhase::VerifyingGeneration
            | GenerationRepairWorkspacePhase::ReadyToPublish => Ok(()),
            _ => Err(workspace_conflict(
                "repair workspace cannot enter generation verification from its current phase",
            )),
        }
    }

    pub fn verify_generation_semantics(
        &mut self,
        verifier: &dyn GenerationRepairSemanticVerifier,
    ) -> Result<GenerationRepairSemanticReceipt> {
        self.begin_generation_verification()?;
        let namespace_before = super::repair_publication::candidate_namespace_identity(self)?;
        let receipt = {
            let request = GenerationRepairSemanticRequest {
                candidate_root: &self.path,
                source_manifest: self.source_manifest(),
                execution_digest: &self.execution_plan().execution_digest,
                profile: &self.execution_plan().semantic_profile,
                deadline: self.admission.deadline(),
                memory: &self.admission.semantic_memory,
            };
            verify_repair_semantics(verifier, &request)?
        };
        let namespace_after = super::repair_publication::candidate_namespace_identity(self)?;
        if namespace_before != namespace_after {
            return Err(workspace_conflict(
                "repair semantic verifier changed the candidate namespace",
            ));
        }
        self.verify_current_attempt_coverage()?;
        self.semantic_receipt = Some(receipt.clone());
        Ok(receipt)
    }

    pub const fn reserved_memory_bytes(&self) -> usize {
        self.admission.reserved_memory_bytes()
    }

    pub fn reserved_capacity_bytes(&self) -> u64 {
        self.admission.reserved_capacity_bytes()
    }

    fn ensure_prepared(&mut self) -> Result<()> {
        self.require_usable()?;
        self.admission.check_deadline()?;
        match self.ledger.progress().phase {
            GenerationRepairWorkspacePhase::Initializing => {
                let next = self.ledger.prepared_successor(
                    self.logical_plan(),
                    self.source_manifest(),
                    self.execution_plan(),
                )?;
                self.commit_ledger(next)?;
                self.admission.check_deadline()?;
                Ok(())
            }
            GenerationRepairWorkspacePhase::Prepared => self.admission.check_deadline(),
            _ => Err(workspace_conflict(
                "repair workspace has already advanced beyond initialization",
            )),
        }
    }

    pub(super) fn commit_ledger(&mut self, next: RepairLedger) -> Result<()> {
        self.require_usable()?;
        if let Err(value) = publish_ledger(
            &self.control,
            &next,
            &self.governor,
            self.context,
            &self.hooks,
        ) {
            self.poisoned = true;
            return Err(value);
        }
        self.ledger = next;
        Ok(())
    }

    pub(super) fn require_usable(&self) -> Result<()> {
        if self.poisoned {
            Err(workspace_conflict(
                "repair workspace must be reopened after uncertain publication",
            ))
        } else {
            Ok(())
        }
    }

    pub(super) fn require_execution_basis(&self) -> Result<&super::InstalledGeneration> {
        self.require_usable()?;
        let current = current_generation_name(
            &self.admission.root,
            &self.governor,
            self.context,
            self.config,
        )?
        .ok_or_else(|| workspace_conflict("repair basis current pointer is absent"))?;
        if self.basis.path.file_name().and_then(|name| name.to_str()) != Some(current.as_str())
            || self.basis.manifest.generation_digest != self.logical_plan().basis.generation_digest
        {
            return Err(workspace_conflict(
                "repair basis no longer matches the current generation",
            ));
        }
        Ok(&self.basis)
    }

    pub(super) fn record_completed_file(
        &mut self,
        file_ordinal: u64,
        verified: VerifiedRepairFileIdentities,
    ) -> Result<()> {
        let Some(mut coverage) = self.attempt_coverage.take() else {
            return Ok(());
        };
        coverage.advance_file(
            &self.path,
            self.source_manifest(),
            file_ordinal,
            self.ledger.progress().completed_ranges,
            &self.ledger.progress().coverage_digest,
            verified,
            &self.governor,
            self.context,
        )?;
        self.attempt_coverage = Some(coverage);
        self.semantic_receipt = None;
        Ok(())
    }
}

impl LocalGenerationStore {
    /// Reports whether the deterministic workspace identity already has a
    /// durable namespace. Opening and validating it remains the responsibility
    /// of [`Self::resume_generation_repair_workspace`].
    pub fn generation_repair_workspace_exists(&self, execution_digest: &Digest) -> Result<bool> {
        self.require_healthy()?;
        io::path_exists(
            &self.staging.join(workspace_name(execution_digest)?),
            &self.governor,
            self.context,
        )
    }

    pub fn begin_generation_repair_workspace(
        &self,
        admission: GenerationRepairAdmission,
    ) -> Result<GenerationRepairWorkspace> {
        self.begin_generation_repair_workspace_inner(admission, RepairWorkspaceHooks::default())
    }

    /// Reopens a durable repair task from its authenticated fixed-width
    /// bootstrap contract. Only the allocation not already represented by
    /// durable workspace members is reserved again.
    pub fn resume_generation_repair_workspace(
        &self,
        execution_digest: &Digest,
        memory: &SharedMemoryBudget,
    ) -> Result<GenerationRepairWorkspace> {
        self.resume_generation_repair_workspace_inner(
            execution_digest,
            memory,
            RepairWorkspaceHooks::default(),
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn resume_generation_repair_workspace_with_faults(
        &self,
        execution_digest: &Digest,
        memory: &SharedMemoryBudget,
        controller: crate::RepairWorkspaceFaultController,
    ) -> Result<GenerationRepairWorkspace> {
        self.resume_generation_repair_workspace_inner(
            execution_digest,
            memory,
            RepairWorkspaceHooks { controller },
        )
    }

    fn resume_generation_repair_workspace_inner(
        &self,
        execution_digest: &Digest,
        memory: &SharedMemoryBudget,
        hooks: RepairWorkspaceHooks,
    ) -> Result<GenerationRepairWorkspace> {
        self.require_healthy()?;
        let path = self.staging.join(workspace_name(execution_digest)?);
        if !io::path_exists(&path, &self.governor, self.context)? {
            return Err(workspace_conflict("repair workspace is absent"));
        }
        let control = path.join(CONTROL_DIRECTORY);

        // The fixed bootstrap is the only workspace input read before the
        // complete resident allocation is held.
        let mut memory_reservation = memory.reserve(REPAIR_WORKSPACE_CONTRACT_BYTES)?;
        io::require_real_directory(&path, &self.governor, self.context)?;
        io::require_real_directory(&control, &self.governor, self.context)?;
        let contract_bytes = io::read_exact_file::<REPAIR_WORKSPACE_CONTRACT_BYTES>(
            &control.join(CONTRACT_FILE),
            "repair workspace contract",
            &self.governor,
            self.context,
        )?;
        let contract =
            RepairWorkspaceContract::decode(&contract_bytes).map_err(map_workspace_invalid)?;
        if &contract.execution_digest != execution_digest {
            return Err(workspace_conflict(
                "repair workspace name differs from its contract",
            ));
        }
        let deadline = Deadline::after(Duration::from_millis(contract.limits.deadline_millis));
        deadline.check().map_err(|_| workspace_timeout())?;
        let resident_bytes = contract.resident_bytes()?;
        memory_reservation.grow(
            resident_bytes
                .checked_sub(REPAIR_WORKSPACE_CONTRACT_BYTES)
                .ok_or_else(|| workspace_invalid("repair resident contract is too small"))?,
        )?;
        deadline.check().map_err(|_| workspace_timeout())?;
        validate_workspace_inventory(&path, &self.governor, self.context, self.config, false)?;

        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.root)
        })?;
        let environment = GenerationRepairExecutionEnvironment {
            allocation_unit_bytes: filesystem.allocation_unit_bytes,
            maximum_manifest_bytes: self.config.max_manifest_bytes,
            maximum_control_bytes: self.config.max_control_bytes,
            maximum_io_request_bytes: self.governor.config().max_request_bytes,
        };
        if environment != contract.environment {
            return Err(workspace_conflict(
                "repair execution environment changed since admission",
            ));
        }

        let plan_bytes = io::read_bounded(
            &control.join(PLAN_FILE),
            contract.plan_document_bytes,
            "repair logical plan",
            &self.governor,
            self.context,
        )?;
        deadline.check().map_err(|_| workspace_timeout())?;
        let logical: GenerationRepairPlan = serde_json::from_slice(&plan_bytes)
            .map_err(|value| workspace_invalid(format!("repair plan is invalid: {value}")))?;
        require_canonical_plan(&logical, &plan_bytes, contract.limits.maximum_plan_bytes)?;
        if plan_bytes.len() as u64 != contract.plan_document_bytes
            || logical.plan_digest != contract.logical_plan_digest
        {
            return Err(workspace_conflict(
                "repair logical plan differs from its contract",
            ));
        }
        drop(plan_bytes);

        let source_bytes = io::read_bounded(
            &control.join(SOURCE_FILE),
            contract.manifest_document_bytes,
            "repair source manifest",
            &self.governor,
            self.context,
        )?;
        deadline.check().map_err(|_| workspace_timeout())?;
        let source: ReplicaGenerationManifest = serde_json::from_slice(&source_bytes)
            .map_err(|value| workspace_invalid(format!("repair source is invalid: {value}")))?;
        require_canonical_source(&source, &source_bytes, environment.maximum_manifest_bytes)?;
        if source_bytes.len() as u64 != contract.manifest_document_bytes
            || source.generation_digest != contract.source_generation_digest
        {
            return Err(workspace_conflict(
                "repair source differs from its contract",
            ));
        }
        drop(source_bytes);

        let basis = require_current_basis_digest(self, &contract.basis_generation_digest)?;
        let execution = plan_generation_repair_execution(
            &logical,
            &basis.manifest,
            &source,
            environment,
            self.integrity_runtime.as_ref(),
            contract.semantic_profile.clone(),
            contract.limits,
        )?;
        if contract != contract_for_inputs(&logical, &source, &execution)? {
            return Err(workspace_conflict(
                "repair execution plan differs from its durable contract",
            ));
        }
        deadline.check().map_err(|_| workspace_timeout())?;

        let ledger = select_ledger(self, &control, &logical, &source, &execution)?;
        validate_repair_namespace(
            &path,
            &control,
            &logical,
            &source,
            &execution,
            &ledger,
            &self.governor,
            self.context,
            deadline,
        )?;
        let attempt_coverage = verify_completed_prefix(
            &path,
            &basis.path,
            &basis.manifest,
            &source,
            &logical,
            &execution,
            &ledger,
            self.integrity_runtime.as_ref(),
            &self.governor,
            self.context,
            deadline,
        )?;
        let persisted_workspace = persisted_workspace_allocation(self, &path, &execution)?;
        let persisted_journal = super::repair_publish_journal::persisted_journal_allocation(
            &self.staging,
            &execution,
            &self.governor,
            self.context,
            self.config,
        )?;
        let persisted = persisted_workspace
            .checked_add(persisted_journal)
            .filter(|bytes| *bytes <= execution.capacity_bytes)
            .ok_or_else(|| {
                workspace_invalid("repair persisted allocation exceeds its execution plan")
            })?;
        let remaining_capacity = execution
            .capacity_bytes
            .checked_sub(persisted)
            .filter(|bytes| *bytes != 0)
            .ok_or_else(|| {
                workspace_invalid("repair workspace persisted allocation exceeds its plan")
            })?;
        deadline.check().map_err(|_| workspace_timeout())?;
        let capacity = self.governor.reserve_capacity(
            filesystem.available_bytes,
            remaining_capacity,
            self.config.capacity_emergency_reserve_bytes,
        )?;
        let admission = GenerationRepairAdmission::recovered(
            self.root.clone(),
            logical,
            source,
            execution,
            deadline,
            memory_reservation,
            capacity,
        )?;
        let mut workspace = GenerationRepairWorkspace {
            path,
            control,
            admission,
            ledger,
            governor: self.governor.clone(),
            context: self.context,
            hooks,
            poisoned: false,
            basis,
            config: self.config,
            integrity_runtime: self.integrity_runtime.clone(),
            merkle_session: None,
            attempt_coverage: Some(attempt_coverage),
            semantic_receipt: None,
        };
        if matches!(
            workspace.ledger.progress().phase,
            GenerationRepairWorkspacePhase::Initializing | GenerationRepairWorkspacePhase::Prepared
        ) {
            workspace.ensure_prepared()?;
        }
        Ok(workspace)
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn begin_generation_repair_workspace_with_faults(
        &self,
        admission: GenerationRepairAdmission,
        controller: crate::RepairWorkspaceFaultController,
    ) -> Result<GenerationRepairWorkspace> {
        self.begin_generation_repair_workspace_inner(admission, RepairWorkspaceHooks { controller })
    }

    fn begin_generation_repair_workspace_inner(
        &self,
        admission: GenerationRepairAdmission,
        hooks: RepairWorkspaceHooks,
    ) -> Result<GenerationRepairWorkspace> {
        self.require_healthy()?;
        admission.check_deadline()?;
        if admission.root != self.root {
            return Err(workspace_conflict(
                "repair admission belongs to another generation store",
            ));
        }
        let basis = require_current_basis(self, &admission)?;
        admission.execution_plan().validate_against(
            admission.logical_plan(),
            &basis.manifest,
            admission.source_manifest(),
            self.integrity_runtime.as_ref(),
        )?;
        let name = workspace_name(&admission.execution_plan().execution_digest)?;
        let path = self.staging.join(name);
        if io::path_exists(&path, &self.governor, self.context)? {
            let ledger = load_workspace(self, &path, &admission)?;
            let mut workspace = GenerationRepairWorkspace {
                control: path.join(CONTROL_DIRECTORY),
                path,
                admission,
                ledger,
                governor: self.governor.clone(),
                context: self.context,
                hooks,
                poisoned: false,
                basis: basis.clone(),
                config: self.config,
                integrity_runtime: self.integrity_runtime.clone(),
                merkle_session: None,
                attempt_coverage: None,
                semantic_receipt: None,
            };
            workspace.ensure_prepared()?;
            return Ok(workspace);
        }
        let contract_bytes = contract_for_admission(&admission)?.encode()?;
        let plan_bytes = encode_plan(&admission)?;
        let source_bytes = encode_source(&admission, self.config)?;
        let ledger = RepairLedger::initial(
            admission.logical_plan(),
            admission.source_manifest(),
            admission.execution_plan(),
        );
        ledger.validate(
            admission.logical_plan(),
            admission.source_manifest(),
            admission.execution_plan(),
        )?;
        let ledger_bytes = encode_ledger(&ledger)?;
        let initial = self
            .staging
            .join(format!("{INITIAL_PREFIX}{}", uuid::Uuid::now_v7()));
        let mut pending = PendingWorkspace::new(initial.clone());
        io::create_directory(&initial, &self.governor, self.context)?;
        admission.check_deadline()?;
        hooks.hit(RepairWorkspaceFaultPoint::InitialDirectoryCreated)?;
        let control = initial.join(CONTROL_DIRECTORY);
        io::create_directory(&control, &self.governor, self.context)?;
        hooks.hit(RepairWorkspaceFaultPoint::ControlDirectoryCreated)?;
        write_initial_document(
            &control.join(CONTRACT_FILE),
            &contract_bytes,
            &self.governor,
            self.context,
            &hooks,
            InitialDocumentFaults {
                created: RepairWorkspaceFaultPoint::ContractCreated,
                written: RepairWorkspaceFaultPoint::ContractWritten,
                synced: RepairWorkspaceFaultPoint::ContractSynced,
            },
        )?;
        admission.check_deadline()?;
        write_initial_document(
            &control.join(PLAN_FILE),
            &plan_bytes,
            &self.governor,
            self.context,
            &hooks,
            InitialDocumentFaults {
                created: RepairWorkspaceFaultPoint::PlanCreated,
                written: RepairWorkspaceFaultPoint::PlanWritten,
                synced: RepairWorkspaceFaultPoint::PlanSynced,
            },
        )?;
        admission.check_deadline()?;
        write_initial_document(
            &control.join(SOURCE_FILE),
            &source_bytes,
            &self.governor,
            self.context,
            &hooks,
            InitialDocumentFaults {
                created: RepairWorkspaceFaultPoint::SourceCreated,
                written: RepairWorkspaceFaultPoint::SourceWritten,
                synced: RepairWorkspaceFaultPoint::SourceSynced,
            },
        )?;
        admission.check_deadline()?;
        write_initial_document(
            &control.join(LEDGER_FILES[0]),
            &ledger_bytes,
            &self.governor,
            self.context,
            &hooks,
            InitialDocumentFaults {
                created: RepairWorkspaceFaultPoint::LedgerCreated,
                written: RepairWorkspaceFaultPoint::LedgerWritten,
                synced: RepairWorkspaceFaultPoint::LedgerSynced,
            },
        )?;
        admission.check_deadline()?;
        io::sync_directory(&control, &self.governor, self.context)?;
        hooks.hit(RepairWorkspaceFaultPoint::ControlDirectorySynced)?;
        io::sync_directory(&initial, &self.governor, self.context)?;
        admission.check_deadline()?;
        hooks.hit(RepairWorkspaceFaultPoint::InitialDirectorySynced)?;
        if !io::rename_no_replace(&initial, &path, &self.governor, self.context)? {
            let existing = load_workspace(self, &path, &admission)?;
            let mut workspace = GenerationRepairWorkspace {
                control: path.join(CONTROL_DIRECTORY),
                path,
                admission,
                ledger: existing,
                governor: self.governor.clone(),
                context: self.context,
                hooks,
                poisoned: false,
                basis: basis.clone(),
                config: self.config,
                integrity_runtime: self.integrity_runtime.clone(),
                merkle_session: None,
                attempt_coverage: None,
                semantic_receipt: None,
            };
            workspace.ensure_prepared()?;
            return Ok(workspace);
        }
        pending.installed = true;
        hooks.hit(RepairWorkspaceFaultPoint::WorkspaceRenamed)?;
        io::sync_directory(&self.staging, &self.governor, self.context)?;
        admission.check_deadline()?;
        hooks.hit(RepairWorkspaceFaultPoint::StagingDirectorySynced)?;
        let attempt_coverage = RepairAttemptCoverage::initial(
            admission.logical_plan(),
            admission.source_manifest(),
            &admission.execution_plan().execution_digest,
        )?;
        let mut workspace = GenerationRepairWorkspace {
            control: path.join(CONTROL_DIRECTORY),
            path,
            admission,
            ledger,
            governor: self.governor.clone(),
            context: self.context,
            hooks,
            poisoned: false,
            basis,
            config: self.config,
            integrity_runtime: self.integrity_runtime.clone(),
            merkle_session: None,
            attempt_coverage: Some(attempt_coverage),
            semantic_receipt: None,
        };
        workspace.ensure_prepared()?;
        Ok(workspace)
    }
}

fn require_current_basis(
    store: &LocalGenerationStore,
    admission: &GenerationRepairAdmission,
) -> Result<super::InstalledGeneration> {
    require_current_basis_digest(store, &admission.logical_plan().basis.generation_digest)
}

pub(super) fn require_current_basis_digest(
    store: &LocalGenerationStore,
    expected_digest: &Digest,
) -> Result<super::InstalledGeneration> {
    let name = current_generation_name(&store.root, &store.governor, store.context, store.config)?
        .ok_or_else(|| workspace_conflict("repair basis current pointer is absent"))?;
    let basis = load_generation_manifest(
        &store.generations,
        &name,
        &store.governor,
        store.context,
        store.config,
    )?;
    if &basis.manifest.generation_digest != expected_digest {
        return Err(workspace_conflict(
            "repair basis no longer matches the current generation",
        ));
    }
    Ok(basis)
}

fn load_workspace(
    store: &LocalGenerationStore,
    path: &Path,
    admission: &GenerationRepairAdmission,
) -> Result<RepairLedger> {
    validate_workspace_inventory(path, &store.governor, store.context, store.config, false)?;
    let control = path.join(CONTROL_DIRECTORY);
    let contract_bytes = io::read_exact_file::<REPAIR_WORKSPACE_CONTRACT_BYTES>(
        &control.join(CONTRACT_FILE),
        "repair workspace contract",
        &store.governor,
        store.context,
    )?;
    let contract =
        RepairWorkspaceContract::decode(&contract_bytes).map_err(map_workspace_invalid)?;
    if contract != contract_for_admission(admission)? {
        return Err(workspace_conflict(
            "repair workspace contract differs from its admission",
        ));
    }
    let plan_bytes = io::read_bounded(
        &control.join(PLAN_FILE),
        admission.execution_plan().limits.maximum_plan_bytes,
        "repair logical plan",
        &store.governor,
        store.context,
    )?;
    let plan: GenerationRepairPlan = serde_json::from_slice(&plan_bytes)
        .map_err(|value| workspace_invalid(format!("repair plan is invalid: {value}")))?;
    if plan != *admission.logical_plan()
        || plan_bytes.len() as u64 != admission.execution_plan().plan_document_bytes
    {
        return Err(workspace_conflict(
            "repair workspace logical plan differs from its admission",
        ));
    }
    let source_bytes = io::read_bounded(
        &control.join(SOURCE_FILE),
        store.config.max_manifest_bytes,
        "repair source manifest",
        &store.governor,
        store.context,
    )?;
    let source: ReplicaGenerationManifest = serde_json::from_slice(&source_bytes)
        .map_err(|value| workspace_invalid(format!("repair source is invalid: {value}")))?;
    if source != *admission.source_manifest()
        || source_bytes.len() as u64 != admission.execution_plan().manifest_document_bytes
    {
        return Err(workspace_conflict(
            "repair workspace source differs from its admission",
        ));
    }
    select_ledger(
        store,
        &control,
        admission.logical_plan(),
        admission.source_manifest(),
        admission.execution_plan(),
    )
}

#[derive(Debug, Clone, Copy)]
struct InitialDocumentFaults {
    created: RepairWorkspaceFaultPoint,
    written: RepairWorkspaceFaultPoint,
    synced: RepairWorkspaceFaultPoint,
}

fn write_initial_document(
    path: &Path,
    bytes: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
    hooks: &RepairWorkspaceHooks,
    faults: InitialDocumentFaults,
) -> Result<()> {
    let mut file = io::create_new_file(path, governor, context)?;
    hooks.hit(faults.created)?;
    io::write_bytes(&mut file, bytes, governor, context)?;
    hooks.hit(faults.written)?;
    io::sync_file(&file, governor, context)?;
    hooks.hit(faults.synced)
}

fn contract_for_admission(
    admission: &GenerationRepairAdmission,
) -> Result<RepairWorkspaceContract> {
    contract_for_inputs(
        admission.logical_plan(),
        admission.source_manifest(),
        admission.execution_plan(),
    )
}

fn contract_for_inputs(
    logical: &GenerationRepairPlan,
    source: &ReplicaGenerationManifest,
    execution: &GenerationRepairExecutionPlan,
) -> Result<RepairWorkspaceContract> {
    RepairWorkspaceContract::new(
        RepairWorkspaceContractIdentity {
            basis_generation_digest: logical.basis.generation_digest.clone(),
            logical_plan_digest: logical.plan_digest.clone(),
            source_generation_digest: source.generation_digest.clone(),
            execution_digest: execution.execution_digest.clone(),
            semantic_profile: execution.semantic_profile.clone(),
        },
        execution.limits,
        execution.environment,
        RepairWorkspaceContractResources {
            resident_bytes: u64::try_from(execution.resident_bytes)
                .map_err(|_| workspace_limit("repair resident bytes exceed u64"))?,
            capacity_bytes: execution.capacity_bytes,
            plan_document_bytes: execution.plan_document_bytes,
            manifest_document_bytes: execution.manifest_document_bytes,
        },
    )
    .map_err(map_workspace_invalid)
}

fn require_canonical_plan(plan: &GenerationRepairPlan, encoded: &[u8], maximum: u64) -> Result<()> {
    let canonical = bounded_json::serialize(plan, maximum)
        .map_err(|value| workspace_invalid(format!("repair plan is invalid: {value}")))?;
    if canonical != encoded {
        return Err(workspace_invalid("repair plan encoding is not canonical"));
    }
    Ok(())
}

fn require_canonical_source(
    source: &ReplicaGenerationManifest,
    encoded: &[u8],
    maximum: u64,
) -> Result<()> {
    let canonical = bounded_json::serialize(source, maximum)
        .map_err(|value| workspace_invalid(format!("repair source is invalid: {value}")))?;
    if canonical != encoded {
        return Err(workspace_invalid("repair source encoding is not canonical"));
    }
    Ok(())
}

fn persisted_workspace_allocation(
    store: &LocalGenerationStore,
    workspace: &Path,
    execution: &GenerationRepairExecutionPlan,
) -> Result<u64> {
    let control = workspace.join(CONTROL_DIRECTORY);
    let unit = execution.environment.allocation_unit_bytes;
    let mut bytes = unit
        .checked_mul(2)
        .ok_or_else(|| workspace_limit("repair persisted directory allocation overflows"))?;
    for (name, expected, maximum) in [
        (
            CONTRACT_FILE,
            execution.workspace_contract_bytes,
            execution.workspace_contract_bytes,
        ),
        (
            PLAN_FILE,
            execution.plan_document_bytes,
            execution.limits.maximum_plan_bytes,
        ),
        (
            SOURCE_FILE,
            execution.manifest_document_bytes,
            execution.environment.maximum_manifest_bytes,
        ),
    ] {
        let length = io::regular_file_length(&control.join(name), &store.governor, store.context)?;
        if length != expected || length > maximum {
            return Err(workspace_invalid(
                "repair persisted control member length differs",
            ));
        }
        bytes = add_persisted_allocation(bytes, length, unit)?;
    }
    for name in LEDGER_FILES {
        let path = control.join(name);
        if !io::path_exists(&path, &store.governor, store.context)? {
            continue;
        }
        let length = io::regular_file_length(&path, &store.governor, store.context)?;
        // A process can stop after creating the inactive slot and before its
        // first write. `select_ledger` has already proved another slot valid;
        // retain and account this zero-length crash artifact until the next
        // publication overwrites it.
        if length > execution.limits.maximum_ledger_slot_bytes {
            return Err(workspace_invalid(
                "repair persisted ledger length is invalid",
            ));
        }
        bytes = add_persisted_allocation(bytes, length, unit)?;
    }
    let mut pending = vec![workspace.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for (name, path, kind) in read_directory(&directory, &store.governor, store.context)? {
            if directory == workspace && name == CONTROL_DIRECTORY {
                continue;
            }
            if kind.is_symlink() || (!kind.is_dir() && !kind.is_file()) {
                return Err(workspace_invalid(
                    "repair persisted namespace contains a special member",
                ));
            }
            if kind.is_dir() {
                bytes = bytes
                    .checked_add(unit)
                    .ok_or_else(|| workspace_limit("repair directory allocation overflows"))?;
                pending.push(path);
            } else {
                let length = io::regular_file_length(&path, &store.governor, store.context)?;
                bytes = add_persisted_allocation(bytes, length, unit)?;
            }
        }
    }
    if bytes > execution.capacity_bytes {
        return Err(workspace_invalid(
            "repair persisted allocation exceeds execution capacity",
        ));
    }
    Ok(bytes)
}

fn add_persisted_allocation(total: u64, length: u64, unit: u64) -> Result<u64> {
    let rounded = crate::capacity::round_up(length, unit)
        .map_err(|value| workspace_limit(format!("repair allocation rounding failed: {value}")))?;
    total
        .checked_add(rounded)
        .ok_or_else(|| workspace_limit("repair persisted allocation overflows"))
}

fn encode_plan(admission: &GenerationRepairAdmission) -> Result<Vec<u8>> {
    bounded_json::serialize(
        admission.logical_plan(),
        admission.execution_plan().limits.maximum_plan_bytes,
    )
    .map_err(|value| workspace_limit(format!("repair plan encoding failed: {value}")))
}

fn encode_source(
    admission: &GenerationRepairAdmission,
    config: LocalReplicationConfig,
) -> Result<Vec<u8>> {
    bounded_json::serialize(admission.source_manifest(), config.max_manifest_bytes)
        .map_err(|value| workspace_limit(format!("repair source encoding failed: {value}")))
}

pub(super) enum PrivateRepairNamespace {
    Initial,
    Durable,
}

pub(super) fn classify_private_namespace(
    name: &str,
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<Option<PrivateRepairNamespace>> {
    if valid_initial_name(name) {
        validate_workspace_inventory(path, governor, context, config, true)?;
        return Ok(Some(PrivateRepairNamespace::Initial));
    }
    if valid_workspace_name(name) {
        validate_workspace_inventory(path, governor, context, config, false)?;
        return Ok(Some(PrivateRepairNamespace::Durable));
    }
    Ok(None)
}

fn validate_workspace_inventory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    allow_partial: bool,
) -> Result<()> {
    io::require_real_directory(path, governor, context)?;
    let entries = read_directory(path, governor, context)?;
    if entries.len() > config.max_inventory_entries {
        return Err(workspace_limit(
            "repair workspace inventory exceeds its bound",
        ));
    }
    if entries.is_empty() && allow_partial {
        return Ok(());
    }
    let control_entry = entries
        .iter()
        .find(|entry| entry.0 == CONTROL_DIRECTORY)
        .ok_or_else(|| workspace_invalid("repair workspace control directory is absent"))?;
    if !control_entry.2.is_dir() || control_entry.2.is_symlink() {
        return Err(workspace_invalid(
            "repair workspace control entry is not a real directory",
        ));
    }
    for (name, _, kind) in &entries {
        if name == CONTROL_DIRECTORY {
            continue;
        }
        if allow_partial || kind.is_symlink() || (!kind.is_dir() && !kind.is_file()) {
            return Err(workspace_invalid(
                "repair workspace root contains an unknown or special entry",
            ));
        }
    }
    let control = &control_entry.1;
    let control_entries = read_directory(control, governor, context)?;
    if control_entries.len() > config.max_inventory_entries {
        return Err(workspace_limit(
            "repair workspace control inventory exceeds its bound",
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    for (name, _, kind) in &control_entries {
        if !matches!(
            name.as_str(),
            CONTRACT_FILE | PLAN_FILE | SOURCE_FILE | "LEDGER-0.json" | "LEDGER-1.json"
        ) || !kind.is_file()
            || kind.is_symlink()
            || !seen.insert(name.as_str())
        {
            return Err(workspace_invalid(
                "repair workspace control contains an unknown or special entry",
            ));
        }
    }
    if !allow_partial
        && (!seen.contains(CONTRACT_FILE)
            || !seen.contains(PLAN_FILE)
            || !seen.contains(SOURCE_FILE)
            || (!seen.contains(LEDGER_FILES[0]) && !seen.contains(LEDGER_FILES[1])))
    {
        return Err(workspace_invalid(
            "repair workspace control is missing a required member",
        ));
    }
    Ok(())
}

fn workspace_name(digest: &Digest) -> Result<String> {
    validate_digest(digest, "repair execution").map_err(map_workspace_invalid)?;
    if digest.algorithm != "blake3" || !valid_lower_hex(&digest.value, 64) {
        return Err(workspace_invalid(
            "repair execution digest cannot form a workspace name",
        ));
    }
    Ok(format!("{WORKSPACE_PREFIX}{}", digest.value))
}

fn valid_workspace_name(name: &str) -> bool {
    name.strip_prefix(WORKSPACE_PREFIX)
        .is_some_and(|digest| valid_lower_hex(digest, 64))
}

fn valid_initial_name(name: &str) -> bool {
    name.strip_prefix(INITIAL_PREFIX).is_some_and(|value| {
        uuid::Uuid::parse_str(value).is_ok_and(|parsed| parsed.to_string() == value)
    })
}

fn valid_lower_hex(value: &str, bytes: usize) -> bool {
    value.len() == bytes
        && value
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

struct PendingWorkspace {
    path: PathBuf,
    installed: bool,
}

impl PendingWorkspace {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            installed: false,
        }
    }
}

impl Drop for PendingWorkspace {
    fn drop(&mut self) {
        if !self.installed {
            io::remove_private(&self.path);
        }
    }
}

fn map_workspace_invalid(value: StableError) -> StableError {
    workspace_invalid(format!("repair workspace input is invalid: {value}"))
}

fn workspace_invalid(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_WORKSPACE_INVALID", message)
}

fn workspace_conflict(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_WORKSPACE_CONFLICT", message)
}

fn workspace_limit(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_WORKSPACE_LIMIT", message)
}

fn workspace_timeout() -> StableError {
    StableError {
        code: "REPLICA_REPAIR_WORKSPACE_TIMEOUT".into(),
        message: "repair workspace resume deadline expired".into(),
        retryable: true,
    }
}
