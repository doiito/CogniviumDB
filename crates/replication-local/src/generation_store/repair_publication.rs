use std::path::{Path, PathBuf};

use crate::{
    bounded_json, error,
    faults::{RepairPublicationFaultPoint, RepairPublicationHooks, RepairWorkspaceFaultPoint},
    io,
};
use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget, StableError};

use super::{
    GENERATION_FILE, GenerationRepairSemanticReceipt, GenerationRepairSemanticRequest,
    GenerationRepairSemanticVerifier, GenerationRepairWorkspace, GenerationRepairWorkspacePhase,
    InstalledGeneration, LocalGenerationStore, current_generation_name,
    file_identity::named_identity,
    inventory, load_generation_manifest, read_directory,
    repair_executor::{REPAIR_MANIFEST_NEXT_FILE, validate_repair_namespace},
    repair_publish_audit,
    repair_publish_journal::{
        RepairPublicationPhase, advance_inspected_journal, advance_journal, inspect_journal,
        source_manifest_for_inspection, validate_journal_filesystem_facts,
    },
    repair_semantic::verify_repair_semantics,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationRepairPreparationReceipt {
    pub execution_digest: Digest,
    pub generation_digest: Digest,
    pub manifest_document_digest: Digest,
    pub semantic_receipt: GenerationRepairSemanticReceipt,
    pub ledger_sequence: u64,
    pub publication_journal_digest: Digest,
    pub publication_journal_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationRepairPublicationReceipt {
    pub previous_generation_name: String,
    pub installed: InstalledGeneration,
    pub semantic_receipt: GenerationRepairSemanticReceipt,
    pub publication_journal_digest: Digest,
    pub publication_journal_sequence: u64,
    pub publication_audit_digest: Digest,
    pub publication_audit_sequence: u64,
}

impl GenerationRepairWorkspace {
    pub fn prepare_generation_publication(
        &mut self,
        verifier: &dyn GenerationRepairSemanticVerifier,
    ) -> Result<GenerationRepairPreparationReceipt> {
        self.prepare_generation_publication_inner(verifier, &RepairPublicationHooks::default())
    }

    fn prepare_generation_publication_inner(
        &mut self,
        verifier: &dyn GenerationRepairSemanticVerifier,
        hooks: &RepairPublicationHooks,
    ) -> Result<GenerationRepairPreparationReceipt> {
        self.require_usable()?;
        self.admission.check_deadline()?;
        self.require_execution_basis()?;
        if !matches!(
            self.progress().phase,
            GenerationRepairWorkspacePhase::BuildingFiles
                | GenerationRepairWorkspacePhase::VerifyingGeneration
                | GenerationRepairWorkspacePhase::ReadyToPublish
        ) {
            return Err(conflict(
                "repair workspace cannot prepare publication from its current phase",
            ));
        }

        self.begin_generation_verification()?;
        let semantic_receipt = self.require_semantic_receipt(verifier)?;
        let manifest_bytes =
            bounded_json::serialize(self.source_manifest(), self.config.max_manifest_bytes)
                .map_err(|value| limit(format!("repair manifest encoding failed: {value}")))?;
        if manifest_bytes.len() as u64 != self.execution_plan().manifest_document_bytes {
            return Err(invalid(
                "repair manifest bytes differ from the admitted execution plan",
            ));
        }
        install_manifest(self, &manifest_bytes)?;
        self.verify_current_attempt_coverage()?;
        validate_namespace(self)?;

        if self.progress().phase == GenerationRepairWorkspacePhase::VerifyingGeneration {
            let next = self.ledger.ready_to_publish_successor(
                self.logical_plan(),
                self.source_manifest(),
                self.execution_plan(),
            )?;
            self.commit_ledger(next)?;
        }
        validate_namespace(self)?;
        self.admission.check_deadline()?;
        let journal = super::repair_publish_journal::initialize_sealed_journal(
            self,
            Digest::blake3(&manifest_bytes),
            &semantic_receipt,
            hooks,
        )?;
        Ok(GenerationRepairPreparationReceipt {
            execution_digest: self.execution_plan().execution_digest.clone(),
            generation_digest: self.source_manifest().generation_digest.clone(),
            manifest_document_digest: Digest::blake3(&manifest_bytes),
            semantic_receipt,
            ledger_sequence: self.sequence(),
            publication_journal_digest: journal.bootstrap_digest,
            publication_journal_sequence: journal.sequence,
        })
    }

    fn require_semantic_receipt(
        &mut self,
        verifier: &dyn GenerationRepairSemanticVerifier,
    ) -> Result<GenerationRepairSemanticReceipt> {
        if let Some(receipt) = self.semantic_receipt.clone() {
            let namespace_before = candidate_namespace_identity(self)?;
            let actual_profile = verifier.profile()?;
            actual_profile.validate()?;
            let namespace_after = candidate_namespace_identity(self)?;
            if namespace_before != namespace_after {
                return Err(conflict(
                    "repair semantic verifier changed the candidate namespace",
                ));
            }
            if actual_profile != self.execution_plan().semantic_profile {
                return Err(conflict(
                    "repair semantic verifier profile differs from admission",
                ));
            }
            let request = GenerationRepairSemanticRequest {
                candidate_root: &self.path,
                source_manifest: self.source_manifest(),
                execution_digest: &self.execution_plan().execution_digest,
                profile: &self.execution_plan().semantic_profile,
                deadline: self.admission.deadline(),
                memory: &self.admission.semantic_memory,
            };
            receipt.validate_against(&request)?;
            self.verify_current_attempt_coverage()?;
            return Ok(receipt);
        }
        self.verify_generation_semantics(verifier)
    }
}

impl LocalGenerationStore {
    pub fn publish_generation_repair(
        &mut self,
        workspace: GenerationRepairWorkspace,
        verifier: &dyn GenerationRepairSemanticVerifier,
    ) -> Result<GenerationRepairPublicationReceipt> {
        self.publish_generation_repair_inner(workspace, verifier, RepairPublicationHooks::default())
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn publish_generation_repair_with_faults(
        &mut self,
        workspace: GenerationRepairWorkspace,
        verifier: &dyn GenerationRepairSemanticVerifier,
        controller: crate::RepairPublicationFaultController,
    ) -> Result<GenerationRepairPublicationReceipt> {
        self.publish_generation_repair_inner(
            workspace,
            verifier,
            RepairPublicationHooks { controller },
        )
    }

    fn publish_generation_repair_inner(
        &mut self,
        mut workspace: GenerationRepairWorkspace,
        verifier: &dyn GenerationRepairSemanticVerifier,
        hooks: RepairPublicationHooks,
    ) -> Result<GenerationRepairPublicationReceipt> {
        self.require_healthy()?;
        require_workspace_owner(self, &workspace)?;
        // A panic can unwind through any injected or semantic boundary. Fence
        // before the first fallible publication preparation so a caught unwind
        // cannot continue through a handle whose durable phase is uncertain.
        self.publication_healthy = false;
        let preparation = match workspace.prepare_generation_publication_inner(verifier, &hooks) {
            Ok(value) => value,
            Err(value) if workspace.poisoned => {
                return Err(super::publication_uncertain(value));
            }
            Err(value) => {
                self.publication_healthy = true;
                return Err(value);
            }
        };
        workspace.verify_current_attempt_coverage()?;
        let namespace_before = candidate_namespace_identity(&workspace)?;
        let previous_generation_name = workspace.basis.manifest.generation_name()?;
        let target_generation_name = workspace.source_manifest().generation_name()?;
        let source_manifest = workspace.source_manifest().clone();
        let execution = workspace.execution_plan().clone();
        let coverage = workspace.attempt_coverage.clone().ok_or_else(|| {
            conflict("repair publication attempt coverage disappeared before commit")
        })?;
        let candidate_path = workspace.path.clone();
        let control_path = workspace.control.clone();
        let final_path = self.generations.join(&target_generation_name);
        let journal_digest = preparation.publication_journal_digest.clone();
        let mut semantic_receipt = preparation.semantic_receipt;
        workspace.verify_current_attempt_coverage()?;
        if candidate_namespace_identity(&workspace)? != namespace_before {
            return Err(conflict(
                "repair candidate namespace changed before publication commit",
            ));
        }

        // Removing repair-control makes the candidate no longer reopenable as
        // a workspace. The store has remained fenced since preparation began.
        let publication = (|| {
            io::remove_directory_all(&control_path, &self.governor, self.context)?;
            hooks.hit(RepairPublicationFaultPoint::ControlDirectoryRemoved)?;
            io::sync_directory(&candidate_path, &self.governor, self.context)?;
            hooks.hit(RepairPublicationFaultPoint::CandidateDirectorySynced)?;
            let control_removed = advance_journal(
                &self.staging,
                &execution,
                &journal_digest,
                RepairPublicationPhase::Sealed,
                &self.governor,
                self.context,
                self.config,
                &hooks,
            )?;

            if io::rename_no_replace(&candidate_path, &final_path, &self.governor, self.context)? {
                hooks.hit(RepairPublicationFaultPoint::GenerationRenamed)?;
                io::sync_directory(&self.generations, &self.governor, self.context)?;
                hooks.hit(RepairPublicationFaultPoint::GenerationsDirectorySynced)?;
                validate_moved_generation(
                    self,
                    &final_path,
                    &target_generation_name,
                    &source_manifest,
                    &execution.execution_digest,
                    &coverage,
                )?;
            } else {
                semantic_receipt = validate_existing_target(
                    self,
                    &final_path,
                    &target_generation_name,
                    &source_manifest,
                    &execution.execution_digest,
                    &execution.semantic_profile,
                    verifier,
                    workspace.admission.deadline(),
                    &workspace.admission.semantic_memory,
                )?;
                io::remove_directory_all(&candidate_path, &self.governor, self.context)?;
                hooks.hit(RepairPublicationFaultPoint::CollisionCandidateRemoved)?;
                io::sync_directory(&self.staging, &self.governor, self.context)?;
                hooks.hit(RepairPublicationFaultPoint::CollisionStagingDirectorySynced)?;
            }
            let generation_moved = advance_journal(
                &self.staging,
                &execution,
                &journal_digest,
                RepairPublicationPhase::ControlRemoved,
                &self.governor,
                self.context,
                self.config,
                &hooks,
            )?;

            let current =
                current_generation_name(&self.root, &self.governor, self.context, self.config)?
                    .ok_or_else(|| conflict("repair publication CURRENT is absent"))?;
            if current == previous_generation_name {
                hooks.hit(RepairPublicationFaultPoint::BeforeCurrentPublish)?;
                self.publish_current(&target_generation_name)?;
                // The shared CURRENT primitive marks an ordinary publication
                // healthy after root sync. Repair still owes its journal fact,
                // so restore the fence before any hook can unwind.
                self.publication_healthy = false;
                hooks.hit(RepairPublicationFaultPoint::CurrentPublished)?;
            } else if current != target_generation_name {
                return Err(conflict(
                    "repair publication CURRENT is neither basis nor source",
                ));
            }
            // CURRENT may already have named the source on entry. The journal
            // is still one durable fact behind, so keep the repair fence.
            self.publication_healthy = false;
            let current_visible = advance_journal(
                &self.staging,
                &execution,
                &journal_digest,
                RepairPublicationPhase::GenerationMoved,
                &self.governor,
                self.context,
                self.config,
                &hooks,
            )?;
            let installed =
                validate_visible_generation(self, &target_generation_name, &source_manifest)?;
            if current_generation_name(&self.root, &self.governor, self.context, self.config)?
                .as_deref()
                != Some(target_generation_name.as_str())
                || current_visible.phase != RepairPublicationPhase::CurrentVisible
                || current_visible.sequence != generation_moved.sequence + 1
                || generation_moved.sequence != control_removed.sequence + 1
            {
                return Err(conflict(
                    "repair publication final facts do not match its journal",
                ));
            }
            let mut inspection = inspect_journal(
                &self.staging,
                &execution.execution_digest,
                &self.governor,
                self.context,
                self.config,
            )?;
            inspection.observed_phase = validate_journal_filesystem_facts(self, &inspection)?;
            let audit = repair_publish_audit::confirm_and_reclaim(
                self,
                &inspection,
                &previous_generation_name,
                &hooks,
            )?;
            Ok(GenerationRepairPublicationReceipt {
                previous_generation_name,
                installed,
                semantic_receipt,
                publication_journal_digest: journal_digest,
                publication_journal_sequence: current_visible.sequence,
                publication_audit_digest: audit.audit_digest().clone(),
                publication_audit_sequence: audit.sequence(),
            })
        })();
        match publication {
            Ok(receipt) => {
                self.publication_healthy = true;
                Ok(receipt)
            }
            Err(value) => {
                self.publication_healthy = false;
                Err(super::publication_uncertain(value))
            }
        }
    }

    pub fn recover_generation_repair_publication(
        &mut self,
        execution_digest: &Digest,
        verifier: &dyn GenerationRepairSemanticVerifier,
        memory: &SharedMemoryBudget,
    ) -> Result<GenerationRepairPublicationReceipt> {
        self.recover_generation_repair_publication_inner(
            execution_digest,
            verifier,
            memory,
            RepairPublicationHooks::default(),
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn recover_generation_repair_publication_with_faults(
        &mut self,
        execution_digest: &Digest,
        verifier: &dyn GenerationRepairSemanticVerifier,
        memory: &SharedMemoryBudget,
        controller: crate::RepairPublicationFaultController,
    ) -> Result<GenerationRepairPublicationReceipt> {
        self.recover_generation_repair_publication_inner(
            execution_digest,
            verifier,
            memory,
            RepairPublicationHooks { controller },
        )
    }

    fn recover_generation_repair_publication_inner(
        &mut self,
        execution_digest: &Digest,
        verifier: &dyn GenerationRepairSemanticVerifier,
        memory: &SharedMemoryBudget,
        hooks: RepairPublicationHooks,
    ) -> Result<GenerationRepairPublicationReceipt> {
        self.require_healthy()?;
        let journal_path =
            super::repair_publish_journal::journal_path(&self.staging, execution_digest)?;
        if !io::path_exists(&journal_path, &self.governor, self.context)? {
            return self.recover_audited_generation_repair_publication(
                execution_digest,
                verifier,
                memory,
            );
        }
        let mut inspection = inspect_journal(
            &self.staging,
            execution_digest,
            &self.governor,
            self.context,
            self.config,
        )?;
        inspection.observed_phase = validate_journal_filesystem_facts(self, &inspection)?;
        if matches!(
            inspection.observed_phase,
            RepairPublicationPhase::Prepared | RepairPublicationPhase::Sealed
        ) {
            let workspace = self.resume_generation_repair_workspace(execution_digest, memory)?;
            return self.publish_generation_repair_inner(workspace, verifier, hooks);
        }

        let prepaid_memory = memory
            .reserve(inspection.resident_bytes()?)?
            .into_prepaid_budget();
        let deadline = Deadline::after(std::time::Duration::from_millis(
            inspection.deadline_millis(),
        ));
        deadline.check()?;
        let profile = verifier.profile()?;
        profile.validate()?;
        if profile.profile_digest != *inspection.semantic_profile_digest() {
            return Err(conflict(
                "repair recovery semantic profile differs from its journal",
            ));
        }
        let semantic_limit = usize::try_from(profile.limits.maximum_resident_bytes)
            .map_err(|_| limit("repair recovery semantic memory exceeds address space"))?;
        if semantic_limit > prepaid_memory.usage().limit {
            return Err(limit(
                "repair recovery semantic memory exceeds its prepaid admission",
            ));
        }
        let semantic_memory = prepaid_memory.child(semantic_limit);
        let _capacity = if inspection.observed_phase == RepairPublicationPhase::CurrentVisible {
            None
        } else {
            Some(self.reserve_current_capacity()?)
        };
        let source = source_manifest_for_inspection(self, &inspection)?;
        let source_root = inspection.source_root(self)?;
        let verified_identity =
            verify_generation_content_once(self, &source_root, &source, execution_digest)?;
        let request = GenerationRepairSemanticRequest {
            candidate_root: &source_root,
            source_manifest: &source,
            execution_digest,
            profile: &profile,
            deadline,
            memory: &semantic_memory,
        };
        let mut semantic_receipt = verify_repair_semantics(verifier, &request)?;
        let identity_after = generation_namespace_identity(
            &source_root,
            &source,
            execution_digest,
            &self.governor,
            self.context,
            self.config,
        )?;
        if verified_identity != identity_after {
            return Err(conflict(
                "repair recovery semantic verifier changed the generation namespace",
            ));
        }
        deadline.check()?;

        // From the first recovery journal write onward the in-memory phase can
        // no longer authoritatively describe disk. Any error requires reopen.
        self.publication_healthy = false;
        while inspection.phase != inspection.observed_phase {
            inspection = advance_inspected_journal(
                &self.staging,
                &inspection,
                &self.governor,
                self.context,
                self.config,
                &hooks,
            )?;
        }
        let previous_generation_name =
            generation_name_for_digest(self, inspection.basis_generation_digest())?;
        let target_generation_name = inspection.target_generation_name().to_owned();
        let journal_digest = inspection.bootstrap_digest()?;
        let publication = (|| {
            if inspection.phase == RepairPublicationPhase::ControlRemoved {
                let candidate = inspection.source_root(self)?;
                let final_path = self.generations.join(&target_generation_name);
                if io::rename_no_replace(&candidate, &final_path, &self.governor, self.context)? {
                    hooks.hit(RepairPublicationFaultPoint::GenerationRenamed)?;
                    io::sync_directory(&self.generations, &self.governor, self.context)?;
                    hooks.hit(RepairPublicationFaultPoint::GenerationsDirectorySynced)?;
                    require_canonical_manifest_at(self, &final_path, &source)?;
                    inventory::verify_namespace(
                        &final_path,
                        &source,
                        &self.governor,
                        self.context,
                        self.config,
                    )?;
                } else {
                    semantic_receipt = validate_existing_target(
                        self,
                        &final_path,
                        &target_generation_name,
                        &source,
                        // Recovery needs only the request identity. The
                        // verifier has already proved the journal-bound
                        // profile; validate the collision through a local
                        // request instead of reconstructing a removed plan.
                        execution_digest,
                        &profile,
                        verifier,
                        deadline,
                        &semantic_memory,
                    )?;
                    io::remove_directory_all(&candidate, &self.governor, self.context)?;
                    hooks.hit(RepairPublicationFaultPoint::CollisionCandidateRemoved)?;
                    io::sync_directory(&self.staging, &self.governor, self.context)?;
                    hooks.hit(RepairPublicationFaultPoint::CollisionStagingDirectorySynced)?;
                }
                inspection.observed_phase = RepairPublicationPhase::GenerationMoved;
                inspection = advance_inspected_journal(
                    &self.staging,
                    &inspection,
                    &self.governor,
                    self.context,
                    self.config,
                    &hooks,
                )?;
                inspection.observed_phase = RepairPublicationPhase::GenerationMoved;
            }

            if inspection.phase == RepairPublicationPhase::GenerationMoved {
                let current =
                    current_generation_name(&self.root, &self.governor, self.context, self.config)?
                        .ok_or_else(|| conflict("repair recovery CURRENT is absent"))?;
                if current == previous_generation_name {
                    hooks.hit(RepairPublicationFaultPoint::BeforeCurrentPublish)?;
                    self.publish_current(&target_generation_name)?;
                    self.publication_healthy = false;
                    hooks.hit(RepairPublicationFaultPoint::CurrentPublished)?;
                } else if current != target_generation_name {
                    return Err(conflict(
                        "repair recovery CURRENT is neither basis nor source",
                    ));
                }
                self.publication_healthy = false;
                inspection.observed_phase = RepairPublicationPhase::CurrentVisible;
                inspection = advance_inspected_journal(
                    &self.staging,
                    &inspection,
                    &self.governor,
                    self.context,
                    self.config,
                    &hooks,
                )?;
                inspection.observed_phase = RepairPublicationPhase::CurrentVisible;
            }
            let installed = validate_visible_generation(self, &target_generation_name, &source)?;
            if current_generation_name(&self.root, &self.governor, self.context, self.config)?
                .as_deref()
                != Some(target_generation_name.as_str())
                || inspection.phase != RepairPublicationPhase::CurrentVisible
            {
                return Err(conflict(
                    "repair recovery did not converge to a visible generation",
                ));
            }
            let mut terminal = inspect_journal(
                &self.staging,
                execution_digest,
                &self.governor,
                self.context,
                self.config,
            )?;
            terminal.observed_phase = validate_journal_filesystem_facts(self, &terminal)?;
            let audit = repair_publish_audit::confirm_and_reclaim(
                self,
                &terminal,
                &previous_generation_name,
                &hooks,
            )?;
            Ok(GenerationRepairPublicationReceipt {
                previous_generation_name,
                installed,
                semantic_receipt,
                publication_journal_digest: journal_digest,
                publication_journal_sequence: inspection.sequence(),
                publication_audit_digest: audit.audit_digest().clone(),
                publication_audit_sequence: audit.sequence(),
            })
        })();
        match publication {
            Ok(receipt) => {
                self.publication_healthy = true;
                Ok(receipt)
            }
            Err(value) => {
                self.publication_healthy = false;
                Err(super::publication_uncertain(value))
            }
        }
    }

    fn recover_audited_generation_repair_publication(
        &self,
        execution_digest: &Digest,
        verifier: &dyn GenerationRepairSemanticVerifier,
        memory: &SharedMemoryBudget,
    ) -> Result<GenerationRepairPublicationReceipt> {
        let audit = repair_publish_audit::read(self)?.ok_or_else(|| {
            conflict("repair publication journal and latest audit are both absent")
        })?;
        if audit.execution_digest() != execution_digest {
            return Err(conflict(
                "repair publication local idempotency window has advanced",
            ));
        }
        let previous_path = self.generations.join(audit.previous_generation_name());
        if io::path_exists(&previous_path, &self.governor, self.context)? {
            let previous = load_generation_manifest(
                &self.generations,
                audit.previous_generation_name(),
                &self.governor,
                self.context,
                self.config,
            )?;
            if previous.manifest.generation_digest != *audit.basis_generation_digest() {
                return Err(conflict(
                    "audited repair basis generation differs from its terminal record",
                ));
            }
        }
        let source = load_generation_manifest(
            &self.generations,
            audit.target_generation_name(),
            &self.governor,
            self.context,
            self.config,
        )?;
        let manifest_bytes =
            bounded_json::serialize(&source.manifest, self.config.max_manifest_bytes)
                .map_err(|value| limit(format!("repair manifest encoding failed: {value}")))?;
        if source.manifest.generation_digest != *audit.source_generation_digest()
            || source.manifest.receiver_state_digest != *audit.source_receiver_state_digest()
            || Digest::blake3(&manifest_bytes) != *audit.manifest_document_digest()
        {
            return Err(conflict(
                "audited repair generation differs from its terminal record",
            ));
        }
        let profile = verifier.profile()?;
        profile.validate()?;
        if profile.profile_digest != *audit.semantic_profile_digest() {
            return Err(conflict(
                "repair audit semantic profile differs from the verifier",
            ));
        }
        let semantic_limit = usize::try_from(profile.limits.maximum_resident_bytes)
            .map_err(|_| limit("repair audit semantic memory exceeds address space"))?;
        let semantic_memory = memory.reserve(semantic_limit)?.into_prepaid_budget();
        let deadline = Deadline::after(std::time::Duration::from_millis(audit.deadline_millis()));
        deadline.check()?;
        let identity_before =
            verify_generation_content_once(self, &source.path, &source.manifest, execution_digest)?;
        let request = GenerationRepairSemanticRequest {
            candidate_root: &source.path,
            source_manifest: &source.manifest,
            execution_digest,
            profile: &profile,
            deadline,
            memory: &semantic_memory,
        };
        let semantic_receipt = verify_repair_semantics(verifier, &request)?;
        let identity_after = generation_namespace_identity(
            &source.path,
            &source.manifest,
            execution_digest,
            &self.governor,
            self.context,
            self.config,
        )?;
        if identity_before != identity_after {
            return Err(conflict(
                "repair audit semantic verifier changed the generation namespace",
            ));
        }
        deadline.check()?;
        Ok(GenerationRepairPublicationReceipt {
            previous_generation_name: audit.previous_generation_name().to_owned(),
            installed: source,
            semantic_receipt,
            publication_journal_digest: audit.publication_bootstrap_digest().clone(),
            publication_journal_sequence: audit.publication_journal_sequence(),
            publication_audit_digest: audit.audit_digest().clone(),
            publication_audit_sequence: audit.sequence(),
        })
    }
}

fn require_workspace_owner(
    store: &LocalGenerationStore,
    workspace: &GenerationRepairWorkspace,
) -> Result<()> {
    if workspace.admission.root != store.root
        || workspace.path.parent() != Some(store.staging.as_path())
        || workspace.basis.path.parent() != Some(store.generations.as_path())
        || workspace.config != store.config
    {
        return Err(conflict(
            "repair publication workspace belongs to another generation store",
        ));
    }
    workspace.require_execution_basis()?;
    Ok(())
}

fn validate_moved_generation(
    store: &LocalGenerationStore,
    final_path: &Path,
    name: &str,
    source: &crate::ReplicaGenerationManifest,
    execution_digest: &Digest,
    coverage: &super::repair_coverage::RepairAttemptCoverage,
) -> Result<()> {
    let installed = load_generation_manifest(
        &store.generations,
        name,
        &store.governor,
        store.context,
        store.config,
    )?;
    if installed.path != final_path || installed.manifest != *source {
        return Err(conflict(
            "moved repair generation differs from its source manifest",
        ));
    }
    require_canonical_manifest_at(store, final_path, source)?;
    inventory::verify_namespace(
        final_path,
        source,
        &store.governor,
        store.context,
        store.config,
    )?;
    if coverage.execution_digest() != execution_digest {
        return Err(conflict(
            "repair publication coverage belongs to another execution",
        ));
    }
    coverage.verify_current_identities(final_path, source, &store.governor, store.context)
}

#[allow(clippy::too_many_arguments)]
fn validate_existing_target(
    store: &LocalGenerationStore,
    final_path: &Path,
    name: &str,
    source: &crate::ReplicaGenerationManifest,
    execution_digest: &Digest,
    profile: &super::GenerationRepairSemanticProfile,
    verifier: &dyn GenerationRepairSemanticVerifier,
    deadline: cognivium_common::Deadline,
    semantic_memory: &SharedMemoryBudget,
) -> Result<GenerationRepairSemanticReceipt> {
    let before = load_generation_manifest(
        &store.generations,
        name,
        &store.governor,
        store.context,
        store.config,
    )?;
    if before.path != final_path || before.manifest != *source {
        return Err(conflict(
            "repair publication target collides with different content",
        ));
    }
    let verified_identity =
        verify_generation_content_once(store, final_path, source, execution_digest)?;
    let request = GenerationRepairSemanticRequest {
        candidate_root: final_path,
        source_manifest: source,
        execution_digest,
        profile,
        deadline,
        memory: semantic_memory,
    };
    let receipt = verify_repair_semantics(verifier, &request)?;
    let identity_after = generation_namespace_identity(
        final_path,
        source,
        execution_digest,
        &store.governor,
        store.context,
        store.config,
    )?;
    let after = load_generation_manifest(
        &store.generations,
        name,
        &store.governor,
        store.context,
        store.config,
    )?;
    if identity_after != verified_identity || after != before {
        return Err(conflict(
            "repair publication target changed during semantic verification",
        ));
    }
    Ok(receipt)
}

/// Produces one attempt-local full-content proof and binds it to a stable
/// namespace identity. The returned digest is valid only while every named
/// member retains the same file identity; it is deliberately never persisted
/// or reused across a process restart.
fn verify_generation_content_once(
    store: &LocalGenerationStore,
    root: &Path,
    source: &crate::ReplicaGenerationManifest,
    execution_digest: &Digest,
) -> Result<Digest> {
    require_canonical_manifest_at(store, root, source)?;
    let identity_before = generation_namespace_identity(
        root,
        source,
        execution_digest,
        &store.governor,
        store.context,
        store.config,
    )?;
    inventory::verify(
        root,
        source,
        &store.governor,
        store.context,
        store.config,
        store.integrity_runtime.as_ref(),
    )?;
    let identity_after = generation_namespace_identity(
        root,
        source,
        execution_digest,
        &store.governor,
        store.context,
        store.config,
    )?;
    if identity_before != identity_after {
        return Err(conflict(
            "repair generation identity changed during its full content proof",
        ));
    }
    Ok(identity_after)
}

pub(super) fn generation_name_for_digest(
    store: &LocalGenerationStore,
    digest: &Digest,
) -> Result<String> {
    let entries = super::validated_generation_entries(
        &store.generations,
        &store.governor,
        store.context,
        store.config,
    )?;
    let mut found = None;
    for (name, _, _) in entries {
        let installed = load_generation_manifest(
            &store.generations,
            &name,
            &store.governor,
            store.context,
            store.config,
        )?;
        if &installed.manifest.generation_digest == digest && found.replace(name).is_some() {
            return Err(conflict(
                "repair recovery basis digest has multiple generation names",
            ));
        }
    }
    found.ok_or_else(|| conflict("repair recovery basis generation is absent"))
}

fn generation_namespace_identity(
    root: &Path,
    source: &crate::ReplicaGenerationManifest,
    execution_digest: &Digest,
    governor: &cognivium_resource_governor::DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
    config: crate::LocalReplicationConfig,
) -> Result<Digest> {
    inventory::verify_namespace(root, source, governor, context, config)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-published-identity-v1\0");
    update_digest(&mut hasher, execution_digest);
    named_identity(&root.join(GENERATION_FILE), governor, context)?
        .update_attempt_digest(&mut hasher);
    for (ordinal, file) in source.files.iter().enumerate() {
        update_bytes(&mut hasher, file.relative_path.as_bytes());
        named_identity(&root.join(&file.relative_path), governor, context)?
            .update_attempt_digest(&mut hasher);
        if file.merkle.is_some() {
            let sidecar = super::integrity::absolute_sidecar_path(root, ordinal)?;
            update_bytes(
                &mut hasher,
                super::integrity::relative_sidecar_path(ordinal)?.as_bytes(),
            );
            named_identity(&sidecar, governor, context)?.update_attempt_digest(&mut hasher);
        }
    }
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

fn validate_visible_generation(
    store: &LocalGenerationStore,
    name: &str,
    source: &crate::ReplicaGenerationManifest,
) -> Result<InstalledGeneration> {
    let installed = load_generation_manifest(
        &store.generations,
        name,
        &store.governor,
        store.context,
        store.config,
    )?;
    if installed.manifest != *source {
        return Err(conflict(
            "visible repair generation differs from its source manifest",
        ));
    }
    require_canonical_manifest_at(store, &installed.path, source)?;
    inventory::verify_namespace(
        &installed.path,
        source,
        &store.governor,
        store.context,
        store.config,
    )?;
    Ok(installed)
}

fn require_canonical_manifest_at(
    store: &LocalGenerationStore,
    root: &Path,
    source: &crate::ReplicaGenerationManifest,
) -> Result<()> {
    let expected = bounded_json::serialize(source, store.config.max_manifest_bytes)
        .map_err(|value| limit(format!("repair manifest encoding failed: {value}")))?;
    let actual = io::read_bounded(
        &root.join(GENERATION_FILE),
        store.config.max_manifest_bytes,
        "repair published generation manifest",
        &store.governor,
        store.context,
    )?;
    if actual != expected {
        return Err(conflict(
            "repair published generation manifest is not canonical",
        ));
    }
    Ok(())
}

pub(super) fn candidate_namespace_identity(
    workspace: &GenerationRepairWorkspace,
) -> Result<Digest> {
    validate_namespace(workspace)?;
    let maximum_entries = workspace
        .execution_plan()
        .directory_count
        .checked_add(workspace.logical_plan().file_count)
        .and_then(|value| value.checked_add(workspace.source_manifest().integrity_file_count))
        .and_then(|value| value.checked_add(16))
        .ok_or_else(|| limit("repair namespace identity entry bound overflows"))?;
    let mut entries_seen = 0_u64;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-namespace-identity-v1\0");
    update_digest(&mut hasher, &workspace.execution_plan().execution_digest);
    let mut pending = vec![NamespaceMember::Directory {
        path: workspace.path.clone(),
        relative: String::new(),
    }];
    while let Some(member) = pending.pop() {
        workspace.admission.check_deadline()?;
        match member {
            NamespaceMember::Directory { path, relative } => {
                hasher.update(&[1]);
                update_bytes(&mut hasher, relative.as_bytes());
                let mut entries = read_directory(&path, &workspace.governor, workspace.context)?;
                entries.sort_by(|left, right| left.0.cmp(&right.0));
                for (name, path, kind) in entries.into_iter().rev() {
                    entries_seen = entries_seen
                        .checked_add(1)
                        .ok_or_else(|| limit("repair namespace identity count overflows"))?;
                    if entries_seen > maximum_entries {
                        return Err(limit("repair namespace identity exceeds its bound"));
                    }
                    let relative = if relative.is_empty() {
                        name
                    } else {
                        format!("{relative}/{name}")
                    };
                    if kind.is_symlink() || (!kind.is_dir() && !kind.is_file()) {
                        return Err(invalid(
                            "repair namespace identity encountered a special member",
                        ));
                    }
                    pending.push(if kind.is_dir() {
                        NamespaceMember::Directory { path, relative }
                    } else {
                        NamespaceMember::File { path, relative }
                    });
                }
            }
            NamespaceMember::File { path, relative } => {
                hasher.update(&[2]);
                update_bytes(&mut hasher, relative.as_bytes());
                named_identity(&path, &workspace.governor, workspace.context)?
                    .update_attempt_digest(&mut hasher);
            }
        }
    }
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

enum NamespaceMember {
    Directory { path: PathBuf, relative: String },
    File { path: PathBuf, relative: String },
}

fn install_manifest(workspace: &GenerationRepairWorkspace, expected: &[u8]) -> Result<()> {
    let final_path = workspace.path.join(GENERATION_FILE);
    let next_path = workspace.path.join(REPAIR_MANIFEST_NEXT_FILE);
    let final_exists = io::path_exists(&final_path, &workspace.governor, workspace.context)?;
    let next_exists = io::path_exists(&next_path, &workspace.governor, workspace.context)?;
    if final_exists && next_exists {
        return Err(invalid("repair manifest final and pending members coexist"));
    }
    if final_exists {
        require_exact_manifest(workspace, &final_path, expected)?;
        io::sync_directory(&workspace.path, &workspace.governor, workspace.context)?;
        workspace
            .hooks
            .hit(RepairWorkspaceFaultPoint::ManifestDirectorySynced)?;
        return Ok(());
    }
    if next_exists {
        let actual = io::read_bounded(
            &next_path,
            workspace.execution_plan().manifest_document_bytes,
            "repair pending generation manifest",
            &workspace.governor,
            workspace.context,
        )?;
        if actual != expected {
            io::remove_file(&next_path, &workspace.governor, workspace.context)?;
            io::sync_directory(&workspace.path, &workspace.governor, workspace.context)?;
        }
    }
    if !io::path_exists(&next_path, &workspace.governor, workspace.context)? {
        let mut file = io::create_new_file(&next_path, &workspace.governor, workspace.context)?;
        workspace
            .hooks
            .hit(RepairWorkspaceFaultPoint::ManifestNextCreated)?;
        io::write_bytes(&mut file, expected, &workspace.governor, workspace.context)?;
        workspace
            .hooks
            .hit(RepairWorkspaceFaultPoint::ManifestNextWritten)?;
        io::sync_file(&file, &workspace.governor, workspace.context)?;
        workspace
            .hooks
            .hit(RepairWorkspaceFaultPoint::ManifestNextSynced)?;
        drop(file);
    }
    require_exact_manifest(workspace, &next_path, expected)?;
    if !io::rename_no_replace(
        &next_path,
        &final_path,
        &workspace.governor,
        workspace.context,
    )? {
        return Err(conflict(
            "repair generation manifest was concurrently installed",
        ));
    }
    workspace
        .hooks
        .hit(RepairWorkspaceFaultPoint::ManifestInstalled)?;
    io::sync_directory(&workspace.path, &workspace.governor, workspace.context)?;
    workspace
        .hooks
        .hit(RepairWorkspaceFaultPoint::ManifestDirectorySynced)?;
    require_exact_manifest(workspace, &final_path, expected)
}

fn require_exact_manifest(
    workspace: &GenerationRepairWorkspace,
    path: &Path,
    expected: &[u8],
) -> Result<()> {
    let actual = io::read_bounded(
        path,
        workspace.execution_plan().manifest_document_bytes,
        "repair generation manifest",
        &workspace.governor,
        workspace.context,
    )?;
    if actual != expected {
        return Err(invalid(
            "repair generation manifest differs from its source document",
        ));
    }
    let file = io::open_regular(path, &workspace.governor, workspace.context)?;
    io::sync_file(&file, &workspace.governor, workspace.context)
}

fn validate_namespace(workspace: &GenerationRepairWorkspace) -> Result<()> {
    validate_repair_namespace(
        &workspace.path,
        &workspace.control,
        workspace.logical_plan(),
        workspace.source_manifest(),
        workspace.execution_plan(),
        &workspace.ledger,
        &workspace.governor,
        workspace.context,
        workspace.admission.deadline(),
    )
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_bytes(hasher, digest.algorithm.as_bytes());
    update_bytes(hasher, digest.value.as_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn invalid(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_PUBLICATION_INVALID", message)
}

fn conflict(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_PUBLICATION_CONFLICT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_PUBLICATION_LIMIT", message)
}
