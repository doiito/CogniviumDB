use std::path::{Path, PathBuf};

use crate::{bounded_json, error, faults::RepairWorkspaceFaultPoint, io};
use cognivium_common::{Digest, Result, StableError};

use super::{
    GENERATION_FILE, GenerationRepairSemanticReceipt, GenerationRepairSemanticRequest,
    GenerationRepairSemanticVerifier, GenerationRepairWorkspace, GenerationRepairWorkspacePhase,
    file_identity::named_identity,
    read_directory,
    repair_executor::{REPAIR_MANIFEST_NEXT_FILE, validate_repair_namespace},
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

impl GenerationRepairWorkspace {
    pub fn prepare_generation_publication(
        &mut self,
        verifier: &dyn GenerationRepairSemanticVerifier,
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
            };
            receipt.validate_against(&request)?;
            self.verify_current_attempt_coverage()?;
            return Ok(receipt);
        }
        self.verify_generation_semantics(verifier)
    }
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
