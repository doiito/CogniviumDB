use std::path::Path;

use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{
    GenerationRepairFileAction, GenerationRepairPlan, ReplicaGenerationManifest, bounded_json,
    error, io,
};

use super::{
    GENERATION_FILE, GenerationRepairExecutionPlan, GenerationRepairExtentIdentity,
    GenerationRepairExtentMember, GenerationRepairExtentRequest, GenerationRepairExtentSource,
    GenerationRepairExtentSourceIdentity, GenerationRepairWorkspace,
    GenerationRepairWorkspacePhase,
    repair_coverage::{RepairAttemptCoverage, VerifiedRepairFileIdentities},
    repair_file::RepairFileRuntime,
    repair_ledger::{RepairLedger, file_coverage_digest, initial_coverage_digest},
    repair_source::GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
    repair_workspace::{CONTRACT_FILE, CONTROL_DIRECTORY, PLAN_FILE, SOURCE_FILE},
};

pub(super) const REPAIR_MANIFEST_NEXT_FILE: &str = "GENERATION.json.next";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationRepairFileExecutionAction {
    ReusedWhole,
    ReplacedWhole,
    PatchedMerkle,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationRepairRangeExecutionReceipt {
    pub source_file_ordinal: u64,
    pub relative_path: String,
    pub range_ordinal: u64,
    pub first_leaf: u64,
    pub end_leaf: u64,
    pub durable_payload_bytes: u64,
    pub proof_digest: Digest,
    pub ledger_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationRepairFileExecutionReceipt {
    pub source_file_ordinal: u64,
    pub relative_path: String,
    pub action: GenerationRepairFileExecutionAction,
    pub durable_payload_bytes: u64,
    pub proof_digest: Digest,
    pub ledger_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GenerationRepairExecutionStep {
    RangeCompleted(GenerationRepairRangeExecutionReceipt),
    FileCompleted(GenerationRepairFileExecutionReceipt),
    AllFilesDurable { ledger_sequence: u64 },
}

impl GenerationRepairWorkspace {
    /// Executes at most one complete file action. The returned file receipt is
    /// issued only after target sync, full readback, parent-directory sync and
    /// a durable ledger checkpoint.
    pub fn execute_next_file(
        &mut self,
        source: &dyn GenerationRepairExtentSource,
    ) -> Result<GenerationRepairExecutionStep> {
        self.require_usable()?;
        self.admission.check_deadline()?;
        self.ensure_building_files()?;

        let current = self.ledger.progress().completed_files;
        if current == self.logical_plan().file_count {
            self.require_execution_basis()?;
            return Ok(GenerationRepairExecutionStep::AllFilesDurable {
                ledger_sequence: self.ledger.sequence(),
            });
        }
        let current_index = usize::try_from(current)
            .map_err(|_| executor_limit("repair file ordinal exceeds usize"))?;
        let file = self
            .logical_plan()
            .files
            .get(current_index)
            .cloned()
            .ok_or_else(|| executor_invalid("repair file prefix exceeds the plan"))?;
        let basis_path = self.require_execution_basis()?.path.clone();
        validate_repair_namespace(
            &self.path,
            &self.control,
            self.logical_plan(),
            self.source_manifest(),
            self.execution_plan(),
            &self.ledger,
            &self.governor,
            self.context,
            self.admission.deadline(),
        )?;
        let runtime = RepairFileRuntime::new(
            &self.governor,
            self.context,
            self.admission.deadline(),
            self.execution_plan().limits.transfer_buffer_bytes,
        )?;
        let (action, proof) = match &file.action {
            GenerationRepairFileAction::ReuseWhole => {
                let basis_identity = file
                    .basis
                    .as_ref()
                    .ok_or_else(|| executor_invalid("repair reuse action has no basis identity"))?;
                if basis_identity.merkle.is_some() {
                    return super::repair_merkle::execute_whole_step(
                        self,
                        &file,
                        source,
                        &basis_path,
                    );
                }
                remove_uncheckpointed_target(self, &file.relative_path)?;
                let proof = runtime.install_reused_flat(
                    &self.path,
                    &basis_path,
                    &file.relative_path,
                    &file.source,
                )?;
                (GenerationRepairFileExecutionAction::ReusedWhole, proof)
            }
            GenerationRepairFileAction::ReplaceWhole => {
                if file.source.merkle.is_some() {
                    return super::repair_merkle::execute_whole_step(
                        self,
                        &file,
                        source,
                        &basis_path,
                    );
                }
                remove_uncheckpointed_target(self, &file.relative_path)?;
                let source_identity = GenerationRepairExtentSourceIdentity::new(
                    self.execution_plan().execution_digest.clone(),
                    self.source_manifest().generation_digest.clone(),
                    self.source_manifest().receiver_state_digest.clone(),
                )?;
                let identity = GenerationRepairExtentIdentity::whole(
                    source_identity,
                    file.source_ordinal,
                    file.relative_path.clone(),
                    file.source.clone(),
                    GenerationRepairExtentMember::Payload,
                )?;
                let request = GenerationRepairExtentRequest::new(
                    identity,
                    self.admission.deadline(),
                    GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
                )?;
                let extent = source.open_extent(&request)?.into_validated(&request)?;
                let proof = runtime.install_replaced_flat(
                    &self.path,
                    &file.relative_path,
                    &file.source,
                    extent,
                )?;
                (GenerationRepairFileExecutionAction::ReplacedWhole, proof)
            }
            GenerationRepairFileAction::PatchMerkleRanges { .. } => {
                return super::repair_merkle::execute_patch_step(self, &file, source, &basis_path);
            }
        };
        let next = self.ledger.file_completed_successor(
            self.logical_plan(),
            self.source_manifest(),
            self.execution_plan(),
            current,
            &proof.proof_digest,
        )?;
        self.commit_ledger(next)?;
        self.record_completed_file(
            current,
            VerifiedRepairFileIdentities {
                payload: proof.target_identity,
                sidecar: None,
            },
        )?;
        self.admission.check_deadline()?;
        Ok(GenerationRepairExecutionStep::FileCompleted(
            GenerationRepairFileExecutionReceipt {
                source_file_ordinal: current,
                relative_path: file.relative_path,
                action,
                durable_payload_bytes: proof.integrity.bytes,
                proof_digest: proof.proof_digest,
                ledger_sequence: self.ledger.sequence(),
            },
        ))
    }

    fn ensure_building_files(&mut self) -> Result<()> {
        match self.ledger.progress().phase {
            GenerationRepairWorkspacePhase::Prepared => {
                let next = self.ledger.building_files_successor(
                    self.logical_plan(),
                    self.source_manifest(),
                    self.execution_plan(),
                )?;
                self.commit_ledger(next)
            }
            GenerationRepairWorkspacePhase::BuildingFiles => Ok(()),
            _ => Err(executor_conflict(
                "repair workspace is not in a file execution phase",
            )),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn validate_repair_namespace(
    workspace_path: &Path,
    control_path: &Path,
    logical: &GenerationRepairPlan,
    source: &ReplicaGenerationManifest,
    execution: &GenerationRepairExecutionPlan,
    ledger: &RepairLedger,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<()> {
    io::require_real_directory(workspace_path, governor, context)?;
    let current = ledger.progress().completed_files;
    let allow_current = ledger.progress().phase == GenerationRepairWorkspacePhase::BuildingFiles
        && current < logical.file_count;
    let merkle_members = u64::try_from(
        logical
            .files
            .iter()
            .filter(|file| file.source.merkle.is_some())
            .count(),
    )
    .map_err(|_| executor_limit("repair Merkle member count exceeds u64"))?;
    let maximum_entries = execution
        .directory_count
        .checked_add(logical.file_count)
        .and_then(|value| value.checked_add(merkle_members))
        .and_then(|value| value.checked_add(8))
        .ok_or_else(|| executor_limit("repair namespace entry bound overflows"))?;
    let mut entries_seen = 0_u64;
    let mut pending = vec![(workspace_path.to_path_buf(), String::new())];
    while let Some((directory, prefix)) = pending.pop() {
        deadline.check()?;
        for (name, path, kind) in super::read_directory(&directory, governor, context)? {
            entries_seen = entries_seen
                .checked_add(1)
                .ok_or_else(|| executor_limit("repair namespace entry count overflows"))?;
            if entries_seen > maximum_entries {
                return Err(executor_invalid(
                    "repair workspace namespace exceeds its planned bound",
                ));
            }
            if prefix.is_empty() && name == CONTROL_DIRECTORY {
                validate_control_directory(control_path, governor, context, &path, kind)?;
                continue;
            }
            if prefix.is_empty()
                && matches!(name.as_str(), GENERATION_FILE | REPAIR_MANIFEST_NEXT_FILE)
            {
                validate_publication_manifest_member(
                    execution,
                    ledger.progress().phase,
                    &name,
                    &path,
                    kind,
                    governor,
                    context,
                )?;
                continue;
            }
            let relative = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            if kind.is_symlink() {
                return Err(executor_invalid(
                    "repair workspace contains a symbolic link",
                ));
            }
            if kind.is_dir() {
                if !allowed_directory(logical, &relative, current, allow_current) {
                    return Err(executor_invalid(
                        "repair workspace contains an unplanned directory",
                    ));
                }
                pending.push((path, relative));
            } else if kind.is_file() {
                validate_repair_member(
                    logical,
                    governor,
                    context,
                    &relative,
                    &path,
                    current,
                    allow_current,
                )?;
            } else {
                return Err(executor_invalid(
                    "repair workspace contains a special member",
                ));
            }
        }
    }
    for (ordinal, file) in logical.files.iter().take(to_usize(current)?).enumerate() {
        let path = workspace_path.join(&file.relative_path);
        if !io::path_exists(&path, governor, context)?
            || io::regular_file_length(&path, governor, context)? != file.source.bytes
        {
            return Err(executor_invalid(
                "repair workspace is missing a completed payload member",
            ));
        }
        if let Some(tree) = &file.source.merkle {
            let sidecar = workspace_path.join(super::integrity::relative_sidecar_path(ordinal)?);
            if !io::path_exists(&sidecar, governor, context)?
                || io::regular_file_length(&sidecar, governor, context)? != tree.sidecar_bytes
            {
                return Err(executor_invalid(
                    "repair workspace is missing a completed sidecar member",
                ));
            }
        }
    }
    let final_path = workspace_path.join(GENERATION_FILE);
    let next_path = workspace_path.join(REPAIR_MANIFEST_NEXT_FILE);
    let final_exists = io::path_exists(&final_path, governor, context)?;
    let next_exists = io::path_exists(&next_path, governor, context)?;
    if final_exists && next_exists {
        return Err(executor_invalid(
            "repair workspace manifest final and pending members coexist",
        ));
    }
    if ledger.progress().phase == GenerationRepairWorkspacePhase::ReadyToPublish {
        if !final_exists || next_exists {
            return Err(executor_invalid(
                "ready repair workspace has an incomplete manifest publication",
            ));
        }
        let expected =
            bounded_json::serialize(source, execution.environment.maximum_manifest_bytes).map_err(
                |value| executor_limit(format!("repair source manifest encoding failed: {value}")),
            )?;
        let actual = io::read_bounded(
            &final_path,
            execution.manifest_document_bytes,
            "ready repair generation manifest",
            governor,
            context,
        )?;
        if actual != expected {
            return Err(executor_invalid(
                "ready repair generation manifest differs from its source",
            ));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_publication_manifest_member(
    execution: &GenerationRepairExecutionPlan,
    phase: GenerationRepairWorkspacePhase,
    name: &str,
    path: &Path,
    kind: std::fs::FileType,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    if !matches!(
        phase,
        GenerationRepairWorkspacePhase::VerifyingGeneration
            | GenerationRepairWorkspacePhase::ReadyToPublish
    ) || !kind.is_file()
        || kind.is_symlink()
    {
        return Err(executor_invalid(
            "repair workspace contains an unexpected manifest member",
        ));
    }
    let length = io::regular_file_length(path, governor, context)?;
    if (name == GENERATION_FILE && length != execution.manifest_document_bytes)
        || (name == REPAIR_MANIFEST_NEXT_FILE
            && (phase != GenerationRepairWorkspacePhase::VerifyingGeneration
                || length > execution.manifest_document_bytes))
    {
        return Err(executor_invalid(
            "repair workspace manifest member length is invalid",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn verify_completed_prefix(
    workspace_path: &Path,
    basis_path: &Path,
    basis_manifest: &crate::ReplicaGenerationManifest,
    source_manifest: &crate::ReplicaGenerationManifest,
    logical: &GenerationRepairPlan,
    execution: &GenerationRepairExecutionPlan,
    ledger: &RepairLedger,
    integrity_runtime: Option<&crate::GenerationIntegrityRuntime>,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
) -> Result<RepairAttemptCoverage> {
    let runtime = RepairFileRuntime::new(
        governor,
        context,
        deadline,
        execution.limits.transfer_buffer_bytes,
    )?;
    let mut coverage = initial_coverage_digest(
        &logical.basis.generation_digest,
        &logical.source.generation_digest,
        &execution.execution_digest,
    );
    let mut attempt =
        RepairAttemptCoverage::initial(logical, source_manifest, &execution.execution_digest)?;
    let mut completed_range_prefix = 0_u64;
    for (ordinal, file) in logical
        .files
        .iter()
        .take(to_usize(ledger.progress().completed_files)?)
        .enumerate()
    {
        if file.source.merkle.is_some() {
            let runtime = integrity_runtime.ok_or_else(|| {
                error(
                    "REPLICA_INTEGRITY_RUNTIME_REQUIRED",
                    "Merkle repair recovery requires an integrity runtime",
                )
            })?;
            let identities = if let GenerationRepairFileAction::PatchMerkleRanges {
                difference_report,
                ..
            } = &file.action
            {
                let recovered = super::repair_merkle::recover_patch_prefix(
                    workspace_path,
                    basis_path,
                    basis_manifest,
                    source_manifest,
                    execution,
                    file,
                    difference_report.ranges.len() as u64,
                    true,
                    &coverage,
                    runtime,
                    governor,
                    context,
                    deadline,
                )?;
                coverage = recovered.coverage;
                completed_range_prefix = completed_range_prefix
                    .checked_add(difference_report.ranges.len() as u64)
                    .ok_or_else(|| executor_limit("repair completed range prefix overflows"))?;
                recovered.completed_file_identities.ok_or_else(|| {
                    executor_invalid("completed Merkle patch recovery has no frozen identities")
                })?
            } else {
                let recovered = super::repair_merkle::recover_whole_file(
                    workspace_path,
                    source_manifest,
                    execution,
                    file,
                    &coverage,
                    runtime,
                    governor,
                    context,
                    deadline,
                )?;
                coverage = recovered.coverage;
                recovered.identities
            };
            attempt.advance_file(
                workspace_path,
                source_manifest,
                file.source_ordinal,
                completed_range_prefix,
                &coverage,
                identities,
                governor,
                context,
            )?;
            continue;
        }
        let proof = match &file.action {
            GenerationRepairFileAction::ReuseWhole => runtime.verify_completed_reused_flat(
                workspace_path,
                &file.relative_path,
                &file.source,
            )?,
            GenerationRepairFileAction::ReplaceWhole => runtime.verify_completed_replaced_flat(
                workspace_path,
                &file.relative_path,
                &file.source,
            )?,
            GenerationRepairFileAction::PatchMerkleRanges { .. } => {
                return Err(unsupported(
                    "Merkle range completed-prefix recovery is not implemented",
                ));
            }
        };
        let ordinal = u64::try_from(ordinal)
            .map_err(|_| executor_limit("repair completed ordinal exceeds u64"))?;
        coverage = file_coverage_digest(
            &coverage,
            &execution.execution_digest,
            ordinal,
            file.source.bytes,
            &file.source.file_digest,
            &proof.proof_digest,
        );
        attempt.advance_file(
            workspace_path,
            source_manifest,
            ordinal,
            completed_range_prefix,
            &coverage,
            VerifiedRepairFileIdentities {
                payload: proof.target_identity,
                sidecar: None,
            },
            governor,
            context,
        )?;
    }
    let completed_files = ledger.progress().completed_files;
    if completed_files < logical.file_count {
        let current = logical
            .files
            .get(to_usize(completed_files)?)
            .ok_or_else(|| executor_invalid("repair current file exceeds its plan"))?;
        let current_ranges = ledger
            .progress()
            .completed_ranges
            .checked_sub(completed_range_prefix)
            .ok_or_else(|| executor_invalid("repair range prefix precedes completed files"))?;
        if current_ranges != 0 {
            if !matches!(
                current.action,
                GenerationRepairFileAction::PatchMerkleRanges { .. }
            ) {
                return Err(executor_invalid(
                    "repair flat current file has a range prefix",
                ));
            }
            let runtime = integrity_runtime.ok_or_else(|| {
                error(
                    "REPLICA_INTEGRITY_RUNTIME_REQUIRED",
                    "Merkle repair recovery requires an integrity runtime",
                )
            })?;
            coverage = super::repair_merkle::recover_patch_prefix(
                workspace_path,
                basis_path,
                basis_manifest,
                source_manifest,
                execution,
                current,
                current_ranges,
                false,
                &coverage,
                runtime,
                governor,
                context,
                deadline,
            )?
            .coverage;
        }
    }
    if coverage != ledger.progress().coverage_digest {
        return Err(executor_invalid(
            "repair completed file coverage differs from its ledger",
        ));
    }
    Ok(attempt)
}

fn validate_control_directory(
    control_path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    path: &Path,
    kind: std::fs::FileType,
) -> Result<()> {
    if !kind.is_dir() || kind.is_symlink() || path != control_path {
        return Err(executor_invalid(
            "repair workspace control entry is not its real directory",
        ));
    }
    let mut seen = 0_u8;
    for (name, _, kind) in super::read_directory(path, governor, context)? {
        let member = match name.as_str() {
            CONTRACT_FILE => 1,
            PLAN_FILE => 2,
            SOURCE_FILE => 4,
            "LEDGER-0.json" => 8,
            "LEDGER-1.json" => 16,
            _ => 0,
        };
        if member == 0 || !kind.is_file() || kind.is_symlink() || seen & member != 0 {
            return Err(executor_invalid(
                "repair workspace control directory is not canonical",
            ));
        }
        seen |= member;
    }
    let required = 1 | 2 | 4;
    let ledgers = 8 | 16;
    if seen & required != required || seen & ledgers == 0 {
        return Err(executor_invalid(
            "repair workspace control directory is incomplete",
        ));
    }
    Ok(())
}

fn allowed_directory(
    logical: &GenerationRepairPlan,
    directory: &str,
    current: u64,
    allow_current: bool,
) -> bool {
    let prefix = format!("{directory}/");
    let count = current.saturating_add(u64::from(allow_current));
    let count = to_usize(count).unwrap_or(usize::MAX);
    logical
        .files
        .iter()
        .take(count)
        .any(|file| file.relative_path.starts_with(&prefix))
        || logical
            .files
            .iter()
            .take(count)
            .enumerate()
            .any(|(ordinal, file)| {
                file.source.merkle.is_some()
                    && super::integrity::relative_sidecar_path(ordinal)
                        .is_ok_and(|path| path.starts_with(&prefix))
            })
}

fn validate_repair_member(
    logical: &GenerationRepairPlan,
    governor: &DeviceIoGovernor,
    context: IoContext,
    relative: &str,
    path: &Path,
    current: u64,
    allow_current: bool,
) -> Result<()> {
    let files = &logical.files;
    let (ordinal, sidecar) = match files
        .binary_search_by(|file| file.relative_path.as_str().cmp(relative))
    {
        Ok(ordinal) => (ordinal, false),
        Err(_) => {
            let Some((ordinal, _)) = files.iter().enumerate().find(|(ordinal, file)| {
                file.source.merkle.is_some()
                    && super::integrity::relative_sidecar_path(*ordinal).as_deref() == Ok(relative)
            }) else {
                return Err(executor_invalid(
                    "repair workspace contains an unplanned file",
                ));
            };
            (ordinal, true)
        }
    };
    let ordinal = u64::try_from(ordinal)
        .map_err(|_| executor_limit("repair workspace file ordinal exceeds u64"))?;
    let file = &files[to_usize(ordinal)?];
    if ordinal > current || (ordinal == current && !allow_current) {
        return Err(executor_invalid(
            "repair workspace contains a future or unsupported file",
        ));
    }
    let length = io::regular_file_length(path, governor, context)?;
    let expected = if sidecar {
        file.source
            .merkle
            .as_ref()
            .ok_or_else(|| executor_invalid("repair sidecar has no tree identity"))?
            .sidecar_bytes
    } else {
        file.source.bytes
    };
    if (ordinal < current && length != expected) || (ordinal == current && length > expected) {
        return Err(executor_invalid(
            "repair workspace flat member length is invalid",
        ));
    }
    Ok(())
}

fn remove_uncheckpointed_target(
    workspace: &GenerationRepairWorkspace,
    relative_path: &str,
) -> Result<()> {
    let target = workspace.path.join(relative_path);
    if !io::path_exists(&target, &workspace.governor, workspace.context)? {
        return Ok(());
    }
    let file = io::open_regular(&target, &workspace.governor, workspace.context)?;
    drop(file);
    io::remove_file(&target, &workspace.governor, workspace.context)?;
    let parent = target
        .parent()
        .ok_or_else(|| executor_invalid("repair target has no parent"))?;
    io::sync_directory(parent, &workspace.governor, workspace.context)
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| executor_limit("repair ordinal exceeds usize"))
}

fn executor_invalid(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_EXECUTOR_INVALID", message)
}

fn executor_conflict(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_EXECUTOR_CONFLICT", message)
}

fn executor_limit(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_EXECUTOR_LIMIT", message)
}

fn unsupported(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_EXECUTOR_UNSUPPORTED", message)
}
