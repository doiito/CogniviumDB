use std::path::Path;

use cognivium_common::{Digest, Result, StableError, stream_io::FileIntegrity};
use cognivium_integrity_tree::{
    FullPayloadProof, LeafRange, ProgressiveRangeProof, TreeDifferenceReport, TreeEnvelope,
    TreePageCacheConfig,
};
use cognivium_resource_governor::stream_io::GovernedReader;

use crate::{
    GenerationIntegrityRuntime, GenerationRepairExecutionPlan, GenerationRepairFileAction,
    GenerationRepairFilePlan, ReplicaGenerationManifest, error, io,
};

use super::{
    GenerationRepairExecutionStep, GenerationRepairExtentIdentity, GenerationRepairExtentMember,
    GenerationRepairExtentRequest, GenerationRepairExtentSource,
    GenerationRepairExtentSourceIdentity, GenerationRepairFileExecutionAction,
    GenerationRepairFileExecutionReceipt, GenerationRepairRangeExecutionReceipt,
    GenerationRepairWorkspace,
    file_identity::{open_frozen, require_named_identity, verify_frozen},
    integrity::{OpenedTree, open_tree_paged_admitted_with_deadline, relative_sidecar_path},
    repair_coverage::VerifiedRepairFileIdentities,
    repair_file::RepairFileRuntime,
    repair_ledger::{file_coverage_digest, range_coverage_digest},
    repair_source::GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
};

#[derive(Debug)]
pub(super) struct MerkleRepairSession {
    source_file_ordinal: u64,
    source_sidecar_digest: Digest,
    opened: OpenedTree,
}

pub(super) struct RecoveredMerklePrefix {
    pub(super) coverage: Digest,
    pub(super) completed_file_identities: Option<VerifiedRepairFileIdentities>,
}

pub(super) struct RecoveredMerkleFile {
    pub(super) coverage: Digest,
    pub(super) identities: VerifiedRepairFileIdentities,
}

#[derive(Debug, Clone, Copy)]
enum MerkleFileProofKind {
    Reuse = 1,
    Replace = 2,
    Patch = 3,
}

pub(super) fn execute_whole_step(
    workspace: &mut GenerationRepairWorkspace,
    file: &GenerationRepairFilePlan,
    source: &dyn GenerationRepairExtentSource,
    basis_root: &Path,
) -> Result<GenerationRepairExecutionStep> {
    let (kind, receipt_action) = match file.action {
        GenerationRepairFileAction::ReuseWhole => (
            MerkleFileProofKind::Reuse,
            GenerationRepairFileExecutionAction::ReusedWhole,
        ),
        GenerationRepairFileAction::ReplaceWhole => (
            MerkleFileProofKind::Replace,
            GenerationRepairFileExecutionAction::ReplacedWhole,
        ),
        GenerationRepairFileAction::PatchMerkleRanges { .. } => {
            return Err(invalid(
                "Merkle whole-file executor received a patch action",
            ));
        }
    };
    let runtime = workspace.integrity_runtime.clone().ok_or_else(|| {
        error(
            "REPLICA_INTEGRITY_RUNTIME_REQUIRED",
            "Merkle repair requires an integrity runtime",
        )
    })?;
    workspace.merkle_session = None;
    let sidecar_relative = relative_sidecar_path(to_usize(file.source_ordinal)?)?;
    remove_if_present(workspace, &file.relative_path)?;
    remove_if_present(workspace, &sidecar_relative)?;
    let file_runtime = RepairFileRuntime::new(
        &workspace.governor,
        workspace.context,
        workspace.admission.deadline(),
        workspace.execution_plan().limits.transfer_buffer_bytes,
    )?;
    let source_envelope = manifest_envelope(
        workspace.source_manifest(),
        to_usize(file.source_ordinal)?,
        &file.relative_path,
    )?;

    match kind {
        MerkleFileProofKind::Reuse => {
            let basis = file
                .basis
                .as_ref()
                .ok_or_else(|| invalid("Merkle reuse basis identity is absent"))?;
            file_runtime.install_reused_member(
                &workspace.path,
                basis_root,
                &file.relative_path,
                &FileIntegrity {
                    bytes: basis.bytes,
                    digest: basis.file_digest.clone(),
                },
            )?;
            let basis_ordinal = manifest_file_ordinal(
                &workspace.basis.manifest,
                &file.relative_path,
                "Merkle reuse basis member is absent",
            )?;
            let basis_envelope = manifest_envelope(
                &workspace.basis.manifest,
                basis_ordinal,
                &file.relative_path,
            )?;
            if basis_envelope != source_envelope {
                return Err(invalid("Merkle reuse sidecar differs from the source"));
            }
            file_runtime.install_reused_member_from(
                &workspace.path,
                basis_root,
                &relative_sidecar_path(basis_ordinal)?,
                &sidecar_relative,
                &FileIntegrity {
                    bytes: source_envelope.sidecar_bytes,
                    digest: source_envelope.sidecar_digest.clone(),
                },
            )?;
        }
        MerkleFileProofKind::Replace => {
            let payload_identity = GenerationRepairExtentIdentity::whole(
                source_identity(workspace)?,
                file.source_ordinal,
                file.relative_path.clone(),
                file.source.clone(),
                GenerationRepairExtentMember::Payload,
            )?;
            let payload_request = GenerationRepairExtentRequest::new(
                payload_identity,
                workspace.admission.deadline(),
                GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
            )?;
            let payload_extent = source
                .open_extent(&payload_request)?
                .into_validated(&payload_request)?;
            file_runtime.install_replaced_member(
                &workspace.path,
                &file.relative_path,
                &FileIntegrity {
                    bytes: file.source.bytes,
                    digest: file.source.file_digest.clone(),
                },
                payload_extent,
            )?;
            let sidecar_identity = GenerationRepairExtentIdentity::whole(
                source_identity(workspace)?,
                file.source_ordinal,
                file.relative_path.clone(),
                file.source.clone(),
                GenerationRepairExtentMember::Sidecar,
            )?;
            let sidecar_request = GenerationRepairExtentRequest::new(
                sidecar_identity,
                workspace.admission.deadline(),
                GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
            )?;
            let sidecar_extent = source
                .open_extent(&sidecar_request)?
                .into_validated(&sidecar_request)?;
            file_runtime.install_replaced_member(
                &workspace.path,
                &sidecar_relative,
                &FileIntegrity {
                    bytes: source_envelope.sidecar_bytes,
                    digest: source_envelope.sidecar_digest.clone(),
                },
                sidecar_extent,
            )?;
        }
        MerkleFileProofKind::Patch => unreachable!("patch kind is excluded above"),
    }

    let opened = open_tree_paged_admitted_with_deadline(
        &workspace.path,
        to_usize(file.source_ordinal)?,
        &source_envelope,
        &runtime,
        &workspace.governor,
        workspace.context,
        tree_cache(workspace.execution_plan()),
        workspace.admission.deadline(),
    )?;
    let (proof, identities) = frozen_full_proof(
        &workspace.path,
        file,
        &opened,
        &workspace.governor,
        workspace.context,
        workspace.admission.deadline(),
    )?;
    require_full_proof(&proof, file, &source_envelope)?;
    let proof_digest = full_proof_digest(
        kind,
        &proof.file_digest,
        &proof.root_digest,
        &source_envelope.sidecar_digest,
    );
    let next = workspace.ledger.file_completed_successor(
        workspace.logical_plan(),
        workspace.source_manifest(),
        workspace.execution_plan(),
        file.source_ordinal,
        &proof_digest,
    )?;
    workspace.commit_ledger(next)?;
    workspace.record_completed_file(file.source_ordinal, identities)?;
    Ok(GenerationRepairExecutionStep::FileCompleted(
        GenerationRepairFileExecutionReceipt {
            source_file_ordinal: file.source_ordinal,
            relative_path: file.relative_path.clone(),
            action: receipt_action,
            durable_payload_bytes: file.source.bytes,
            proof_digest,
            ledger_sequence: workspace.sequence(),
        },
    ))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn recover_whole_file(
    workspace_root: &Path,
    source_manifest: &ReplicaGenerationManifest,
    execution: &GenerationRepairExecutionPlan,
    file: &GenerationRepairFilePlan,
    previous_coverage: &Digest,
    runtime: &GenerationIntegrityRuntime,
    governor: &cognivium_resource_governor::DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
    deadline: cognivium_common::Deadline,
) -> Result<RecoveredMerkleFile> {
    let kind = match file.action {
        GenerationRepairFileAction::ReuseWhole => MerkleFileProofKind::Reuse,
        GenerationRepairFileAction::ReplaceWhole => MerkleFileProofKind::Replace,
        GenerationRepairFileAction::PatchMerkleRanges { .. } => {
            return Err(invalid(
                "Merkle whole-file recovery received a patch action",
            ));
        }
    };
    let envelope = manifest_envelope(
        source_manifest,
        to_usize(file.source_ordinal)?,
        &file.relative_path,
    )?;
    let opened = open_tree_paged_admitted_with_deadline(
        workspace_root,
        to_usize(file.source_ordinal)?,
        &envelope,
        runtime,
        governor,
        context,
        tree_cache(execution),
        deadline,
    )?;
    let (proof, identities) =
        frozen_full_proof(workspace_root, file, &opened, governor, context, deadline)?;
    require_full_proof(&proof, file, &envelope)?;
    let proof_digest = full_proof_digest(
        kind,
        &proof.file_digest,
        &proof.root_digest,
        &envelope.sidecar_digest,
    );
    Ok(RecoveredMerkleFile {
        coverage: file_coverage_digest(
            previous_coverage,
            &execution.execution_digest,
            file.source_ordinal,
            file.source.bytes,
            &file.source.file_digest,
            &proof_digest,
        ),
        identities,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn recover_patch_prefix(
    workspace_root: &Path,
    basis_root: &Path,
    basis_manifest: &ReplicaGenerationManifest,
    source_manifest: &ReplicaGenerationManifest,
    execution: &GenerationRepairExecutionPlan,
    file: &GenerationRepairFilePlan,
    completed_ranges: u64,
    file_completed: bool,
    previous_coverage: &Digest,
    runtime: &GenerationIntegrityRuntime,
    governor: &cognivium_resource_governor::DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
    deadline: cognivium_common::Deadline,
) -> Result<RecoveredMerklePrefix> {
    let GenerationRepairFileAction::PatchMerkleRanges {
        difference_report, ..
    } = &file.action
    else {
        return Err(invalid("Merkle recovery received another action"));
    };
    let range_count = u64::try_from(difference_report.ranges.len())
        .map_err(|_| invalid("Merkle recovery range count exceeds u64"))?;
    if completed_ranges > range_count || (file_completed && completed_ranges != range_count) {
        return Err(invalid("Merkle recovery range prefix is inconsistent"));
    }
    if !file_completed && completed_ranges == 0 {
        return Ok(RecoveredMerklePrefix {
            coverage: previous_coverage.clone(),
            completed_file_identities: None,
        });
    }
    let source_envelope = manifest_envelope(
        source_manifest,
        to_usize(file.source_ordinal)?,
        &file.relative_path,
    )?;
    let source_tree = open_tree_paged_admitted_with_deadline(
        workspace_root,
        to_usize(file.source_ordinal)?,
        &source_envelope,
        runtime,
        governor,
        context,
        tree_cache(execution),
        deadline,
    )?;
    let mut coverage = previous_coverage.clone();
    if file_completed || completed_ranges == range_count {
        coverage = verify_completed_ranges(
            workspace_root,
            execution,
            file,
            difference_report,
            completed_ranges,
            &source_envelope,
            &source_tree,
            &coverage,
            governor,
            context,
            deadline,
        )?;
        let (proof, identities) = frozen_full_proof(
            workspace_root,
            file,
            &source_tree,
            governor,
            context,
            deadline,
        )?;
        require_full_proof(&proof, file, &source_envelope)?;
        if file_completed {
            let proof_digest = full_proof_digest(
                MerkleFileProofKind::Patch,
                &proof.file_digest,
                &proof.root_digest,
                &source_envelope.sidecar_digest,
            );
            coverage = file_coverage_digest(
                &coverage,
                &execution.execution_digest,
                file.source_ordinal,
                file.source.bytes,
                &file.source.file_digest,
                &proof_digest,
            );
        }
        return Ok(RecoveredMerklePrefix {
            coverage,
            completed_file_identities: file_completed.then_some(identities),
        });
    }

    coverage = verify_hybrid_partial(
        workspace_root,
        basis_root,
        basis_manifest,
        execution,
        file,
        difference_report,
        completed_ranges,
        &source_envelope,
        source_tree,
        &coverage,
        runtime,
        governor,
        context,
        deadline,
    )?;
    Ok(RecoveredMerklePrefix {
        coverage,
        completed_file_identities: None,
    })
}

pub(super) fn execute_patch_step(
    workspace: &mut GenerationRepairWorkspace,
    file: &GenerationRepairFilePlan,
    source: &dyn GenerationRepairExtentSource,
    basis_root: &Path,
) -> Result<GenerationRepairExecutionStep> {
    let GenerationRepairFileAction::PatchMerkleRanges {
        difference_report, ..
    } = &file.action
    else {
        return Err(invalid("Merkle patch executor received another action"));
    };
    let completed_before = completed_ranges_before(workspace, file.source_ordinal)?;
    let range_ordinal = workspace
        .progress()
        .completed_ranges
        .checked_sub(completed_before)
        .ok_or_else(|| invalid("Merkle range prefix precedes completed files"))?;
    let runtime = workspace.integrity_runtime.clone().ok_or_else(|| {
        error(
            "REPLICA_INTEGRITY_RUNTIME_REQUIRED",
            "Merkle repair requires an integrity runtime",
        )
    })?;
    let file_runtime = RepairFileRuntime::new(
        &workspace.governor,
        workspace.context,
        workspace.admission.deadline(),
        workspace.execution_plan().limits.transfer_buffer_bytes,
    )?;
    let sidecar_relative = relative_sidecar_path(to_usize(file.source_ordinal)?)?;
    if range_ordinal == 0 {
        remove_if_present(workspace, &file.relative_path)?;
        remove_if_present(workspace, &sidecar_relative)?;
        let basis = file
            .basis
            .as_ref()
            .ok_or_else(|| invalid("Merkle patch basis identity is absent"))?;
        file_runtime.install_reused_member(
            &workspace.path,
            basis_root,
            &file.relative_path,
            &FileIntegrity {
                bytes: basis.bytes,
                digest: basis.file_digest.clone(),
            },
        )?;
        workspace
            .hooks
            .hit(crate::faults::RepairWorkspaceFaultPoint::MerkleBasisPayloadDurable)?;
        let source_tree = file
            .source
            .merkle
            .as_ref()
            .ok_or_else(|| invalid("Merkle patch source identity is absent"))?;
        let identity = GenerationRepairExtentIdentity::whole(
            source_identity(workspace)?,
            file.source_ordinal,
            file.relative_path.clone(),
            file.source.clone(),
            GenerationRepairExtentMember::Sidecar,
        )?;
        let request = GenerationRepairExtentRequest::new(
            identity,
            workspace.admission.deadline(),
            GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
        )?;
        let extent = source.open_extent(&request)?.into_validated(&request)?;
        file_runtime.install_replaced_member(
            &workspace.path,
            &sidecar_relative,
            &FileIntegrity {
                bytes: source_tree.sidecar_bytes,
                digest: source_tree.sidecar_digest.clone(),
            },
            extent,
        )?;
        workspace
            .hooks
            .hit(crate::faults::RepairWorkspaceFaultPoint::MerkleSourceSidecarDurable)?;
    }

    let (source_relative_path, envelope) = {
        let source_file = workspace
            .source_manifest()
            .files
            .get(to_usize(file.source_ordinal)?)
            .ok_or_else(|| invalid("Merkle source ordinal exceeds the manifest"))?;
        let envelope = source_file
            .merkle
            .clone()
            .ok_or_else(|| invalid("Merkle source envelope is absent"))?;
        (source_file.relative_path.clone(), envelope)
    };
    if source_relative_path != file.relative_path {
        return Err(invalid("Merkle source ordinal differs from the plan"));
    }
    let session = take_or_open_session(workspace, file.source_ordinal, &envelope, &runtime)?;
    let result = execute_with_tree(
        workspace,
        file,
        difference_report,
        &envelope,
        range_ordinal,
        source,
        &session.opened,
    );
    if matches!(result, Ok(GenerationRepairExecutionStep::RangeCompleted(_))) {
        workspace.merkle_session = Some(session);
    }
    result
}

fn execute_with_tree(
    workspace: &mut GenerationRepairWorkspace,
    file: &GenerationRepairFilePlan,
    difference_report: &cognivium_integrity_tree::TreeDifferenceReport,
    envelope: &cognivium_integrity_tree::TreeEnvelope,
    range_ordinal: u64,
    source: &dyn GenerationRepairExtentSource,
    opened: &OpenedTree,
) -> Result<GenerationRepairExecutionStep> {
    let file_runtime = RepairFileRuntime::new(
        &workspace.governor,
        workspace.context,
        workspace.admission.deadline(),
        workspace.execution_plan().limits.transfer_buffer_bytes,
    )?;
    let range_index = to_usize(range_ordinal)?;
    if let Some(range) = difference_report.ranges.get(range_index) {
        let identity = GenerationRepairExtentIdentity::merkle_range(
            source_identity(workspace)?,
            file.source_ordinal,
            file.relative_path.clone(),
            file.source.clone(),
            range.clone(),
        )?;
        let request = GenerationRepairExtentRequest::new(
            identity.clone(),
            workspace.admission.deadline(),
            GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
        )?;
        let extent = source.open_extent(&request)?.into_validated(&request)?;
        file_runtime.overwrite_replaced_range(
            &workspace.path.join(&file.relative_path),
            identity.offset,
            identity.bytes,
            extent,
            &workspace.hooks,
        )?;
        let payload = io::open_regular(
            &workspace.path.join(&file.relative_path),
            &workspace.governor,
            workspace.context,
        )?;
        let mut payload =
            GovernedReader::new(payload, workspace.governor.clone(), workspace.context);
        let proof = opened
            .index
            .verify_leaf_range_with_deadline(
                &mut payload,
                range.first..range.end,
                identity.bytes,
                workspace.admission.deadline(),
            )
            .map_err(map_integrity)?;
        require_range_proof(&proof, envelope, range, identity.offset, identity.bytes)?;
        workspace
            .hooks
            .hit(crate::faults::RepairWorkspaceFaultPoint::MerkleRangeVerified)?;
        let proof_digest = range_proof_digest(&proof);
        let next = workspace.ledger.range_completed_successor(
            workspace.logical_plan(),
            workspace.source_manifest(),
            workspace.execution_plan(),
            file.source_ordinal,
            range_ordinal,
            &proof_digest,
        )?;
        workspace.commit_ledger(next)?;
        return Ok(GenerationRepairExecutionStep::RangeCompleted(
            GenerationRepairRangeExecutionReceipt {
                source_file_ordinal: file.source_ordinal,
                relative_path: file.relative_path.clone(),
                range_ordinal,
                first_leaf: range.first,
                end_leaf: range.end,
                durable_payload_bytes: identity.bytes,
                proof_digest,
                ledger_sequence: workspace.sequence(),
            },
        ));
    }

    let (proof, identities) = frozen_full_proof(
        &workspace.path,
        file,
        opened,
        &workspace.governor,
        workspace.context,
        workspace.admission.deadline(),
    )?;
    if proof.payload_bytes != file.source.bytes
        || proof.file_digest != file.source.file_digest
        || proof.root_digest != envelope.descriptor.root_digest
        || proof.leaf_count != envelope.descriptor.leaf_count
    {
        return Err(corrupt(
            "Merkle final payload proof differs from the source",
        ));
    }
    workspace
        .hooks
        .hit(crate::faults::RepairWorkspaceFaultPoint::MerkleFileVerified)?;
    let proof_digest = full_proof_digest(
        MerkleFileProofKind::Patch,
        &proof.file_digest,
        &proof.root_digest,
        &envelope.sidecar_digest,
    );
    let next = workspace.ledger.file_completed_successor(
        workspace.logical_plan(),
        workspace.source_manifest(),
        workspace.execution_plan(),
        file.source_ordinal,
        &proof_digest,
    )?;
    workspace.commit_ledger(next)?;
    workspace.record_completed_file(file.source_ordinal, identities)?;
    Ok(GenerationRepairExecutionStep::FileCompleted(
        GenerationRepairFileExecutionReceipt {
            source_file_ordinal: file.source_ordinal,
            relative_path: file.relative_path.clone(),
            action: GenerationRepairFileExecutionAction::PatchedMerkle,
            durable_payload_bytes: file.source.bytes,
            proof_digest,
            ledger_sequence: workspace.sequence(),
        },
    ))
}

fn take_or_open_session(
    workspace: &mut GenerationRepairWorkspace,
    source_file_ordinal: u64,
    envelope: &cognivium_integrity_tree::TreeEnvelope,
    runtime: &crate::GenerationIntegrityRuntime,
) -> Result<MerkleRepairSession> {
    if let Some(session) = workspace.merkle_session.take()
        && session.source_file_ordinal == source_file_ordinal
        && session.source_sidecar_digest == envelope.sidecar_digest
    {
        return Ok(session);
    }
    let opened = open_tree_paged_admitted_with_deadline(
        &workspace.path,
        to_usize(source_file_ordinal)?,
        envelope,
        runtime,
        &workspace.governor,
        workspace.context,
        TreePageCacheConfig {
            page_bytes: workspace.execution_plan().limits.tree_page_bytes,
            slots: workspace.execution_plan().limits.tree_cache_slots,
        },
        workspace.admission.deadline(),
    )?;
    Ok(MerkleRepairSession {
        source_file_ordinal,
        source_sidecar_digest: envelope.sidecar_digest.clone(),
        opened,
    })
}

#[allow(clippy::too_many_arguments)]
fn verify_completed_ranges(
    workspace_root: &Path,
    execution: &GenerationRepairExecutionPlan,
    file: &GenerationRepairFilePlan,
    report: &TreeDifferenceReport,
    completed_ranges: u64,
    source_envelope: &TreeEnvelope,
    source_tree: &OpenedTree,
    previous_coverage: &Digest,
    governor: &cognivium_resource_governor::DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
    deadline: cognivium_common::Deadline,
) -> Result<Digest> {
    let payload = io::open_regular(&workspace_root.join(&file.relative_path), governor, context)?;
    let mut payload = GovernedReader::new(payload, governor.clone(), context);
    let mut coverage = previous_coverage.clone();
    for (range_ordinal, range) in report
        .ranges
        .iter()
        .take(to_usize(completed_ranges)?)
        .enumerate()
    {
        let bytes = leaf_range_bytes(source_envelope, range)?;
        let proof = source_tree
            .index
            .verify_leaf_range_with_deadline(&mut payload, range.first..range.end, bytes, deadline)
            .map_err(map_integrity)?;
        let offset = range_offset(source_envelope, range)?;
        require_range_proof(&proof, source_envelope, range, offset, bytes)?;
        let proof_digest = range_proof_digest(&proof);
        coverage = range_coverage_digest(
            &coverage,
            &execution.execution_digest,
            file.source_ordinal,
            u64::try_from(range_ordinal)
                .map_err(|_| invalid("Merkle recovery range ordinal exceeds u64"))?,
            offset,
            bytes,
            &file.source.file_digest,
            &proof_digest,
        );
    }
    Ok(coverage)
}

#[allow(clippy::too_many_arguments)]
fn verify_hybrid_partial(
    workspace_root: &Path,
    basis_root: &Path,
    basis_manifest: &ReplicaGenerationManifest,
    execution: &GenerationRepairExecutionPlan,
    file: &GenerationRepairFilePlan,
    report: &TreeDifferenceReport,
    completed_ranges: u64,
    source_envelope: &TreeEnvelope,
    source_tree: OpenedTree,
    previous_coverage: &Digest,
    runtime: &GenerationIntegrityRuntime,
    governor: &cognivium_resource_governor::DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
    deadline: cognivium_common::Deadline,
) -> Result<Digest> {
    let completed = to_usize(completed_ranges)?;
    let payload_path = workspace_root.join(&file.relative_path);
    let payload = io::open_regular(&payload_path, governor, context)?;
    let mut payload = GovernedReader::new(payload, governor.clone(), context);
    let mut coverage = previous_coverage.clone();
    let mut cursor = 0_u64;
    for (range_ordinal, range) in report.ranges.iter().enumerate() {
        if cursor < range.first {
            verify_interval(
                &source_tree.index,
                &mut payload,
                source_envelope,
                LeafRange {
                    first: cursor,
                    end: range.first,
                },
                deadline,
            )?;
        }
        if range_ordinal < completed {
            let proof = verify_interval(
                &source_tree.index,
                &mut payload,
                source_envelope,
                range.clone(),
                deadline,
            )?;
            let proof_digest = range_proof_digest(&proof);
            coverage = range_coverage_digest(
                &coverage,
                &execution.execution_digest,
                file.source_ordinal,
                u64::try_from(range_ordinal)
                    .map_err(|_| invalid("Merkle recovery range ordinal exceeds u64"))?,
                proof.verified_offset,
                proof.verified_bytes,
                &file.source.file_digest,
                &proof_digest,
            );
        }
        cursor = range.end;
    }
    if cursor < source_envelope.descriptor.leaf_count {
        verify_interval(
            &source_tree.index,
            &mut payload,
            source_envelope,
            LeafRange {
                first: cursor,
                end: source_envelope.descriptor.leaf_count,
            },
            deadline,
        )?;
    }
    drop(payload);
    drop(source_tree);

    let basis_ordinal = basis_manifest
        .files
        .binary_search_by(|candidate| candidate.relative_path.cmp(&file.relative_path))
        .map_err(|_| invalid("Merkle recovery basis member is absent"))?;
    let basis_envelope = manifest_envelope(basis_manifest, basis_ordinal, &file.relative_path)?;
    let basis_tree = open_tree_paged_admitted_with_deadline(
        basis_root,
        basis_ordinal,
        &basis_envelope,
        runtime,
        governor,
        context,
        tree_cache(execution),
        deadline,
    )?;
    let payload = io::open_regular(&payload_path, governor, context)?;
    let mut payload = GovernedReader::new(payload, governor.clone(), context);
    for range in report.ranges.iter().skip(completed.saturating_add(1)) {
        verify_interval(
            &basis_tree.index,
            &mut payload,
            &basis_envelope,
            range.clone(),
            deadline,
        )?;
    }
    Ok(coverage)
}

fn verify_interval(
    tree: &cognivium_integrity_tree::TreeIndex,
    payload: &mut (impl std::io::Read + std::io::Seek),
    envelope: &TreeEnvelope,
    range: LeafRange,
    deadline: cognivium_common::Deadline,
) -> Result<ProgressiveRangeProof> {
    let bytes = leaf_range_bytes(envelope, &range)?;
    let offset = range_offset(envelope, &range)?;
    let proof = tree
        .verify_leaf_range_with_deadline(payload, range.first..range.end, bytes, deadline)
        .map_err(map_integrity)?;
    require_range_proof(&proof, envelope, &range, offset, bytes)?;
    Ok(proof)
}

fn manifest_envelope(
    manifest: &ReplicaGenerationManifest,
    ordinal: usize,
    relative_path: &str,
) -> Result<TreeEnvelope> {
    let file = manifest
        .files
        .get(ordinal)
        .ok_or_else(|| invalid("Merkle recovery ordinal exceeds the manifest"))?;
    if file.relative_path != relative_path {
        return Err(invalid("Merkle recovery path differs from the manifest"));
    }
    file.merkle
        .clone()
        .ok_or_else(|| invalid("Merkle recovery envelope is absent"))
}

fn manifest_file_ordinal(
    manifest: &ReplicaGenerationManifest,
    relative_path: &str,
    absent_message: &'static str,
) -> Result<usize> {
    manifest
        .files
        .binary_search_by(|candidate| candidate.relative_path.as_str().cmp(relative_path))
        .map_err(|_| invalid(absent_message))
}

fn tree_cache(execution: &GenerationRepairExecutionPlan) -> TreePageCacheConfig {
    TreePageCacheConfig {
        page_bytes: execution.limits.tree_page_bytes,
        slots: execution.limits.tree_cache_slots,
    }
}

fn range_offset(envelope: &TreeEnvelope, range: &LeafRange) -> Result<u64> {
    range
        .first
        .checked_mul(u64::from(envelope.descriptor.leaf_bytes))
        .ok_or_else(|| invalid("Merkle recovery range offset overflows"))
}

fn leaf_range_bytes(envelope: &TreeEnvelope, range: &LeafRange) -> Result<u64> {
    let start = range_offset(envelope, range)?;
    let end = range
        .end
        .checked_mul(u64::from(envelope.descriptor.leaf_bytes))
        .ok_or_else(|| invalid("Merkle recovery range end overflows"))?
        .min(envelope.descriptor.payload_bytes);
    end.checked_sub(start)
        .ok_or_else(|| invalid("Merkle recovery range is invalid"))
}

fn frozen_full_proof(
    root: &Path,
    file: &GenerationRepairFilePlan,
    opened: &OpenedTree,
    governor: &cognivium_resource_governor::DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
    deadline: cognivium_common::Deadline,
) -> Result<(FullPayloadProof, VerifiedRepairFileIdentities)> {
    let payload_path = root.join(&file.relative_path);
    let (payload, payload_identity) =
        open_frozen(&payload_path, file.source.bytes, governor, context)?;
    let mut payload = GovernedReader::new(payload, governor.clone(), context);
    let proof = opened
        .index
        .full_scrub_with_deadline(&mut payload, deadline)
        .map_err(map_integrity)?;
    let payload = payload.into_inner();
    verify_frozen(&payload_path, &payload, payload_identity, governor, context)?;
    let sidecar_path = root.join(relative_sidecar_path(to_usize(file.source_ordinal)?)?);
    require_named_identity(&sidecar_path, opened.sidecar_identity, governor, context)?;
    Ok((
        proof,
        VerifiedRepairFileIdentities {
            payload: payload_identity,
            sidecar: Some(opened.sidecar_identity),
        },
    ))
}

fn require_full_proof(
    proof: &FullPayloadProof,
    file: &GenerationRepairFilePlan,
    envelope: &TreeEnvelope,
) -> Result<()> {
    if proof.payload_bytes != file.source.bytes
        || proof.file_digest != file.source.file_digest
        || proof.root_digest != envelope.descriptor.root_digest
        || proof.leaf_count != envelope.descriptor.leaf_count
    {
        return Err(corrupt(
            "Merkle recovered payload proof differs from the source",
        ));
    }
    Ok(())
}

fn completed_ranges_before(workspace: &GenerationRepairWorkspace, ordinal: u64) -> Result<u64> {
    workspace
        .logical_plan()
        .files
        .iter()
        .take(to_usize(ordinal)?)
        .try_fold(0_u64, |total, file| {
            let count = match &file.action {
                GenerationRepairFileAction::PatchMerkleRanges {
                    difference_report, ..
                } => difference_report.ranges.len() as u64,
                GenerationRepairFileAction::ReuseWhole
                | GenerationRepairFileAction::ReplaceWhole => 0,
            };
            total
                .checked_add(count)
                .ok_or_else(|| invalid("Merkle range prefix overflows"))
        })
}

fn source_identity(
    workspace: &GenerationRepairWorkspace,
) -> Result<GenerationRepairExtentSourceIdentity> {
    GenerationRepairExtentSourceIdentity::new(
        workspace.execution_plan().execution_digest.clone(),
        workspace.source_manifest().generation_digest.clone(),
        workspace.source_manifest().receiver_state_digest.clone(),
    )
}

fn remove_if_present(workspace: &GenerationRepairWorkspace, relative: &str) -> Result<()> {
    let path = workspace.path.join(relative);
    if io::path_exists(&path, &workspace.governor, workspace.context)? {
        let file = io::open_regular(&path, &workspace.governor, workspace.context)?;
        drop(file);
        io::remove_file(&path, &workspace.governor, workspace.context)?;
        io::sync_directory(
            path.parent()
                .ok_or_else(|| invalid("repair member has no parent"))?,
            &workspace.governor,
            workspace.context,
        )?;
    }
    Ok(())
}

fn require_range_proof(
    proof: &ProgressiveRangeProof,
    envelope: &cognivium_integrity_tree::TreeEnvelope,
    range: &cognivium_integrity_tree::LeafRange,
    offset: u64,
    bytes: u64,
) -> Result<()> {
    if proof.algorithm != envelope.descriptor.algorithm
        || proof.algorithm_config_digest != envelope.descriptor.algorithm_config_digest
        || proof.root_digest != envelope.descriptor.root_digest
        || proof.sidecar_digest != envelope.sidecar_digest
        || proof.payload_bytes != envelope.descriptor.payload_bytes
        || proof.leaf_count != envelope.descriptor.leaf_count
        || proof.leaves != *range
        || proof.verified_offset != offset
        || proof.verified_bytes != bytes
    {
        return Err(corrupt("Merkle range proof differs from its plan"));
    }
    Ok(())
}

fn range_proof_digest(proof: &ProgressiveRangeProof) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-range-proof-v1\0");
    hasher.update(&proof.algorithm.id.to_be_bytes());
    hasher.update(&proof.algorithm.version.to_be_bytes());
    update_digest(&mut hasher, &proof.algorithm_config_digest);
    update_digest(&mut hasher, &proof.root_digest);
    update_digest(&mut hasher, &proof.sidecar_digest);
    for value in [
        proof.payload_bytes,
        proof.leaf_count,
        proof.leaves.first,
        proof.leaves.end,
        proof.verified_offset,
        proof.verified_bytes,
    ] {
        hasher.update(&value.to_be_bytes());
    }
    update_digest(&mut hasher, &proof.coverage_event_digest);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn full_proof_digest(
    kind: MerkleFileProofKind,
    file: &Digest,
    root: &Digest,
    sidecar: &Digest,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-merkle-file-proof-v1\0");
    hasher.update(&[kind as u8]);
    update_digest(&mut hasher, file);
    update_digest(&mut hasher, root);
    update_digest(&mut hasher, sidecar);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    for bytes in [digest.algorithm.as_bytes(), digest.value.as_bytes()] {
        hasher.update(&(bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| invalid("repair ordinal exceeds usize"))
}

fn map_integrity(value: StableError) -> StableError {
    match value.code.as_str() {
        "DEADLINE_EXCEEDED" | "INTEGRITY_TREE_ALGORITHM_UNAVAILABLE" => value,
        _ => corrupt(format!("Merkle repair verification failed: {value}")),
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_MERKLE_INVALID", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_MERKLE_CORRUPT", message)
}
