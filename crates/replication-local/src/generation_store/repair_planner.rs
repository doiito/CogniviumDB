use std::{io::Read, mem::size_of, time::Duration};

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget, StableError};
use cognivium_integrity_tree::{
    LeafRange, TreeBuildPlan, TreeConfiguration, TreeDifferenceLimits, TreeIndex,
    TreePageCacheConfig,
};
use serde::{Deserialize, Serialize};

use crate::{
    GenerationRepairDifference, GenerationRepairFileAction, GenerationRepairFileIdentity,
    GenerationRepairPlan, GenerationRepairPlanLimits, ReplicaGenerationManifest,
    generation_repair::{
        compatible_merkle_files, plan_generation_repair, validate_manifest_transition,
    },
};

use super::{
    InstalledGeneration, LocalGenerationStore, current_generation_name, integrity,
    load_generation_manifest,
    repair_source::{
        GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES, GenerationRepairExtentIdentity,
        GenerationRepairExtentMember, GenerationRepairExtentRequest, GenerationRepairExtentSource,
        GenerationRepairExtentSourceIdentity,
    },
};

const MAXIMUM_PLANNING_DEADLINE_MILLIS: u64 = 24 * 60 * 60 * 1_000;
const PLANNING_READ_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairPlanningLimits {
    pub maximum_candidate_files: u64,
    pub maximum_source_sidecar_bytes: u64,
    pub maximum_network_bytes: u64,
    pub maximum_ranges: u64,
    pub maximum_differing_leaves: u64,
    pub maximum_compared_nodes: u64,
    pub maximum_response_header_bytes: u64,
    pub maximum_resident_bytes: usize,
    pub tree_page_bytes: usize,
    pub tree_cache_slots: usize,
    pub deadline_millis: u64,
}

impl Default for GenerationRepairPlanningLimits {
    fn default() -> Self {
        Self {
            maximum_candidate_files: 65_536,
            maximum_source_sidecar_bytes: 64 * 1024 * 1024,
            maximum_network_bytes: 4 * 1024 * 1024 * 1024,
            maximum_ranges: 1_048_576,
            maximum_differing_leaves: 16 * 1_048_576,
            maximum_compared_nodes: 64 * 1_048_576,
            maximum_response_header_bytes: GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
            maximum_resident_bytes: 256 * 1024 * 1024,
            tree_page_bytes: 64 * 1024,
            tree_cache_slots: 2,
            deadline_millis: 60 * 60 * 1_000,
        }
    }
}

impl GenerationRepairPlanningLimits {
    pub fn validate(self) -> Result<Self> {
        TreePageCacheConfig {
            page_bytes: self.tree_page_bytes,
            slots: self.tree_cache_slots,
        }
        .validate()
        .map_err(map_integrity)?;
        if self.maximum_candidate_files == 0
            || self.maximum_source_sidecar_bytes == 0
            || self.maximum_network_bytes == 0
            || self.maximum_ranges == 0
            || self.maximum_differing_leaves == 0
            || self.maximum_compared_nodes == 0
            || self.maximum_response_header_bytes == 0
            || self.maximum_response_header_bytes > GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES
            || self.maximum_resident_bytes == 0
            || self.maximum_resident_bytes > isize::MAX as usize
            || !(1..=MAXIMUM_PLANNING_DEADLINE_MILLIS).contains(&self.deadline_millis)
        {
            return Err(limit("generation repair planning limits are invalid"));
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

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GenerationRepairPlanningReceipt {
    pub planning_session_digest: Digest,
    pub candidate_file_count: u64,
    pub patch_file_count: u64,
    pub source_sidecar_bytes: u64,
    pub compared_nodes: u64,
    pub range_count: u64,
    pub differing_leaf_count: u64,
    pub reserved_resident_bytes: usize,
    pub plan: GenerationRepairPlan,
}

impl LocalGenerationStore {
    /// Builds a bounded logical repair plan by comparing local paged Merkle
    /// trees with digest-bound source sidecars supplied by any transport.
    #[allow(clippy::too_many_arguments)]
    pub fn plan_generation_repair_from_source(
        &self,
        basis: &InstalledGeneration,
        source: &ReplicaGenerationManifest,
        extent_source: &dyn GenerationRepairExtentSource,
        logical_limits: GenerationRepairPlanLimits,
        planning_limits: GenerationRepairPlanningLimits,
        memory: &SharedMemoryBudget,
    ) -> Result<GenerationRepairPlanningReceipt> {
        self.require_healthy()?;
        let planning_limits = planning_limits.validate()?;
        logical_limits.validate()?;
        validate_manifest_transition(&basis.manifest, source)?;
        self.require_current_planning_basis(basis)?;
        let runtime = self.integrity_runtime.as_ref();
        let deadline = Deadline::after(Duration::from_millis(planning_limits.deadline_millis));
        deadline.check().map_err(|_| timeout())?;

        let candidates = candidate_file_count(&basis.manifest, source)?;
        if candidates > planning_limits.maximum_candidate_files {
            return Err(limit(
                "generation repair planning candidate file count exceeds its limit",
            ));
        }
        let session_digest =
            planning_session_digest(&basis.manifest, source, logical_limits, planning_limits);
        if candidates == 0 {
            let plan = plan_generation_repair(&basis.manifest, source, Vec::new(), logical_limits)?;
            return Ok(GenerationRepairPlanningReceipt {
                planning_session_digest: session_digest,
                candidate_file_count: 0,
                patch_file_count: 0,
                source_sidecar_bytes: 0,
                compared_nodes: 0,
                range_count: 0,
                differing_leaf_count: 0,
                reserved_resident_bytes: 0,
                plan,
            });
        }
        if candidates != 0 && runtime.is_none() {
            return Err(conflict(
                "generation repair Merkle planning requires an integrity runtime",
            ));
        }
        require_planning_memory_bound(
            &basis.manifest,
            source,
            candidates,
            planning_limits,
            runtime,
        )?;
        let reservation = memory.reserve(planning_limits.maximum_resident_bytes)?;
        deadline.check().map_err(|_| timeout())?;

        let source_identity = GenerationRepairExtentSourceIdentity::new(
            session_digest.clone(),
            source.generation_digest.clone(),
            source.receiver_state_digest.clone(),
        )?;
        let mut state = PlanningState::default();
        let mut differences = Vec::new();
        differences
            .try_reserve_exact(to_usize(candidates)?)
            .map_err(|_| limit("generation repair difference allocation failed"))?;

        let mut basis_ordinal = 0usize;
        for (source_ordinal, source_file) in source.files.iter().enumerate() {
            deadline.check().map_err(|_| timeout())?;
            while basis_ordinal < basis.manifest.files.len()
                && basis.manifest.files[basis_ordinal].relative_path < source_file.relative_path
            {
                basis_ordinal += 1;
            }
            let matched = basis
                .manifest
                .files
                .get(basis_ordinal)
                .filter(|file| file.relative_path == source_file.relative_path);
            let matched_ordinal = matched.map(|_| basis_ordinal);
            if matched.is_some() {
                basis_ordinal += 1;
            }
            let Some((basis_file, matched_ordinal)) = matched.zip(matched_ordinal) else {
                continue;
            };
            if basis_file == source_file || !compatible_merkle_files(basis_file, source_file) {
                continue;
            }
            let runtime = runtime.expect("candidate count required the integrity runtime");
            let source_tree = source_file
                .merkle
                .as_ref()
                .expect("compatible source Merkle tree exists");
            if source_tree.sidecar_bytes > planning_limits.maximum_source_sidecar_bytes {
                return Err(limit(
                    "generation repair planning source sidecar exceeds its limit",
                ));
            }
            state.source_sidecar_bytes = checked_add(
                state.source_sidecar_bytes,
                source_tree.sidecar_bytes,
                "generation repair planning network bytes",
            )?;
            if state.source_sidecar_bytes > planning_limits.maximum_network_bytes {
                return Err(limit(
                    "generation repair planning network bytes exceed their limit",
                ));
            }

            let identity = GenerationRepairExtentIdentity::whole(
                source_identity.clone(),
                to_u64(source_ordinal)?,
                source_file.relative_path.clone(),
                GenerationRepairFileIdentity::from_file(source_file),
                GenerationRepairExtentMember::Sidecar,
            )?;
            let request = GenerationRepairExtentRequest::new(
                identity,
                deadline,
                planning_limits.maximum_response_header_bytes,
            )?;
            let response = extent_source.open_extent(&request)?;
            let sidecar = read_source_sidecar(response.into_validated(&request)?, &request)?;
            let remote = TreeIndex::open_owned_with_deadline(
                sidecar,
                source_tree.clone(),
                runtime.registry(),
                runtime.limits(),
                deadline,
            )
            .map_err(map_integrity)?;
            let basis_tree = basis_file
                .merkle
                .as_ref()
                .expect("compatible basis Merkle tree exists");
            let local = integrity::open_tree_paged_with_deadline(
                &basis.path,
                matched_ordinal,
                basis_tree,
                Some(runtime),
                &self.governor,
                self.context,
                planning_limits.page_cache(),
                deadline,
            )?;
            let remaining_ranges = remaining(
                planning_limits.maximum_ranges,
                state.range_count,
                "generation repair planning range count",
            )?;
            let remaining_nodes = remaining(
                planning_limits.maximum_compared_nodes,
                state.compared_nodes,
                "generation repair planning compared nodes",
            )?;
            let report = local
                .index
                .difference_report_with_deadline(
                    &remote,
                    TreeDifferenceLimits {
                        maximum_ranges: remaining_ranges,
                        maximum_compared_nodes: remaining_nodes,
                    },
                    deadline,
                )
                .map_err(map_integrity)?;
            state.compared_nodes = checked_add(
                state.compared_nodes,
                report.compared_nodes,
                "generation repair planning compared nodes",
            )?;
            state.range_count = checked_add(
                state.range_count,
                to_u64(report.ranges.len())?,
                "generation repair planning range count",
            )?;
            state.differing_leaf_count = checked_add(
                state.differing_leaf_count,
                report.differing_leaves,
                "generation repair planning differing leaves",
            )?;
            if state.differing_leaf_count > planning_limits.maximum_differing_leaves {
                return Err(limit(
                    "generation repair planning differing leaves exceed their limit",
                ));
            }
            differences.push(GenerationRepairDifference {
                relative_path: source_file.relative_path.clone(),
                report,
            });
        }

        let plan = plan_generation_repair(&basis.manifest, source, differences, logical_limits)?;
        let patch_file_count = plan
            .files
            .iter()
            .filter(|file| {
                matches!(
                    file.action,
                    GenerationRepairFileAction::PatchMerkleRanges { .. }
                )
            })
            .count();
        Ok(GenerationRepairPlanningReceipt {
            planning_session_digest: session_digest,
            candidate_file_count: candidates,
            patch_file_count: to_u64(patch_file_count)?,
            source_sidecar_bytes: state.source_sidecar_bytes,
            compared_nodes: state.compared_nodes,
            range_count: state.range_count,
            differing_leaf_count: state.differing_leaf_count,
            reserved_resident_bytes: reservation.bytes(),
            plan,
        })
    }

    fn require_current_planning_basis(&self, basis: &InstalledGeneration) -> Result<()> {
        let expected_name = basis.manifest.generation_name()?;
        if basis.path != self.generations.join(&expected_name)
            || current_generation_name(&self.root, &self.governor, self.context, self.config)?
                .as_deref()
                != Some(expected_name.as_str())
        {
            return Err(conflict(
                "generation repair planning basis is not the current generation",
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
                "generation repair planning basis differs from its persisted manifest",
            ));
        }
        Ok(())
    }
}

#[derive(Default)]
struct PlanningState {
    source_sidecar_bytes: u64,
    compared_nodes: u64,
    range_count: u64,
    differing_leaf_count: u64,
}

fn candidate_file_count(
    basis: &ReplicaGenerationManifest,
    source: &ReplicaGenerationManifest,
) -> Result<u64> {
    let mut basis_ordinal = 0usize;
    let mut count = 0_u64;
    for source_file in &source.files {
        while basis_ordinal < basis.files.len()
            && basis.files[basis_ordinal].relative_path < source_file.relative_path
        {
            basis_ordinal += 1;
        }
        let matched = basis
            .files
            .get(basis_ordinal)
            .filter(|file| file.relative_path == source_file.relative_path);
        if let Some(basis_file) = matched {
            basis_ordinal += 1;
            if basis_file != source_file && compatible_merkle_files(basis_file, source_file) {
                count = checked_add(count, 1, "generation repair planning candidate files")?;
            }
        }
    }
    Ok(count)
}

fn require_planning_memory_bound(
    basis: &ReplicaGenerationManifest,
    source: &ReplicaGenerationManifest,
    candidates: u64,
    limits: GenerationRepairPlanningLimits,
    runtime: Option<&crate::GenerationIntegrityRuntime>,
) -> Result<()> {
    let mut maximum_tree_bytes = 0usize;
    if candidates != 0 {
        let runtime = runtime.ok_or_else(|| {
            conflict("generation repair Merkle planning requires an integrity runtime")
        })?;
        let mut basis_ordinal = 0usize;
        for file in &source.files {
            while basis_ordinal < basis.files.len()
                && basis.files[basis_ordinal].relative_path < file.relative_path
            {
                basis_ordinal += 1;
            }
            let matched = basis
                .files
                .get(basis_ordinal)
                .filter(|basis_file| basis_file.relative_path == file.relative_path);
            if matched.is_some() {
                basis_ordinal += 1;
            }
            let Some(basis_file) = matched else {
                continue;
            };
            if basis_file == file || !compatible_merkle_files(basis_file, file) {
                continue;
            }
            let tree = file
                .merkle
                .as_ref()
                .expect("compatible source Merkle tree exists");
            let configuration = TreeConfiguration::new(
                tree.descriptor.algorithm,
                tree.descriptor.leaf_bytes,
                tree.descriptor.algorithm_config.clone(),
            )
            .map_err(map_integrity)?;
            let plan = TreeBuildPlan::new(
                tree.descriptor.payload_bytes,
                configuration,
                runtime.registry(),
                runtime.limits(),
            )
            .map_err(map_integrity)?;
            maximum_tree_bytes = maximum_tree_bytes.max(plan.resident_bytes());
        }
    }
    let range_bytes = to_usize(limits.maximum_ranges)?
        .checked_mul(size_of::<LeafRange>())
        .ok_or_else(|| limit("generation repair planning range memory overflows"))?;
    let difference_bytes = to_usize(candidates)?
        .checked_mul(
            size_of::<GenerationRepairDifference>()
                .checked_add(crate::MAX_GENERATION_PATH_BYTES)
                .ok_or_else(|| limit("generation repair planning file memory overflows"))?,
        )
        .ok_or_else(|| limit("generation repair planning file memory overflows"))?;
    let required = maximum_tree_bytes
        .checked_add(range_bytes)
        .and_then(|bytes| bytes.checked_add(difference_bytes))
        .and_then(|bytes| bytes.checked_add(PLANNING_READ_BUFFER_BYTES))
        .ok_or_else(|| limit("generation repair planning resident memory overflows"))?;
    if required > limits.maximum_resident_bytes {
        return Err(limit(
            "generation repair planning resident memory exceeds its limit",
        ));
    }
    Ok(())
}

fn read_source_sidecar(
    extent: super::ValidatedGenerationRepairExtent,
    request: &GenerationRepairExtentRequest,
) -> Result<Vec<u8>> {
    let length = to_usize(request.identity.bytes)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit("generation repair source sidecar allocation failed"))?;
    bytes.resize(length, 0);
    let mut reader = extent.into_reader();
    let mut offset = 0usize;
    while offset < length {
        request.deadline.check().map_err(|_| timeout())?;
        let end = offset
            .saturating_add(PLANNING_READ_BUFFER_BYTES)
            .min(length);
        let read = reader
            .read(&mut bytes[offset..end])
            .map_err(|_| transport("generation repair source sidecar read failed"))?;
        if read == 0 {
            return Err(protocol(
                "generation repair source sidecar ended before its declared length",
            ));
        }
        offset += read;
    }
    let mut extra = [0_u8; 1];
    if reader
        .read(&mut extra)
        .map_err(|_| transport("generation repair source sidecar EOF check failed"))?
        != 0
    {
        return Err(protocol(
            "generation repair source sidecar exceeds its declared length",
        ));
    }
    request.deadline.check().map_err(|_| timeout())?;
    if Digest::blake3(&bytes) != request.identity.member_digest()?.clone() {
        return Err(protocol(
            "generation repair source sidecar digest differs from its identity",
        ));
    }
    Ok(bytes)
}

fn planning_session_digest(
    basis: &ReplicaGenerationManifest,
    source: &ReplicaGenerationManifest,
    logical: GenerationRepairPlanLimits,
    planning: GenerationRepairPlanningLimits,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-repair-planning-session-v1\0");
    for digest in [
        &basis.generation_digest,
        &basis.receiver_state_digest,
        &source.generation_digest,
        &source.receiver_state_digest,
    ] {
        update_digest(&mut hasher, digest);
    }
    for value in [
        logical.maximum_files,
        logical.maximum_removed_files,
        logical.maximum_ranges,
        logical.maximum_differing_leaves,
        logical.maximum_payload_transfer_bytes,
        logical.maximum_sidecar_transfer_bytes,
        logical.maximum_network_bytes,
        logical.maximum_basis_copy_bytes,
        logical.maximum_output_bytes,
        planning.maximum_candidate_files,
        planning.maximum_source_sidecar_bytes,
        planning.maximum_network_bytes,
        planning.maximum_ranges,
        planning.maximum_differing_leaves,
        planning.maximum_compared_nodes,
        planning.maximum_response_header_bytes,
        planning.maximum_resident_bytes as u64,
        planning.tree_page_bytes as u64,
        planning.tree_cache_slots as u64,
        planning.deadline_millis,
    ] {
        hasher.update(&value.to_be_bytes());
    }
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    hasher.update(&(digest.algorithm.len() as u64).to_be_bytes());
    hasher.update(digest.algorithm.as_bytes());
    hasher.update(&(digest.value.len() as u64).to_be_bytes());
    hasher.update(digest.value.as_bytes());
}

fn remaining(maximum: u64, used: u64, label: &str) -> Result<u64> {
    maximum
        .checked_sub(used)
        .filter(|remaining| *remaining != 0)
        .ok_or_else(|| limit(format!("{label} exceeds its limit")))
}

fn checked_add(left: u64, right: u64, label: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit(format!("{label} overflows")))
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value)
        .map_err(|_| limit("generation repair planning value exceeds this architecture"))
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("generation repair planning value exceeds u64"))
}

fn map_integrity(value: StableError) -> StableError {
    match value.code.as_str() {
        "MEMORY_BUDGET_EXCEEDED" | "MEMORY_SIZE_OVERFLOW" | "DEADLINE_EXCEEDED" => value,
        _ => invalid(format!(
            "generation repair planning integrity failed: {value}"
        )),
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    crate::error("REPLICA_REPAIR_PLANNING_INVALID", message)
}

fn conflict(message: impl Into<String>) -> StableError {
    crate::error("REPLICA_REPAIR_PLANNING_CONFLICT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    crate::error("REPLICA_REPAIR_PLANNING_LIMIT", message)
}

fn protocol(message: impl Into<String>) -> StableError {
    crate::error("REPLICA_REPAIR_PLANNING_PROTOCOL", message)
}

fn transport(message: impl Into<String>) -> StableError {
    StableError {
        code: "REPLICA_REPAIR_PLANNING_TRANSPORT".into(),
        message: message.into(),
        retryable: true,
    }
}

fn timeout() -> StableError {
    crate::error(
        "DEADLINE_EXCEEDED",
        "generation repair planning deadline exceeded",
    )
}
