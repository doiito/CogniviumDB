use cognivium_common::{Digest, Result, StableError};
use cognivium_integrity_tree::{AlgorithmKey, LeafRange, TreeDifferenceReport};
use serde::{Deserialize, Serialize};

use crate::{
    GenerationFile, ReplicaGenerationManifest,
    generation_manifest::{
        format_has_merkle, validate_digest as validate_manifest_digest,
        validate_path as validate_manifest_path,
    },
};

pub const GENERATION_REPAIR_PLAN_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairPlanLimits {
    pub maximum_files: u64,
    pub maximum_removed_files: u64,
    pub maximum_ranges: u64,
    pub maximum_differing_leaves: u64,
    pub maximum_payload_transfer_bytes: u64,
    pub maximum_sidecar_transfer_bytes: u64,
    pub maximum_network_bytes: u64,
    pub maximum_basis_copy_bytes: u64,
    pub maximum_output_bytes: u64,
}

impl GenerationRepairPlanLimits {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_files == 0 || self.maximum_output_bytes == 0 {
            return Err(invalid(
                "generation repair file and output limits must be nonzero",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairGenerationIdentity {
    pub generation_digest: Digest,
    pub receiver_state_digest: Digest,
    pub seed_digest: Digest,
    pub lineage_id: String,
    pub source_id: String,
    pub term: u64,
    pub installed_head: u64,
    pub revision: u64,
}

impl GenerationRepairGenerationIdentity {
    fn from_manifest(manifest: &ReplicaGenerationManifest) -> Self {
        Self {
            generation_digest: manifest.generation_digest.clone(),
            receiver_state_digest: manifest.receiver_state_digest.clone(),
            seed_digest: manifest.receiver.seed.canonical_digest(),
            lineage_id: manifest.receiver.seed.lineage_id.as_str().to_owned(),
            source_id: manifest.receiver.source_id.as_str().to_owned(),
            term: manifest.receiver.term,
            installed_head: manifest.receiver.installed_head,
            revision: manifest.receiver.revision,
        }
    }

    fn validate(&self) -> Result<()> {
        for (digest, label) in [
            (&self.generation_digest, "repair generation"),
            (&self.receiver_state_digest, "repair receiver"),
            (&self.seed_digest, "repair seed"),
        ] {
            validate_repair_digest(digest, label)?;
        }
        if !valid_identity(&self.lineage_id)
            || !valid_identity(&self.source_id)
            || self.term == 0
            || self.revision == 0
        {
            return Err(invalid("generation repair endpoint identity is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairMerkleIdentity {
    pub algorithm: AlgorithmKey,
    pub algorithm_config_digest: Digest,
    pub leaf_bytes: u32,
    pub leaf_count: u64,
    pub root_digest: Digest,
    pub sidecar_bytes: u64,
    pub sidecar_digest: Digest,
}

impl GenerationRepairMerkleIdentity {
    pub fn validate(&self, payload_bytes: u64) -> Result<()> {
        for (digest, label) in [
            (&self.algorithm_config_digest, "repair tree configuration"),
            (&self.root_digest, "repair tree root"),
            (&self.sidecar_digest, "repair tree sidecar"),
        ] {
            validate_repair_digest(digest, label)?;
        }
        if self.algorithm.id == 0
            || self.algorithm.version == 0
            || self.leaf_bytes < cognivium_integrity_tree::MINIMUM_LEAF_BYTES
            || self.leaf_bytes > cognivium_integrity_tree::MAXIMUM_LEAF_BYTES
            || !self.leaf_bytes.is_power_of_two()
            || self.sidecar_bytes == 0
        {
            return Err(invalid("generation repair Merkle identity is invalid"));
        }
        let expected_leaves = if payload_bytes == 0 {
            1
        } else {
            payload_bytes
                .checked_add(u64::from(self.leaf_bytes) - 1)
                .ok_or_else(|| limit("generation repair leaf count overflows"))?
                / u64::from(self.leaf_bytes)
        };
        if self.leaf_count != expected_leaves {
            return Err(invalid(
                "generation repair Merkle leaf count is not canonical",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairFileIdentity {
    pub bytes: u64,
    pub file_digest: Digest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merkle: Option<GenerationRepairMerkleIdentity>,
}

impl GenerationRepairFileIdentity {
    /// Captures the immutable content and optional Merkle identity of a
    /// generation manifest member.
    pub fn from_file(file: &GenerationFile) -> Self {
        Self {
            bytes: file.bytes,
            file_digest: file.digest.clone(),
            merkle: file.merkle.as_ref().map(|tree| {
                let descriptor = &tree.descriptor;
                GenerationRepairMerkleIdentity {
                    algorithm: descriptor.algorithm,
                    algorithm_config_digest: descriptor.algorithm_config_digest.clone(),
                    leaf_bytes: descriptor.leaf_bytes,
                    leaf_count: descriptor.leaf_count,
                    root_digest: descriptor.root_digest.clone(),
                    sidecar_bytes: tree.sidecar_bytes,
                    sidecar_digest: tree.sidecar_digest.clone(),
                }
            }),
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_repair_digest(&self.file_digest, "repair file")?;
        if let Some(merkle) = &self.merkle {
            merkle.validate(self.bytes)?;
        }
        Ok(())
    }

    fn total_output_bytes(&self) -> Result<u64> {
        self.bytes
            .checked_add(
                self.merkle
                    .as_ref()
                    .map_or(0, |merkle| merkle.sidecar_bytes),
            )
            .ok_or_else(|| limit("generation repair output bytes overflow"))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenerationRepairFileAction {
    ReuseWhole,
    ReplaceWhole,
    PatchMerkleRanges {
        difference_report: Box<TreeDifferenceReport>,
        payload_transfer_bytes: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairFilePlan {
    pub source_ordinal: u64,
    pub relative_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub basis: Option<GenerationRepairFileIdentity>,
    pub source: GenerationRepairFileIdentity,
    pub action: GenerationRepairFileAction,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairDifference {
    pub relative_path: String,
    pub report: TreeDifferenceReport,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairPlan {
    pub format_version: u16,
    pub basis: GenerationRepairGenerationIdentity,
    pub source: GenerationRepairGenerationIdentity,
    pub limits: GenerationRepairPlanLimits,
    pub files: Vec<GenerationRepairFilePlan>,
    pub removed_basis_paths: Vec<String>,
    pub file_count: u64,
    pub removed_file_count: u64,
    pub range_count: u64,
    pub differing_leaf_count: u64,
    pub payload_transfer_bytes: u64,
    pub sidecar_transfer_bytes: u64,
    pub network_bytes: u64,
    pub basis_copy_bytes: u64,
    pub output_bytes: u64,
    pub plan_digest: Digest,
}

impl GenerationRepairPlan {
    pub fn validate(&self) -> Result<()> {
        self.limits.validate()?;
        self.basis.validate()?;
        self.source.validate()?;
        validate_transition_identities(&self.basis, &self.source)?;
        validate_repair_digest(&self.plan_digest, "repair plan")?;
        if self.format_version != GENERATION_REPAIR_PLAN_VERSION
            || self.files.is_empty()
            || self.file_count != self.files.len() as u64
            || self.removed_file_count != self.removed_basis_paths.len() as u64
        {
            return Err(invalid("generation repair plan shape is invalid"));
        }

        let mut totals = RepairTotals::default();
        let mut previous_path: Option<&str> = None;
        for (ordinal, file) in self.files.iter().enumerate() {
            validate_repair_path(&file.relative_path)?;
            file.source.validate()?;
            if let Some(basis) = &file.basis {
                basis.validate()?;
            }
            if file.source_ordinal != ordinal as u64
                || previous_path.is_some_and(|path| path >= file.relative_path.as_str())
            {
                return Err(invalid(
                    "generation repair files are not in canonical source order",
                ));
            }
            validate_action(file, &mut totals)?;
            totals.output_bytes = checked_add(
                totals.output_bytes,
                file.source.total_output_bytes()?,
                "generation repair output bytes",
            )?;
            previous_path = Some(&file.relative_path);
        }
        let mut previous_removed: Option<&str> = None;
        for path in &self.removed_basis_paths {
            validate_repair_path(path)?;
            if previous_removed.is_some_and(|previous| previous >= path.as_str())
                || self
                    .files
                    .binary_search_by(|file| file.relative_path.as_str().cmp(path.as_str()))
                    .is_ok()
            {
                return Err(invalid("generation repair removed paths are not canonical"));
            }
            previous_removed = Some(path);
        }
        if totals.range_count != self.range_count
            || totals.differing_leaf_count != self.differing_leaf_count
            || totals.payload_transfer_bytes != self.payload_transfer_bytes
            || totals.sidecar_transfer_bytes != self.sidecar_transfer_bytes
            || totals.basis_copy_bytes != self.basis_copy_bytes
            || totals.output_bytes != self.output_bytes
            || self.network_bytes
                != self
                    .payload_transfer_bytes
                    .checked_add(self.sidecar_transfer_bytes)
                    .ok_or_else(|| limit("generation repair network bytes overflow"))?
        {
            return Err(invalid("generation repair totals are inconsistent"));
        }
        enforce_limits(self)?;
        if self.plan_digest != self.canonical_digest() {
            return Err(invalid("generation repair plan digest differs"));
        }
        Ok(())
    }

    pub fn validate_against(
        &self,
        basis: &ReplicaGenerationManifest,
        source: &ReplicaGenerationManifest,
    ) -> Result<()> {
        self.validate()?;
        validate_manifest_transition(basis, source)?;
        if self.basis != GenerationRepairGenerationIdentity::from_manifest(basis)
            || self.source != GenerationRepairGenerationIdentity::from_manifest(source)
            || self.files.len() != source.files.len()
        {
            return Err(conflict(
                "generation repair plan is bound to different manifests",
            ));
        }
        let mut basis_index = 0usize;
        let mut removed = Vec::new();
        removed
            .try_reserve_exact(basis.files.len())
            .map_err(|_| limit("generation repair validation allocation failed"))?;
        for (source_file, planned) in source.files.iter().zip(&self.files) {
            while basis_index < basis.files.len()
                && basis.files[basis_index].relative_path < source_file.relative_path
            {
                removed.push(basis.files[basis_index].relative_path.clone());
                basis_index += 1;
            }
            let basis_file = basis
                .files
                .get(basis_index)
                .filter(|file| file.relative_path.as_str() == source_file.relative_path.as_str());
            if basis_file.is_some() {
                basis_index += 1;
            }
            if planned.relative_path != source_file.relative_path
                || planned.source != GenerationRepairFileIdentity::from_file(source_file)
                || planned.basis != basis_file.map(GenerationRepairFileIdentity::from_file)
            {
                return Err(conflict(
                    "generation repair file plan differs from its manifests",
                ));
            }
        }
        while basis_index < basis.files.len() {
            removed.push(basis.files[basis_index].relative_path.clone());
            basis_index += 1;
        }
        if removed != self.removed_basis_paths {
            return Err(conflict(
                "generation repair removed files differ from the basis manifest",
            ));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-repair-plan-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        update_generation_identity(&mut hasher, &self.basis);
        update_generation_identity(&mut hasher, &self.source);
        update_limits(&mut hasher, self.limits);
        hasher.update(&(self.files.len() as u64).to_be_bytes());
        for file in &self.files {
            hasher.update(&file.source_ordinal.to_be_bytes());
            update_string(&mut hasher, &file.relative_path);
            update_optional_file_identity(&mut hasher, file.basis.as_ref());
            update_file_identity(&mut hasher, &file.source);
            update_action(&mut hasher, &file.action);
        }
        hasher.update(&(self.removed_basis_paths.len() as u64).to_be_bytes());
        for path in &self.removed_basis_paths {
            update_string(&mut hasher, path);
        }
        for value in [
            self.file_count,
            self.removed_file_count,
            self.range_count,
            self.differing_leaf_count,
            self.payload_transfer_bytes,
            self.sidecar_transfer_bytes,
            self.network_bytes,
            self.basis_copy_bytes,
            self.output_bytes,
        ] {
            hasher.update(&value.to_be_bytes());
        }
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

pub fn plan_generation_repair(
    basis: &ReplicaGenerationManifest,
    source: &ReplicaGenerationManifest,
    mut differences: Vec<GenerationRepairDifference>,
    limits: GenerationRepairPlanLimits,
) -> Result<GenerationRepairPlan> {
    let limits = limits.validate()?;
    validate_manifest_transition(basis, source)?;
    if source.file_count > limits.maximum_files {
        return Err(limit("generation repair file count exceeds its limit"));
    }
    if differences.len() as u64 > limits.maximum_files {
        return Err(limit(
            "generation repair difference file count exceeds its limit",
        ));
    }
    differences.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    for pair in differences.windows(2) {
        if pair[0].relative_path == pair[1].relative_path {
            return Err(invalid("generation repair difference path is duplicated"));
        }
    }

    let mut files = Vec::new();
    files
        .try_reserve_exact(source.files.len())
        .map_err(|_| limit("generation repair file-plan allocation failed"))?;
    let mut removed_basis_paths = Vec::new();
    removed_basis_paths
        .try_reserve_exact(basis.files.len())
        .map_err(|_| limit("generation repair removed-path allocation failed"))?;
    let mut basis_index = 0usize;
    let mut differences = differences.into_iter().peekable();

    for (source_ordinal, source_file) in source.files.iter().enumerate() {
        while basis_index < basis.files.len()
            && basis.files[basis_index].relative_path < source_file.relative_path
        {
            removed_basis_paths.push(basis.files[basis_index].relative_path.clone());
            basis_index += 1;
        }
        if differences
            .peek()
            .is_some_and(|difference| difference.relative_path < source_file.relative_path)
        {
            return Err(invalid(
                "generation repair difference does not name a source file",
            ));
        }
        let basis_file = basis
            .files
            .get(basis_index)
            .filter(|file| file.relative_path.as_str() == source_file.relative_path.as_str());
        if basis_file.is_some() {
            basis_index += 1;
        }
        let difference = if differences
            .peek()
            .is_some_and(|difference| difference.relative_path == source_file.relative_path)
        {
            differences.next()
        } else {
            None
        };
        let action = choose_action(basis_file, source_file, difference)?;
        files.push(GenerationRepairFilePlan {
            source_ordinal: u64::try_from(source_ordinal)
                .map_err(|_| limit("generation repair source ordinal exceeds u64"))?,
            relative_path: source_file.relative_path.clone(),
            basis: basis_file.map(GenerationRepairFileIdentity::from_file),
            source: GenerationRepairFileIdentity::from_file(source_file),
            action,
        });
    }
    while basis_index < basis.files.len() {
        removed_basis_paths.push(basis.files[basis_index].relative_path.clone());
        basis_index += 1;
    }
    if differences.next().is_some() {
        return Err(invalid(
            "generation repair difference does not name a source file",
        ));
    }

    let mut totals = RepairTotals::default();
    for file in &files {
        validate_action(file, &mut totals)?;
        totals.output_bytes = checked_add(
            totals.output_bytes,
            file.source.total_output_bytes()?,
            "generation repair output bytes",
        )?;
    }
    let mut plan = GenerationRepairPlan {
        format_version: GENERATION_REPAIR_PLAN_VERSION,
        basis: GenerationRepairGenerationIdentity::from_manifest(basis),
        source: GenerationRepairGenerationIdentity::from_manifest(source),
        limits,
        file_count: source.file_count,
        removed_file_count: u64::try_from(removed_basis_paths.len())
            .map_err(|_| limit("generation repair removed file count exceeds u64"))?,
        files,
        removed_basis_paths,
        range_count: totals.range_count,
        differing_leaf_count: totals.differing_leaf_count,
        payload_transfer_bytes: totals.payload_transfer_bytes,
        sidecar_transfer_bytes: totals.sidecar_transfer_bytes,
        network_bytes: totals
            .payload_transfer_bytes
            .checked_add(totals.sidecar_transfer_bytes)
            .ok_or_else(|| limit("generation repair network bytes overflow"))?,
        basis_copy_bytes: totals.basis_copy_bytes,
        output_bytes: totals.output_bytes,
        plan_digest: Digest::blake3(b"generation-repair-plan-pending"),
    };
    plan.plan_digest = plan.canonical_digest();
    plan.validate_against(basis, source)?;
    Ok(plan)
}

fn choose_action(
    basis: Option<&GenerationFile>,
    source: &GenerationFile,
    difference: Option<GenerationRepairDifference>,
) -> Result<GenerationRepairFileAction> {
    if basis == Some(source) {
        if difference.is_some() {
            return Err(invalid(
                "generation repair difference was supplied for an unchanged file",
            ));
        }
        return Ok(GenerationRepairFileAction::ReuseWhole);
    }
    let Some(difference) = difference else {
        return Ok(GenerationRepairFileAction::ReplaceWhole);
    };
    validate_repair_path(&difference.relative_path)?;
    let basis = basis.ok_or_else(|| {
        invalid("generation repair difference was supplied for a newly added file")
    })?;
    if !compatible_merkle_files(basis, source) {
        return Err(invalid(
            "generation repair difference was supplied for incompatible trees",
        ));
    }
    validate_difference_binding(basis, source, &difference.report)?;
    let payload_transfer_bytes = range_payload_bytes(
        &difference.report.ranges,
        source.bytes,
        u64::from(
            source
                .merkle
                .as_ref()
                .expect("compatible source Merkle tree exists")
                .descriptor
                .leaf_bytes,
        ),
    )?;
    if payload_transfer_bytes >= source.bytes {
        return Ok(GenerationRepairFileAction::ReplaceWhole);
    }
    Ok(GenerationRepairFileAction::PatchMerkleRanges {
        difference_report: Box::new(difference.report),
        payload_transfer_bytes,
    })
}

pub(crate) fn compatible_merkle_files(left: &GenerationFile, right: &GenerationFile) -> bool {
    let (Some(left), Some(right)) = (&left.merkle, &right.merkle) else {
        return false;
    };
    left.descriptor.algorithm == right.descriptor.algorithm
        && left.descriptor.algorithm_config == right.descriptor.algorithm_config
        && left.descriptor.algorithm_config_digest == right.descriptor.algorithm_config_digest
        && left.descriptor.leaf_bytes == right.descriptor.leaf_bytes
        && left.descriptor.payload_bytes == right.descriptor.payload_bytes
        && left.descriptor.leaf_count == right.descriptor.leaf_count
        && left.descriptor.node_count == right.descriptor.node_count
        && left.descriptor.level_count == right.descriptor.level_count
        && left.sidecar_bytes == right.sidecar_bytes
}

fn validate_difference_binding(
    basis: &GenerationFile,
    source: &GenerationFile,
    report: &TreeDifferenceReport,
) -> Result<()> {
    report
        .validate()
        .map_err(|value| invalid(format!("generation repair difference is invalid: {value}")))?;
    let left = basis
        .merkle
        .as_ref()
        .ok_or_else(|| invalid("generation repair basis tree is absent"))?;
    let right = source
        .merkle
        .as_ref()
        .ok_or_else(|| invalid("generation repair source tree is absent"))?;
    if report.algorithm != left.descriptor.algorithm
        || report.algorithm_config_digest != left.descriptor.algorithm_config_digest
        || report.leaf_bytes != left.descriptor.leaf_bytes
        || report.payload_bytes != basis.bytes
        || report.leaf_count != left.descriptor.leaf_count
        || report.left_root_digest != left.descriptor.root_digest
        || report.right_root_digest != right.descriptor.root_digest
        || report.left_sidecar_digest != left.sidecar_digest
        || report.right_sidecar_digest != right.sidecar_digest
    {
        return Err(conflict(
            "generation repair difference is bound to different trees",
        ));
    }
    Ok(())
}

#[derive(Debug, Default)]
struct RepairTotals {
    range_count: u64,
    differing_leaf_count: u64,
    payload_transfer_bytes: u64,
    sidecar_transfer_bytes: u64,
    basis_copy_bytes: u64,
    output_bytes: u64,
}

fn validate_action(file: &GenerationRepairFilePlan, totals: &mut RepairTotals) -> Result<()> {
    match &file.action {
        GenerationRepairFileAction::ReuseWhole => {
            if file.basis.as_ref() != Some(&file.source) {
                return Err(invalid(
                    "generation repair reuse action does not have identical identities",
                ));
            }
            totals.basis_copy_bytes = checked_add(
                totals.basis_copy_bytes,
                file.source.total_output_bytes()?,
                "generation repair basis copy bytes",
            )?;
        }
        GenerationRepairFileAction::ReplaceWhole => {
            if file.basis.as_ref() == Some(&file.source) {
                return Err(invalid(
                    "generation repair replace action is not canonical for an unchanged file",
                ));
            }
            totals.payload_transfer_bytes = checked_add(
                totals.payload_transfer_bytes,
                file.source.bytes,
                "generation repair payload transfer bytes",
            )?;
            totals.sidecar_transfer_bytes = checked_add(
                totals.sidecar_transfer_bytes,
                file.source
                    .merkle
                    .as_ref()
                    .map_or(0, |merkle| merkle.sidecar_bytes),
                "generation repair sidecar transfer bytes",
            )?;
        }
        GenerationRepairFileAction::PatchMerkleRanges {
            difference_report,
            payload_transfer_bytes,
        } => {
            difference_report.validate().map_err(|value| {
                invalid(format!("generation repair difference is invalid: {value}"))
            })?;
            let basis = file.basis.as_ref().ok_or_else(|| {
                invalid("generation repair patch action has no basis file identity")
            })?;
            let (Some(left), Some(right)) = (&basis.merkle, &file.source.merkle) else {
                return Err(invalid(
                    "generation repair patch action requires two Merkle identities",
                ));
            };
            if basis.bytes != file.source.bytes
                || basis.file_digest == file.source.file_digest
                || !compatible_merkle_identities(left, right)
                || left.root_digest == right.root_digest
            {
                return Err(invalid(
                    "generation repair patch identities are incompatible",
                ));
            }
            if difference_report.algorithm != left.algorithm
                || difference_report.algorithm_config_digest != left.algorithm_config_digest
                || difference_report.leaf_bytes != left.leaf_bytes
                || difference_report.payload_bytes != basis.bytes
                || difference_report.leaf_count != left.leaf_count
                || difference_report.left_root_digest != left.root_digest
                || difference_report.right_root_digest != right.root_digest
                || difference_report.left_sidecar_digest != left.sidecar_digest
                || difference_report.right_sidecar_digest != right.sidecar_digest
            {
                return Err(invalid(
                    "generation repair patch report differs from its file identities",
                ));
            }
            let calculated = range_payload_bytes(
                &difference_report.ranges,
                file.source.bytes,
                u64::from(right.leaf_bytes),
            )?;
            if calculated != *payload_transfer_bytes || calculated >= file.source.bytes {
                return Err(invalid(
                    "generation repair patch ranges or byte totals are invalid",
                ));
            }
            totals.range_count = checked_add(
                totals.range_count,
                difference_report.ranges.len() as u64,
                "generation repair range count",
            )?;
            totals.differing_leaf_count = checked_add(
                totals.differing_leaf_count,
                difference_report.differing_leaves,
                "generation repair differing leaves",
            )?;
            totals.payload_transfer_bytes = checked_add(
                totals.payload_transfer_bytes,
                *payload_transfer_bytes,
                "generation repair payload transfer bytes",
            )?;
            totals.sidecar_transfer_bytes = checked_add(
                totals.sidecar_transfer_bytes,
                right.sidecar_bytes,
                "generation repair sidecar transfer bytes",
            )?;
            totals.basis_copy_bytes = checked_add(
                totals.basis_copy_bytes,
                basis.bytes,
                "generation repair basis copy bytes",
            )?;
        }
    }
    Ok(())
}

fn compatible_merkle_identities(
    left: &GenerationRepairMerkleIdentity,
    right: &GenerationRepairMerkleIdentity,
) -> bool {
    left.algorithm == right.algorithm
        && left.algorithm_config_digest == right.algorithm_config_digest
        && left.leaf_bytes == right.leaf_bytes
        && left.leaf_count == right.leaf_count
        && left.sidecar_bytes == right.sidecar_bytes
}

fn range_payload_bytes(ranges: &[LeafRange], payload_bytes: u64, leaf_bytes: u64) -> Result<u64> {
    if leaf_bytes == 0 {
        return Err(invalid("generation repair leaf bytes must be nonzero"));
    }
    let leaf_count = if payload_bytes == 0 {
        1
    } else {
        payload_bytes
            .checked_add(leaf_bytes - 1)
            .ok_or_else(|| limit("generation repair leaf count overflows"))?
            / leaf_bytes
    };
    let mut previous_end = None;
    let mut bytes = 0_u64;
    for range in ranges {
        if range.first >= range.end
            || range.end > leaf_count
            || previous_end.is_some_and(|end| range.first <= end)
        {
            return Err(invalid("generation repair ranges are not canonical"));
        }
        let start = range
            .first
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("generation repair range start overflows"))?
            .min(payload_bytes);
        let end = range
            .end
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("generation repair range end overflows"))?
            .min(payload_bytes);
        bytes = checked_add(
            bytes,
            end.checked_sub(start)
                .ok_or_else(|| invalid("generation repair range underflows"))?,
            "generation repair range bytes",
        )?;
        previous_end = Some(range.end);
    }
    Ok(bytes)
}

pub(crate) fn validate_manifest_transition(
    basis: &ReplicaGenerationManifest,
    source: &ReplicaGenerationManifest,
) -> Result<()> {
    basis.validate()?;
    source.validate()?;
    if source.parent_generation_digest.as_ref() != Some(&basis.generation_digest)
        || source.receiver.seed.canonical_digest() != basis.receiver.seed.canonical_digest()
        || source.receiver.seed.lineage_id != basis.receiver.seed.lineage_id
        || source.receiver.source_id != basis.receiver.source_id
        || source.receiver.term != basis.receiver.term
        || source.receiver.installed_head <= basis.receiver.installed_head
        || source.receiver.revision <= basis.receiver.revision
        || (format_has_merkle(basis.format_version) && !format_has_merkle(source.format_version))
        || (basis.validation_context_digest.is_some() && source.validation_context_digest.is_none())
    {
        return Err(conflict(
            "generation repair source does not strictly extend its basis identity",
        ));
    }
    Ok(())
}

fn validate_transition_identities(
    basis: &GenerationRepairGenerationIdentity,
    source: &GenerationRepairGenerationIdentity,
) -> Result<()> {
    if basis.generation_digest == source.generation_digest
        || basis.seed_digest != source.seed_digest
        || basis.lineage_id != source.lineage_id
        || basis.source_id != source.source_id
        || basis.term != source.term
        || source.installed_head <= basis.installed_head
        || source.revision <= basis.revision
    {
        return Err(invalid(
            "generation repair endpoint transition is inconsistent",
        ));
    }
    Ok(())
}

fn enforce_limits(plan: &GenerationRepairPlan) -> Result<()> {
    let limits = plan.limits;
    for (actual, maximum, label) in [
        (plan.file_count, limits.maximum_files, "file count"),
        (
            plan.removed_file_count,
            limits.maximum_removed_files,
            "removed file count",
        ),
        (plan.range_count, limits.maximum_ranges, "range count"),
        (
            plan.differing_leaf_count,
            limits.maximum_differing_leaves,
            "differing leaf count",
        ),
        (
            plan.payload_transfer_bytes,
            limits.maximum_payload_transfer_bytes,
            "payload transfer bytes",
        ),
        (
            plan.sidecar_transfer_bytes,
            limits.maximum_sidecar_transfer_bytes,
            "sidecar transfer bytes",
        ),
        (
            plan.network_bytes,
            limits.maximum_network_bytes,
            "network bytes",
        ),
        (
            plan.basis_copy_bytes,
            limits.maximum_basis_copy_bytes,
            "basis copy bytes",
        ),
        (
            plan.output_bytes,
            limits.maximum_output_bytes,
            "output bytes",
        ),
    ] {
        if actual > maximum {
            return Err(limit(format!(
                "generation repair {label} exceeds its limit"
            )));
        }
    }
    Ok(())
}

fn update_generation_identity(
    hasher: &mut blake3::Hasher,
    identity: &GenerationRepairGenerationIdentity,
) {
    update_digest(hasher, &identity.generation_digest);
    update_digest(hasher, &identity.receiver_state_digest);
    update_digest(hasher, &identity.seed_digest);
    update_string(hasher, &identity.lineage_id);
    update_string(hasher, &identity.source_id);
    hasher.update(&identity.term.to_be_bytes());
    hasher.update(&identity.installed_head.to_be_bytes());
    hasher.update(&identity.revision.to_be_bytes());
}

fn update_limits(hasher: &mut blake3::Hasher, limits: GenerationRepairPlanLimits) {
    for value in [
        limits.maximum_files,
        limits.maximum_removed_files,
        limits.maximum_ranges,
        limits.maximum_differing_leaves,
        limits.maximum_payload_transfer_bytes,
        limits.maximum_sidecar_transfer_bytes,
        limits.maximum_network_bytes,
        limits.maximum_basis_copy_bytes,
        limits.maximum_output_bytes,
    ] {
        hasher.update(&value.to_be_bytes());
    }
}

fn update_optional_file_identity(
    hasher: &mut blake3::Hasher,
    identity: Option<&GenerationRepairFileIdentity>,
) {
    if let Some(identity) = identity {
        hasher.update(&[1]);
        update_file_identity(hasher, identity);
    } else {
        hasher.update(&[0]);
    }
}

fn update_file_identity(hasher: &mut blake3::Hasher, identity: &GenerationRepairFileIdentity) {
    hasher.update(&identity.bytes.to_be_bytes());
    update_digest(hasher, &identity.file_digest);
    if let Some(merkle) = &identity.merkle {
        hasher.update(&[1]);
        hasher.update(&merkle.algorithm.id.to_be_bytes());
        hasher.update(&merkle.algorithm.version.to_be_bytes());
        update_digest(hasher, &merkle.algorithm_config_digest);
        hasher.update(&merkle.leaf_bytes.to_be_bytes());
        hasher.update(&merkle.leaf_count.to_be_bytes());
        update_digest(hasher, &merkle.root_digest);
        hasher.update(&merkle.sidecar_bytes.to_be_bytes());
        update_digest(hasher, &merkle.sidecar_digest);
    } else {
        hasher.update(&[0]);
    }
}

fn update_action(hasher: &mut blake3::Hasher, action: &GenerationRepairFileAction) {
    match action {
        GenerationRepairFileAction::ReuseWhole => {
            hasher.update(&[0]);
        }
        GenerationRepairFileAction::ReplaceWhole => {
            hasher.update(&[1]);
        }
        GenerationRepairFileAction::PatchMerkleRanges {
            difference_report,
            payload_transfer_bytes,
        } => {
            hasher.update(&[2]);
            update_digest(hasher, &difference_report.report_digest);
            hasher.update(&payload_transfer_bytes.to_be_bytes());
        }
    };
}

fn update_string(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_string(hasher, &digest.algorithm);
    update_string(hasher, &digest.value);
}

fn valid_identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn checked_add(left: u64, right: u64, label: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit(format!("{label} overflow")))
}

fn validate_repair_digest(digest: &Digest, label: &str) -> Result<()> {
    validate_manifest_digest(digest, label)
        .map_err(|value| invalid(format!("generation repair digest is invalid: {value}")))
}

fn validate_repair_path(path: &str) -> Result<()> {
    validate_manifest_path(path)
        .map_err(|value| invalid(format!("generation repair path is invalid: {value}")))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_PLAN_INVALID", message)
}

fn conflict(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_CONFLICT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_LIMIT", message)
}
