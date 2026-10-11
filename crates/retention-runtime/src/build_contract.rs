use std::sync::Arc;

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget, SharedResourceBudget};
use cognivium_index_api::{
    ArtifactManifestSeed, ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan,
    ArtifactWorkspaceProducer,
};
use cognivium_retention_api::delta::RetentionDeltaLimits;
use cognivium_retention_api::source::RetentionGenerationSource;
use cognivium_retention_api::{
    RetentionAuthorityBinding, RetentionDescriptor, RetentionVerificationReport,
};

use crate::{contract, limit};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionBuildLimits {
    pub maximum_workspace_bytes: u64,
    pub maximum_external_scratch_bytes: u64,
    pub maximum_combined_device_bytes: u64,
    pub maximum_operation_memory_bytes: u64,
}

impl RetentionBuildLimits {
    pub fn validate(self) -> Result<()> {
        if self.maximum_workspace_bytes == 0
            || self.maximum_combined_device_bytes == 0
            || self.maximum_operation_memory_bytes == 0
        {
            return Err(contract("retention build resource limits are invalid"));
        }
        Ok(())
    }
}

pub struct RetentionBuildRequest<'a> {
    pub descriptor: &'a RetentionDescriptor,
    pub provider_config: &'a [u8],
    pub seed: &'a ArtifactManifestSeed,
    pub source: Arc<dyn RetentionGenerationSource>,
    pub delta: RetentionDeltaLimits,
    pub limits: RetentionBuildLimits,
    pub deadline: Deadline,
}

impl std::fmt::Debug for RetentionBuildRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetentionBuildRequest")
            .field("descriptor", self.descriptor)
            .field("config_bytes", &self.provider_config.len())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionBuildPlan {
    pub seed: ArtifactManifestSeed,
    pub authority: RetentionAuthorityBinding,
    pub workspace: ArtifactWorkspacePlan,
    pub maximum_external_scratch_bytes: u64,
    pub maximum_combined_device_bytes: u64,
    pub maximum_operation_memory_bytes: u64,
}

impl RetentionBuildPlan {
    pub fn validate(&self, limits: RetentionBuildLimits) -> Result<()> {
        limits.validate()?;
        self.workspace.validate()?;
        self.authority.validate()?;
        let device = self
            .workspace
            .maximum_workspace_bytes
            .checked_add(self.maximum_external_scratch_bytes)
            .ok_or_else(|| limit("retention combined device plan overflows"))?;
        if self.maximum_operation_memory_bytes == 0 || device != self.maximum_combined_device_bytes
        {
            return Err(contract(
                "retention build plan resource shape is inconsistent",
            ));
        }
        if self.workspace.maximum_workspace_bytes > limits.maximum_workspace_bytes
            || self.maximum_external_scratch_bytes > limits.maximum_external_scratch_bytes
            || device > limits.maximum_combined_device_bytes
            || self.maximum_operation_memory_bytes > limits.maximum_operation_memory_bytes
        {
            return Err(limit(
                "retention build plan exceeds requested resource limits",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionPublicationProof {
    pub authority: RetentionAuthorityBinding,
    pub verification: RetentionVerificationReport,
    pub publication_digest: Digest,
    /// Provider-neutral evidence from this physical build attempt. Providers
    /// that cannot observe the work leave this as `None`, never a synthetic
    /// all-zero receipt.
    pub physical_observation: Option<RetentionBuildPhysicalObservation>,
}

/// Fixed-width, operation-local evidence for recomputable build scratch.
///
/// Count fields add across sequential provider components; live fields are
/// maxima because the components do not execute concurrently. This receipt is
/// diagnostic evidence and is deliberately outside every durable identity.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetentionBuildPhysicalObservation {
    pub scratch_runs_created: u64,
    pub scratch_runs_verified: u64,
    pub scratch_runs_removed: u64,
    pub scratch_file_sync_calls: u64,
    pub scratch_directory_sync_calls: u64,
    pub recomputable_run_sync_skips: u64,
    pub scratch_workspaces_created: u64,
    pub scratch_workspaces_removed: u64,
    pub scratch_workspace_parent_syncs_completed: u64,
    pub scratch_owner_markers_installed: u64,
    pub scratch_peak_live_run_files: u64,
    pub scratch_peak_live_run_bytes: u64,
}

impl RetentionBuildPhysicalObservation {
    pub fn checked_merge(self, next: Self) -> Result<Self> {
        macro_rules! add {
            ($field:ident) => {
                self.$field
                    .checked_add(next.$field)
                    .ok_or_else(|| contract("retention physical observation overflows"))?
            };
        }
        Ok(Self {
            scratch_runs_created: add!(scratch_runs_created),
            scratch_runs_verified: add!(scratch_runs_verified),
            scratch_runs_removed: add!(scratch_runs_removed),
            scratch_file_sync_calls: add!(scratch_file_sync_calls),
            scratch_directory_sync_calls: add!(scratch_directory_sync_calls),
            recomputable_run_sync_skips: add!(recomputable_run_sync_skips),
            scratch_workspaces_created: add!(scratch_workspaces_created),
            scratch_workspaces_removed: add!(scratch_workspaces_removed),
            scratch_workspace_parent_syncs_completed: add!(
                scratch_workspace_parent_syncs_completed
            ),
            scratch_owner_markers_installed: add!(scratch_owner_markers_installed),
            scratch_peak_live_run_files: self
                .scratch_peak_live_run_files
                .max(next.scratch_peak_live_run_files),
            scratch_peak_live_run_bytes: self
                .scratch_peak_live_run_bytes
                .max(next.scratch_peak_live_run_bytes),
        })
    }
}

pub trait RetentionPublicationNormalizer: std::fmt::Debug + Send {
    fn normalize(
        self: Box<Self>,
        output: ArtifactWorkspaceBuildOutput,
    ) -> Result<RetentionPublicationProof>;
}

#[derive(Debug)]
pub struct RetentionBuildOperation {
    pub producer: Box<dyn ArtifactWorkspaceProducer>,
    pub normalizer: Box<dyn RetentionPublicationNormalizer>,
}

pub trait RetentionBuildAlgorithm: std::fmt::Debug + Send {
    fn plan(&self) -> &RetentionBuildPlan;
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool;
    fn into_operation(
        self: Box<Self>,
        verification: SharedResourceBudget,
    ) -> Result<RetentionBuildOperation>;
}

#[cfg(test)]
mod tests {
    use super::RetentionBuildPhysicalObservation;

    #[test]
    fn physical_observation_adds_counts_and_takes_live_maxima() {
        let left = RetentionBuildPhysicalObservation {
            scratch_runs_created: 2,
            scratch_peak_live_run_files: 7,
            scratch_peak_live_run_bytes: 11,
            ..Default::default()
        };
        let right = RetentionBuildPhysicalObservation {
            scratch_runs_created: 3,
            scratch_peak_live_run_files: 5,
            scratch_peak_live_run_bytes: 13,
            ..Default::default()
        };
        let merged = left.checked_merge(right).unwrap();
        assert_eq!(merged.scratch_runs_created, 5);
        assert_eq!(merged.scratch_peak_live_run_files, 7);
        assert_eq!(merged.scratch_peak_live_run_bytes, 13);
    }

    #[test]
    fn physical_observation_rejects_count_overflow() {
        let left = RetentionBuildPhysicalObservation {
            scratch_file_sync_calls: u64::MAX,
            ..Default::default()
        };
        let right = RetentionBuildPhysicalObservation {
            scratch_file_sync_calls: 1,
            ..Default::default()
        };
        assert!(left.checked_merge(right).is_err());
    }
}
