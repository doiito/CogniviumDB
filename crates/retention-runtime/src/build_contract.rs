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
