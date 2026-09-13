use std::any::Any;
use std::fmt::Debug;

use cognivium_common::{Digest, Result, StableError};
use serde::Serialize;

use crate::{
    ArtifactBuildWorkspace, ArtifactManifest, ArtifactManifestSeed, ExternalWorkspaceUsage,
};

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct ArtifactWorkspacePlan {
    pub maximum_scratch_bytes: u64,
    /// Maximum scratch plus declared final bytes alive at one instant.
    pub maximum_workspace_bytes: u64,
    pub maximum_scratch_entries: u32,
    pub maximum_final_bytes: u64,
    pub final_file_count: u32,
}

impl ArtifactWorkspacePlan {
    pub fn validate(self) -> Result<Self> {
        let combined = self
            .maximum_scratch_bytes
            .checked_add(self.maximum_final_bytes)
            .ok_or_else(|| contract("artifact workspace byte bound overflow"))?;
        let scratch_shape =
            (self.maximum_scratch_bytes == 0) == (self.maximum_scratch_entries == 0);
        if !scratch_shape
            || self.maximum_final_bytes == 0
            || self.final_file_count == 0
            || self.maximum_workspace_bytes < self.maximum_scratch_bytes
            || self.maximum_workspace_bytes < self.maximum_final_bytes
            || self.maximum_workspace_bytes > combined
        {
            return Err(contract("artifact workspace plan shape is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ArtifactWorkspaceVerification {
    pub checked_files: u32,
    pub checked_entries: u64,
    pub checked_pages: u64,
    pub checked_bytes: u64,
    pub full_artifact: bool,
    pub verification_digest: Digest,
}

impl ArtifactWorkspaceVerification {
    pub fn validate(&self, plan: ArtifactWorkspacePlan) -> Result<()> {
        plan.validate()?;
        if self.checked_files > plan.final_file_count
            || self.verification_digest.algorithm != "blake3"
            || self.verification_digest.value.len() != 64
            || !self
                .verification_digest
                .value
                .bytes()
                .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value))
            || (self.full_artifact && self.checked_files != plan.final_file_count)
        {
            return Err(contract(
                "artifact workspace verification disagrees with its frozen plan",
            ));
        }
        Ok(())
    }
}

pub trait ArtifactWorkspaceReceipt: Debug + Send {
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send>;
}

impl<T> ArtifactWorkspaceReceipt for T
where
    T: Debug + Send + 'static,
{
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}

#[derive(Debug)]
pub struct ArtifactWorkspaceBuildOutput {
    pub verification: ArtifactWorkspaceVerification,
    receipt: Box<dyn ArtifactWorkspaceReceipt>,
}

impl ArtifactWorkspaceBuildOutput {
    pub fn new<T>(verification: ArtifactWorkspaceVerification, receipt: T) -> Self
    where
        T: Debug + Send + 'static,
    {
        Self {
            verification,
            receipt: Box::new(receipt),
        }
    }

    pub fn into_receipt<T>(self) -> Result<T>
    where
        T: Debug + Send + 'static,
    {
        self.receipt
            .into_any()
            .downcast::<T>()
            .map(|value| *value)
            .map_err(|_| {
                contract("artifact workspace provider receipt has an unexpected concrete type")
            })
    }
}

pub trait ArtifactWorkspaceProducer: Debug + Send {
    fn plan(&self) -> ArtifactWorkspacePlan;

    fn validate_seed(&self, _seed: &ArtifactManifestSeed) -> Result<()> {
        Ok(())
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput>;
}

#[derive(Debug)]
pub struct ArtifactWorkspacePublishedArtifacts {
    pub manifest: ArtifactManifest,
    pub output: ArtifactWorkspaceBuildOutput,
    pub workspace: ExternalWorkspaceUsage,
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("ARTIFACT_WORKSPACE_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan() -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 100,
            maximum_workspace_bytes: 300,
            maximum_scratch_entries: 2,
            maximum_final_bytes: 200,
            final_file_count: 3,
        }
    }

    #[test]
    fn plan_verification_and_typed_receipt_fail_closed() {
        assert_eq!(plan().validate().unwrap(), plan());
        for invalid in [
            ArtifactWorkspacePlan {
                maximum_scratch_entries: 0,
                ..plan()
            },
            ArtifactWorkspacePlan {
                maximum_workspace_bytes: 301,
                ..plan()
            },
            ArtifactWorkspacePlan {
                final_file_count: 0,
                ..plan()
            },
        ] {
            assert_eq!(
                invalid.validate().unwrap_err().code,
                "ARTIFACT_WORKSPACE_CONTRACT"
            );
        }
        let verification = ArtifactWorkspaceVerification {
            checked_files: 3,
            checked_entries: 7,
            checked_pages: 2,
            checked_bytes: 900,
            full_artifact: true,
            verification_digest: Digest::blake3(b"verification"),
        };
        verification.validate(plan()).unwrap();
        let mut noncanonical = verification.clone();
        noncanonical
            .verification_digest
            .value
            .make_ascii_uppercase();
        assert_eq!(
            noncanonical.validate(plan()).unwrap_err().code,
            "ARTIFACT_WORKSPACE_CONTRACT"
        );
        let output = ArtifactWorkspaceBuildOutput::new(verification.clone(), 41_u64);
        assert_eq!(output.into_receipt::<u64>().unwrap(), 41);
        let output = ArtifactWorkspaceBuildOutput::new(verification, 41_u64);
        assert_eq!(
            output.into_receipt::<String>().unwrap_err().code,
            "ARTIFACT_WORKSPACE_CONTRACT"
        );
    }
}
