//! The original lifecycle permit spans claim, revalidation and opaque mutation.
use super::*;
use cognivium_index_api::ArtifactQuarantineReceipt;
use cognivium_index_artifact_local::EncryptedWorkspacePublicationPlan;
use cognivium_retention_runtime::PreparedRetentionBuild;

#[derive(Default)]
pub(super) struct Recovery {
    pub moved: Option<ArtifactQuarantineReceipt>,
    durable: bool,
}
impl Recovery {
    pub fn uncertain(&self) -> bool {
        self.moved.is_some() && !self.durable
    }
}
impl EncryptedDatabaseRuntime {
    pub(super) fn recover_retention_build(
        &self,
        context: &context::Context,
        prepared: &PreparedRetentionBuild,
        physical: &EncryptedWorkspacePublicationPlan<'_>,
        progress: &mut Recovery,
        authorization: Option<&dyn crate::QueryIdentityVerifier>,
    ) -> Result<()> {
        if let Some(authorization) = authorization {
            authorization.verify(context.deadline)?;
        }
        self.require_build_current(context)?;
        let claim = prepared
            .with_interrupted_publication_budget(|seed, work| {
                physical.prepare_interrupted_publication(seed, work)
            })
            .map_err(retention_runtime::runtime_error)?;
        let Some(claim) = claim else {
            return Ok(());
        };
        // All lock/probe/manifest I/O completed outside Engine. Hold the real
        // exclusive inode claim while rechecking the original None/Building.
        self.require_build_current(context)?;
        if let Some(authorization) = authorization {
            authorization.verify(context.deadline)?;
        }
        claim
            .require_original_plan(physical)
            .map_err(retention_runtime::runtime_error)?;
        let receipt = prepared
            .with_interrupted_publication_budget(|_, work| {
                work.check_deadline()?;
                claim.quarantine(
                    "encrypted retention interrupted before Ready",
                    &mut progress.moved,
                )
            })
            .map_err(retention_runtime::runtime_error)?;
        progress.durable = true;
        debug_assert_eq!(progress.moved, Some(receipt));
        Ok(())
    }
}
