//! Explicit recovery phase; never infer unbound Catalog truth from a file.
use cognivium_index_api::ArtifactQuarantineReceipt;

use super::*;

impl PreparedRetentionBuild {
    /// Caller must hold its lifecycle admission and prove the frozen generation
    /// is still Building, with no bound artifact and no successful Ready key.
    /// Retain this preparation and its source, then call `publish_and_open`.
    /// Return the physical receipt separately so a later rebuild failure cannot
    /// erase work already completed. No key-only quarantine fallback is allowed.
    pub fn quarantine_interrupted_publication(
        &self,
        store: &dyn ArtifactStore,
    ) -> Result<ArtifactQuarantineReceipt> {
        self.with_interrupted_publication_budget(|seed, budget| {
            let claim = store.claim_interrupted_publication(seed, budget)?;
            if claim.key() != &seed.key {
                return Err(contract("retention interrupted claim key disagrees"));
            }
            budget.check_deadline()?;
            claim.quarantine("retention interrupted publication before Ready")
        })
    }

    /// Trusted lifecycle owners may prepare and complete a backend-specific
    /// recovery claim in separate phases. The original ledger cannot escape
    /// the callback or be refilled; a file never supplies Catalog authority.
    pub fn with_interrupted_publication_budget<T>(
        &self,
        operation: impl FnOnce(
            &cognivium_index_api::ArtifactManifestSeed,
            &mut cognivium_common::ResourceBudget,
        ) -> Result<T>,
    ) -> Result<T> {
        self.deadline.check()?;
        self.verification.with_budget(|_| Ok(()))?;
        if self.algorithm.plan() != &self.plan
            || self.source.authority() != &self.plan.authority
            || !self.source.shares_parent_memory(&self.memory)
            || !self.algorithm.shares_parent_memory(&self.memory)
            || !self.verification.shares_parent_memory(&self.memory)
            || self.verification.snapshot()?.deadline != self.deadline
        {
            return Err(contract(
                "retention interrupted publication identity changed",
            ));
        }
        self.verification
            .with_budget(|budget| operation(&self.plan.seed, budget))
    }
}
