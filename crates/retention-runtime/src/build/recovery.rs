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
        self.verification.with_budget(|budget| {
            let claim = store.claim_interrupted_publication(&self.plan.seed, budget)?;
            if claim.key() != &self.plan.seed.key {
                return Err(contract("retention interrupted claim key disagrees"));
            }
            budget.check_deadline()?;
            claim.quarantine("retention interrupted publication before Ready")
        })
    }
}
