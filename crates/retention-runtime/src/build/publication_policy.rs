//! Bound execution policy, separate from the provider's immutable build plan.
use cognivium_index_api::ArtifactQuarantineReceipt;

use super::*;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum RetentionPublicationPolicy {
    #[default]
    Immediate,
    Batched {
        participants: usize,
    },
}

impl RetentionPublicationPolicy {
    pub fn validate(self) -> Result<()> {
        if let Self::Batched { participants } = self
            && !(1..=8).contains(&participants)
        {
            return Err(contract("retention publication participants must be 1..=8"));
        }
        Ok(())
    }

    fn memory_bytes(self, store: &dyn ArtifactStore, plan: &RetentionBuildPlan) -> Result<usize> {
        self.validate()?;
        match self {
            Self::Immediate => Ok(0),
            Self::Batched { participants } => {
                let bytes = store.workspace_sync_memory_bytes(plan.workspace, participants)?;
                if bytes == 0 {
                    return Err(contract("batched publication memory cannot be zero"));
                }
                Ok(bytes)
            }
        }
    }
}

#[derive(Debug)]
pub struct PreparedRetentionPublication<'store> {
    build: PreparedRetentionBuild,
    store: &'store dyn ArtifactStore,
    policy: RetentionPublicationPolicy,
    additional_memory: usize,
    plan: RetentionBuildPlan,
    original_operation_memory: usize,
}

impl PreparedRetentionBuild {
    /// Freezes both the store and its resource quote. The borrowed store cannot
    /// be substituted at publish or recovery time. Does not change the provider
    /// plan or reserve a second parent pool.
    pub fn bind_publication(
        mut self,
        store: &dyn ArtifactStore,
        policy: RetentionPublicationPolicy,
    ) -> Result<PreparedRetentionPublication<'_>> {
        self.deadline.check()?;
        let additional_memory = policy.memory_bytes(store, &self.plan)?;
        let original_operation_memory = self.operation_memory;
        let mut plan = self.plan.clone();
        if policy != RetentionPublicationPolicy::Immediate {
            plan.maximum_operation_memory_bytes = plan
                .maximum_operation_memory_bytes
                .checked_add(
                    u64::try_from(additional_memory)
                        .map_err(|_| limit("publication fee exceeds u64"))?,
                )
                .ok_or_else(|| limit("publication peak overflows"))?
                .max(original_operation_memory as u64);
        }
        plan.validate(self.limits)?;
        let peak = usize::try_from(plan.maximum_operation_memory_bytes)
            .map_err(|_| limit("publication peak exceeds address space"))?
            .max(original_operation_memory);
        drop(self.memory.reserve(peak)?);
        self.operation_memory = peak;
        Ok(PreparedRetentionPublication {
            build: self,
            store,
            policy,
            additional_memory,
            plan,
            original_operation_memory,
        })
    }
}

impl PreparedRetentionPublication<'_> {
    pub fn plan(&self) -> &RetentionBuildPlan {
        &self.plan
    }
    pub fn policy(&self) -> RetentionPublicationPolicy {
        self.policy
    }
    pub fn additional_memory_bytes(&self) -> usize {
        self.additional_memory
    }

    fn validate_frozen(&self) -> Result<()> {
        self.build.deadline.check()?;
        let bytes = self.policy.memory_bytes(self.store, &self.build.plan)?;
        if bytes != self.additional_memory {
            return Err(contract("bound publication resource quote changed"));
        }
        let mut expected = self.build.plan.clone();
        if self.policy != RetentionPublicationPolicy::Immediate {
            expected.maximum_operation_memory_bytes = expected
                .maximum_operation_memory_bytes
                .checked_add(bytes as u64)
                .ok_or_else(|| limit("publication peak overflows"))?
                .max(self.original_operation_memory as u64);
        }
        expected.validate(self.build.limits)?;
        if expected != self.plan {
            return Err(contract("bound publication plan changed"));
        }
        Ok(())
    }

    pub fn publish_and_open(self) -> Result<VerifiedRetentionBuild> {
        self.validate_frozen()?;
        self.build
            .publish_and_open_with_policy(self.store, self.policy)
    }

    pub fn quarantine_interrupted_publication(&self) -> Result<ArtifactQuarantineReceipt> {
        self.validate_frozen()?;
        self.build.quarantine_interrupted_publication(self.store)
    }
}
