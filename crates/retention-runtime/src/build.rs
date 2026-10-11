use std::sync::Arc;

use cognivium_common::{
    Deadline, MemoryReservation, Result, SharedMemoryBudget, SharedResourceBudget,
};
use cognivium_index_api::{ArtifactManifest, ArtifactStore};
use cognivium_retention_api::source::RetentionGenerationSource;

use crate::{
    MAX_RETENTION_CONFIG_BYTES, OpenedRetentionProvider, PreparedRetentionOpen,
    RETENTION_ARTIFACT_INDEX_ID, RetentionArtifactOpenBinding, RetentionBuildAlgorithm,
    RetentionBuildLimits, RetentionBuildPlan, RetentionBuildRequest, RetentionFactoryRegistry,
    RetentionOpenRequest, RetentionPublicationProof, contract, limit,
};

mod publication_policy;
mod recovery;
pub use publication_policy::{PreparedRetentionPublication, RetentionPublicationPolicy};

#[derive(Debug)]
pub struct PreparedRetentionBuild {
    algorithm: Box<dyn RetentionBuildAlgorithm>,
    opener: PreparedRetentionOpen,
    plan: RetentionBuildPlan,
    source: Arc<dyn RetentionGenerationSource>,
    verification: SharedResourceBudget,
    memory: SharedMemoryBudget,
    deadline: Deadline,
    operation_memory: usize,
    limits: RetentionBuildLimits,
    _reservation: MemoryReservation,
}

/// Only the checked publish + final range-open path may construct this value.
#[derive(Debug)]
pub struct VerifiedRetentionBuild {
    manifest: ArtifactManifest,
    proof: RetentionPublicationProof,
    opened: OpenedRetentionProvider,
    _reservation: MemoryReservation,
}

impl VerifiedRetentionBuild {
    pub fn manifest(&self) -> &ArtifactManifest {
        &self.manifest
    }
    pub fn proof(&self) -> &RetentionPublicationProof {
        &self.proof
    }
    pub fn opened(&self) -> &OpenedRetentionProvider {
        &self.opened
    }
}

impl RetentionFactoryRegistry {
    pub fn prepare_build(
        &self,
        request: RetentionBuildRequest<'_>,
        verification: SharedResourceBudget,
    ) -> Result<PreparedRetentionBuild> {
        request.deadline.check()?;
        request.limits.validate()?;
        if !verification.shares_parent_memory(self.memory())
            || verification.snapshot()?.deadline != request.deadline
        {
            return Err(contract(
                "retention build verification account or deadline disagrees",
            ));
        }
        verification.with_budget(|_| Ok(()))?;
        let authority = request.source.authority();
        authority.validate()?;
        if !request.source.shares_parent_memory(self.memory()) {
            return Err(contract(
                "retention build source uses another parent account",
            ));
        }
        let seed = request.seed;
        let descriptor = request.descriptor;
        if seed.key.index_id.as_str() != RETENTION_ARTIFACT_INDEX_ID
            || seed.key.generation != descriptor.generation
            || seed.provider != descriptor.provider
            || seed.format.major != descriptor.format.major
            || seed.format.minor != descriptor.format.minor
            || seed.descriptor_digest != descriptor.canonical_digest()
            || seed.config_digest != descriptor.config_digest
            || seed.watermark.base_seq.0 != authority.head
            || seed.watermark.delta_seq != seed.watermark.base_seq
            || seed.watermark.schema_generation.0 == 0
            || seed.watermark.policy_generation.0 == 0
        {
            return Err(contract(
                "retention build seed disagrees with registration or source",
            ));
        }
        let opener = self.prepare_open(RetentionOpenRequest {
            descriptor,
            provider_config: request.provider_config,
            base_seq: seed.watermark.base_seq,
            delta: request.delta,
            deadline: request.deadline,
        })?;
        if opener.plan().memory.aggregate_peak()? as u64
            > request.limits.maximum_operation_memory_bytes
        {
            return Err(limit(
                "retention final open exceeds build operation memory limit",
            ));
        }
        let reservation = self
            .memory()
            .reserve(2 * MAX_RETENTION_CONFIG_BYTES + 16 * 1024)?;
        let factory = self.factory_for(&descriptor.provider)?;
        let algorithm = factory.prepare_build(&request)?;
        request.deadline.check()?;
        let plan = algorithm.plan();
        plan.validate(request.limits)?;
        if plan.seed != *seed
            || plan.authority != *authority
            || !algorithm.shares_parent_memory(self.memory())
            || !factory.shares_parent_memory(self.memory())
            || !request.source.shares_parent_memory(self.memory())
        {
            return Err(contract(
                "retention build algorithm identity or parent memory changed",
            ));
        }
        let operation_memory = usize::try_from(plan.maximum_operation_memory_bytes)
            .map_err(|_| limit("retention build memory exceeds address space"))?
            .max(opener.plan().memory.aggregate_peak()?);
        if operation_memory as u64 > request.limits.maximum_operation_memory_bytes {
            return Err(limit(
                "retention final open exceeds build operation memory limit",
            ));
        }
        drop(self.memory().reserve(operation_memory)?);
        Ok(PreparedRetentionBuild {
            plan: plan.clone(),
            algorithm,
            opener,
            source: request.source,
            verification,
            memory: self.memory().clone(),
            deadline: request.deadline,
            operation_memory,
            limits: request.limits,
            _reservation: reservation,
        })
    }
}

impl PreparedRetentionBuild {
    pub fn plan(&self) -> &RetentionBuildPlan {
        &self.plan
    }

    pub fn publish_and_open(self, store: &dyn ArtifactStore) -> Result<VerifiedRetentionBuild> {
        self.publish_and_open_with_policy(store, RetentionPublicationPolicy::Immediate)
    }

    fn publish_and_open_with_policy(
        self,
        store: &dyn ArtifactStore,
        policy: RetentionPublicationPolicy,
    ) -> Result<VerifiedRetentionBuild> {
        self.deadline.check()?;
        self.verification.with_budget(|_| Ok(()))?;
        if self.algorithm.plan() != &self.plan
            || self.source.authority() != &self.plan.authority
            || !self.source.shares_parent_memory(&self.memory)
            || !self.algorithm.shares_parent_memory(&self.memory)
        {
            return Err(contract(
                "retention frozen build plan, source, or parent changed",
            ));
        }
        drop(self.memory.reserve(self.operation_memory)?);
        self.source.preflight_replay(self.deadline)?;
        let operation = self.algorithm.into_operation(self.verification.clone())?;
        if operation.producer.plan() != self.plan.workspace {
            return Err(contract("retention producer workspace plan changed"));
        }
        operation.producer.validate_seed(&self.plan.seed)?;
        self.deadline.check()?;
        let published = match policy {
            RetentionPublicationPolicy::Immediate => {
                store.publish_workspace(self.plan.seed.clone(), operation.producer)?
            }
            RetentionPublicationPolicy::Batched { participants } => store
                .publish_workspace_with_sync(
                    self.plan.seed.clone(),
                    operation.producer,
                    &self.memory,
                    participants,
                )?,
        };
        self.deadline.check()?;
        let manifest = published.manifest;
        let usage = published.workspace;
        if manifest.body.seed != self.plan.seed
            || manifest.body.total_bytes == 0
            || manifest.body.total_bytes > self.plan.workspace.maximum_final_bytes
            || manifest.body.files.len() != self.plan.workspace.final_file_count as usize
            || usage.workspace_peak_bytes > self.plan.workspace.maximum_workspace_bytes
            || usage.scratch_peak_bytes > self.plan.workspace.maximum_scratch_bytes
            || usage.scratch_peak_entries > self.plan.workspace.maximum_scratch_entries
            || usage.final_written_bytes != manifest.body.total_bytes
        {
            return Err(contract(
                "retention published manifest or workspace violates frozen plan",
            ));
        }
        let staging = published.output.verification.clone();
        staging.validate(self.plan.workspace)?;
        if !staging.full_artifact || staging.checked_bytes == 0 {
            return Err(contract("retention staging proof is incomplete"));
        }
        let proof = operation.normalizer.normalize(published.output)?;
        if proof.authority != self.plan.authority
            || !proof.verification.full_artifact
            || proof.verification.checked_bytes != staging.checked_bytes
            || proof.verification.checked_pages != staging.checked_pages
            || proof.publication_digest != staging.verification_digest
        {
            return Err(contract(
                "retention publication proof disagrees with staging",
            ));
        }
        self.deadline.check()?;
        let opened = self.verification.with_budget(|budget| {
            self.opener.open_with_seed(
                store,
                RetentionArtifactOpenBinding {
                    manifest_digest: &manifest.manifest_digest,
                    total_bytes: manifest.body.total_bytes,
                    authority: &proof.authority,
                    verification: &proof.verification,
                },
                budget,
                Some(&self.plan.seed),
            )
        })?;
        if self.source.authority() != &self.plan.authority
            || !self.source.shares_parent_memory(&self.memory)
        {
            return Err(contract(
                "retention source changed before final verification completed",
            ));
        }
        self.deadline.check()?;
        Ok(VerifiedRetentionBuild {
            manifest,
            proof,
            opened,
            _reservation: self._reservation,
        })
    }
}
