use cognivium_common::{Result, SharedMemoryBudget, SharedResourceBudget, StableError};
use cognivium_external_sort::{DuplicatePolicy, ScratchRoot, SortPlan, SourceShape};
use cognivium_index_api::ArtifactWorkspaceBuildOutput;
use cognivium_retention_api::RetentionVerificationReport;
use cognivium_retention_runtime::{
    RetentionBuildAlgorithm, RetentionBuildOperation, RetentionBuildPhysicalObservation,
    RetentionBuildPlan, RetentionBuildRequest, RetentionPublicationNormalizer,
    RetentionPublicationProof,
};

use crate::build::{
    LocatorScratchReadLimits, RetentionBuildResources, RetentionExternalGenerationBuildRequest,
    RetentionExternalGenerationPolicies, plan_external_retention_generation,
    profile_retention_generation_source,
};
use crate::generation::RetentionScrubResources;
use crate::provider::{PagedRetentionResources, plan_paged_retention_open};
use crate::publication::{
    RetentionGenerationPublicationReceipt, RetentionGenerationWorkspaceProducer,
};

#[derive(Debug, Clone)]
pub struct PagedRetentionBuildServices {
    pub scratch: ScratchRoot,
    pub policies: RetentionExternalGenerationPolicies,
    pub locator_reads: LocatorScratchReadLimits,
    pub emergency_reserve_bytes: u64,
    pub source_recovery: RetentionBuildSourceRecovery,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionBuildSourceRecovery {
    Unproven,
    /// Restart re-captures the same fixed authority and rebuilds all scratch.
    FixedAuthorityRestart,
}

impl PagedRetentionBuildServices {
    pub fn validate(&self) -> Result<()> {
        self.locator_reads.validate()?;
        for policy in [
            self.policies.schedule,
            self.policies.chunk,
            self.policies.evidence,
            self.policies.claim,
        ] {
            if policy.duplicate_policy != DuplicatePolicy::Reject {
                return Err(contract(
                    "retention construction must reject duplicate keys",
                ));
            }
            SortPlan::build(
                SourceShape {
                    records: 0,
                    key_bytes: 0,
                    value_bytes: 0,
                    maximum_key_bytes: 0,
                    maximum_value_bytes: 0,
                },
                policy,
            )?;
            if policy.scratch_run_durability
                == cognivium_external_sort::ScratchRunDurability::Recomputable
                && self.source_recovery != RetentionBuildSourceRecovery::FixedAuthorityRestart
            {
                return Err(contract(
                    "recomputable retention runs require fixed-authority restart recovery",
                ));
            }
        }
        Ok(())
    }
}

pub(super) fn prepare(
    resources: &PagedRetentionResources,
    services: &PagedRetentionBuildServices,
    request: &RetentionBuildRequest<'_>,
    scratch_encryption: Option<&cognivium_external_sort::ScratchEncryption>,
) -> Result<Box<dyn RetentionBuildAlgorithm>> {
    services.validate()?;
    request.deadline.check()?;
    let native = plan_paged_retention_open(
        request.descriptor,
        request.provider_config,
        resources.codecs(),
    )?;
    let static_build =
        crate::build::plan_retention_generation(native.config.generation, resources.codecs())?;
    // The declared file capacities are upper bounds, not the cost of every
    // source. Reject impossible requests before scanning, then validate the
    // actual profiled workspace below and its physical publication quote later.
    let minimum_workspace = native
        .config
        .generation
        .publication_workspace([0; 4], static_build)?;
    if minimum_workspace.maximum_workspace_bytes > request.limits.maximum_workspace_bytes
        || static_build.maximum_operation_memory_bytes as u64
            > request.limits.maximum_operation_memory_bytes
    {
        return Err(StableError {
            code: "RETENTION_OPEN_LIMIT".into(),
            message: "retention minimum workspace or buffer memory exceeds build limits".into(),
            retryable: true,
        });
    }
    let mut build_resources = RetentionBuildResources::new(
        resources.memory().clone(),
        resources.codecs().clone(),
        services.locator_reads,
    )?;
    if let Some(encryption) = scratch_encryption {
        build_resources = build_resources
            .with_scratch_encryption(encryption.for_generation(request.seed.key.generation.0)?);
    }
    let profiled = profile_retention_generation_source(
        request.source.clone(),
        resources.memory(),
        request.deadline,
    )?;
    let expected = plan_external_retention_generation(
        &profiled.tables,
        services.policies,
        native.config.generation,
        &build_resources,
    )?;
    let verification_memory = native
        .memory
        .retained_bytes
        .checked_add(native.memory.verify_operation_peak_bytes)
        .ok_or_else(|| contract("retention staging verification memory overflows"))?;
    let plan = RetentionBuildPlan {
        seed: request.seed.clone(),
        authority: profiled.authority,
        workspace: expected.publication_workspace,
        maximum_external_scratch_bytes: expected.maximum_external_scratch_bytes,
        maximum_combined_device_bytes: expected
            .publication_workspace
            .maximum_workspace_bytes
            .checked_add(expected.maximum_external_scratch_bytes)
            .ok_or_else(|| contract("retention publication device bound overflows"))?,
        maximum_operation_memory_bytes: expected
            .maximum_combined_memory_bytes
            .max(verification_memory),
    };
    plan.validate(request.limits)?;
    Ok(Box::new(PagedBuildAlgorithm {
        plan,
        request: RetentionExternalGenerationBuildRequest {
            sources: profiled.tables,
            policies: services.policies,
            config: native.config.generation,
            expected,
            emergency_reserve_bytes: services.emergency_reserve_bytes,
            deadline: request.deadline,
        },
        build_resources,
        scratch: services.scratch.clone(),
        scrub_resources: RetentionScrubResources::new(
            resources.memory().clone(),
            resources.codecs().clone(),
        )?,
        scrub_config: native.config.verification,
    }))
}

#[derive(Debug)]
struct PagedBuildAlgorithm {
    plan: RetentionBuildPlan,
    request: RetentionExternalGenerationBuildRequest,
    build_resources: RetentionBuildResources,
    scratch: ScratchRoot,
    scrub_resources: RetentionScrubResources,
    scrub_config: crate::generation::RetentionGenerationScrubConfig,
}

impl RetentionBuildAlgorithm for PagedBuildAlgorithm {
    fn plan(&self) -> &RetentionBuildPlan {
        &self.plan
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.build_resources.memory().shares_account(memory)
    }
    fn into_operation(
        self: Box<Self>,
        verification: SharedResourceBudget,
    ) -> Result<RetentionBuildOperation> {
        if !verification.shares_parent_memory(self.build_resources.memory())
            || verification.snapshot()?.deadline != self.request.deadline
        {
            return Err(contract(
                "retention verification budget differs from prepared build",
            ));
        }
        let expected = self.request.expected;
        let producer = RetentionGenerationWorkspaceProducer::new(
            self.plan.seed.clone(),
            self.plan.authority.clone(),
            self.request,
            self.build_resources,
            self.scratch,
            self.scrub_resources,
            self.scrub_config,
            verification,
        )?;
        Ok(RetentionBuildOperation {
            producer: Box::new(producer),
            normalizer: Box::new(Normalizer {
                plan: self.plan,
                expected,
            }),
        })
    }
}

#[derive(Debug)]
struct Normalizer {
    plan: RetentionBuildPlan,
    expected: crate::build::RetentionExternalGenerationBuildPlan,
}

impl RetentionPublicationNormalizer for Normalizer {
    fn normalize(
        self: Box<Self>,
        output: ArtifactWorkspaceBuildOutput,
    ) -> Result<RetentionPublicationProof> {
        let staging = output.verification.clone();
        let receipt = output.into_receipt::<RetentionGenerationPublicationReceipt>()?;
        let build = &receipt.build;
        if receipt.authority != self.plan.authority
            || build.generation.generation != self.plan.seed.key.generation.0
            || build.generation.base_seq != self.plan.authority.head
            || !receipt.scrub.full_artifact
            || receipt.scrub.checked_files != self.plan.workspace.final_file_count
            || receipt.scrub.checked_records != build.generation.records
            || staging.checked_entries != receipt.scrub.checked_records
            || receipt.publication_digest
                != crate::publication::publication_digest(
                    &self.plan.seed,
                    &receipt.authority,
                    build,
                    &receipt.scrub,
                )
            || staging.verification_digest != receipt.publication_digest
        {
            return Err(contract(
                "retention native publication receipt violates frozen identity",
            ));
        }
        for (index, table) in build.tables.iter().enumerate() {
            let source = self.expected.tables[index].source;
            if table.source_snapshot != source.snapshot
                || table.source_records != source.records
                || table.table.table != source.table
                || table.table.records != source.records
                || table.table != build.generation.tables[index]
            {
                return Err(contract("retention native receipt source shape changed"));
            }
            crate::build::validate_sort_io(self.expected.tables[index], table.sort_io)?;
        }
        let physical_observation = build.tables.iter().try_fold(
            RetentionBuildPhysicalObservation::default(),
            |aggregate, table| {
                let sort = table.sort_io;
                aggregate.checked_merge(RetentionBuildPhysicalObservation {
                    scratch_runs_created: sort.runs_created,
                    scratch_runs_verified: sort.runs_verified,
                    scratch_runs_removed: sort.runs_removed,
                    scratch_file_sync_calls: sort.file_sync_calls,
                    scratch_directory_sync_calls: sort.directory_sync_calls,
                    recomputable_run_sync_skips: sort.recomputable_run_sync_skips,
                    scratch_workspaces_created: sort.workspaces_created,
                    scratch_workspaces_removed: sort.workspaces_removed,
                    scratch_workspace_parent_syncs_completed: sort.workspace_parent_syncs_completed,
                    scratch_owner_markers_installed: sort.owner_markers_installed,
                    scratch_peak_live_run_files: u64::from(sort.peak_live_run_files),
                    scratch_peak_live_run_bytes: sort.peak_live_run_bytes,
                })
            },
        )?;
        let checked_bytes = receipt
            .scrub
            .sequential_read_bytes
            .checked_add(receipt.scrub.relationship_read_bytes)
            .ok_or_else(|| contract("retention verification receipt bytes overflow"))?;
        Ok(RetentionPublicationProof {
            authority: receipt.authority,
            verification: RetentionVerificationReport {
                checked_artifacts: receipt.scrub.checked_artifacts,
                checked_dependencies: receipt.scrub.checked_dependencies,
                checked_pages: receipt.scrub.checked_pages,
                checked_bytes,
                full_artifact: true,
            },
            publication_digest: receipt.publication_digest,
            physical_observation: Some(physical_observation),
        })
    }
}

fn contract(message: &'static str) -> StableError {
    StableError::new("PAGED_RETENTION_BUILD_FACTORY_CONTRACT", message)
}
