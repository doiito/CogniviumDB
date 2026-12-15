//! Physical registration/opening adapter; the registry does not interpret pages.

mod build;
mod options;
pub use build::{PagedRetentionBuildServices, RetentionBuildSourceRecovery};
pub use options::{
    PagedRetentionOptions, RetentionDataOptions, RetentionLocatorOptions, RetentionTreeOptions,
    RetentionVerificationOptions,
};

#[cfg(test)]
mod build_tests;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use cognivium_common::{
    Digest, MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError,
};
use cognivium_index_api::ArtifactRangeSnapshot;
use cognivium_retention_api::{
    RetentionCapability, RetentionCapabilitySet, RetentionDescriptor, RetentionFormatVersion,
};
use cognivium_retention_runtime::{
    MAX_RETENTION_CONFIG_BYTES, OpenedRetentionProvider, RetentionBindRequest,
    RetentionConfiguration, RetentionGenerationFactory, RetentionOpenAlgorithm,
    RetentionOpenMemoryPlan, RetentionOpenPlan, RetentionOpenRequest,
};
use cognivium_types::ProviderId;

use crate::delta::{RetentionDeltaConfig, RetentionDeltaStore};
use crate::provider::{
    PAGED_RETENTION_PROVIDER_ID, PagedRetentionOverlayProvider, PagedRetentionProvider,
    PagedRetentionProviderConfig, PagedRetentionResources, plan_paged_retention_open,
};

#[derive(Debug)]
pub struct PagedRetentionFactory {
    provider_id: ProviderId,
    resources: PagedRetentionResources,
    build: Option<PagedRetentionBuildServices>,
    scratch_encryption: Option<cognivium_external_sort::ScratchEncryption>,
    _reservation: MemoryReservation,
}

impl PagedRetentionFactory {
    /// Each build derives its own generation under this trusted key context.
    pub fn with_scratch_encryption(
        mut self,
        encryption: cognivium_external_sort::ScratchEncryption,
    ) -> Self {
        self.scratch_encryption = Some(encryption);
        self
    }

    pub fn with_build_services(mut self, services: PagedRetentionBuildServices) -> Result<Self> {
        services.validate()?;
        self.build = Some(services);
        Ok(self)
    }
    pub fn new(resources: PagedRetentionResources) -> Result<Self> {
        let reservation = resources
            .memory()
            .reserve(std::mem::size_of::<Self>() + PAGED_RETENTION_PROVIDER_ID.len() + 64)?;
        Ok(Self {
            provider_id: ProviderId::parse(PAGED_RETENTION_PROVIDER_ID)?,
            resources,
            build: None,
            scratch_encryption: None,
            _reservation: reservation,
        })
    }
}

impl RetentionGenerationFactory for PagedRetentionFactory {
    fn canonicalize_options(
        &self,
        bytes: &[u8],
        deadline: cognivium_common::Deadline,
    ) -> Result<Vec<u8>> {
        deadline.check()?;
        if bytes.is_empty() || bytes.len() > MAX_RETENTION_CONFIG_BYTES {
            return Err(StableError::new(
                "PAGED_RETENTION_OPTIONS",
                "retention options length is invalid",
            ));
        }
        let options: PagedRetentionOptions = serde_json::from_slice(bytes).map_err(|_| {
            StableError::new("PAGED_RETENTION_OPTIONS", "retention options are invalid")
        })?;
        if options.version != 1 {
            return Err(StableError::new(
                "PAGED_RETENTION_OPTIONS",
                "retention options version is unsupported",
            ));
        }
        let canonical = serde_json::to_vec(&options).map_err(|_| {
            StableError::new(
                "PAGED_RETENTION_OPTIONS",
                "retention options encoding failed",
            )
        })?;
        deadline.check()?;
        Ok(canonical)
    }
    fn prepare_build(
        &self,
        request: &cognivium_retention_runtime::RetentionBuildRequest<'_>,
    ) -> Result<Box<dyn cognivium_retention_runtime::RetentionBuildAlgorithm>> {
        let services = self.build.as_ref().ok_or_else(|| {
            StableError::new(
                "RETENTION_BUILD_UNAVAILABLE",
                "retention build services are not installed",
            )
        })?;
        build::prepare(
            &self.resources,
            services,
            request,
            self.scratch_encryption.as_ref(),
        )
    }
    fn provider_id(&self) -> &ProviderId {
        &self.provider_id
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.resources.memory().shares_account(memory)
    }
    fn bind_configuration(
        &self,
        request: &RetentionBindRequest<'_>,
    ) -> Result<RetentionConfiguration> {
        request.deadline.check()?;
        if request.provider != &self.provider_id
            || request.options.is_empty()
            || request.options.len() > MAX_RETENTION_CONFIG_BYTES
        {
            return Err(StableError::new(
                "PAGED_RETENTION_OPTIONS",
                "retention provider or options length is invalid",
            ));
        }
        let options: PagedRetentionOptions =
            serde_json::from_slice(request.options).map_err(|_| {
                StableError::new("PAGED_RETENTION_OPTIONS", "retention options are invalid")
            })?;
        let config = options.bind(request.generation, request.base_seq)?;
        // Opening alone cannot prove that the declared layout can be built.
        // Reuse the existing pure planner before accepting this registration.
        crate::build::plan_retention_generation(config.generation, self.resources.codecs())?;
        let provider_config = config.encode_canonical()?;
        let descriptor = RetentionDescriptor {
            provider: self.provider_id.clone(),
            generation: request.generation,
            format: RetentionFormatVersion { major: 1, minor: 0 },
            capabilities: RetentionCapabilitySet {
                capabilities: [
                    RetentionCapability::DueSchedule,
                    RetentionCapability::ArtifactChunkReverseLookup,
                    RetentionCapability::ArtifactEvidenceReverseLookup,
                    RetentionCapability::EvidenceClaimReverseLookup,
                    RetentionCapability::PersistentGeneration,
                    RetentionCapability::FullArtifactScrub,
                ]
                .into_iter()
                .collect(),
            },
            config_digest: Digest::blake3(&provider_config),
        };
        // Validate codec registration and native memory arithmetic before returning.
        plan_paged_retention_open(&descriptor, &provider_config, self.resources.codecs())?;
        request.deadline.check()?;
        Ok(RetentionConfiguration {
            descriptor,
            provider_config,
        })
    }
    fn prepare_open(
        &self,
        request: &RetentionOpenRequest<'_>,
    ) -> Result<Box<dyn RetentionOpenAlgorithm>> {
        request.deadline.check()?;
        let physical = plan_paged_retention_open(
            request.descriptor,
            request.provider_config,
            self.resources.codecs(),
        )?;
        let delta = RetentionDeltaConfig::from(request.delta);
        delta.validate()?;
        let delta_scratch = u64::try_from(
            delta
                .read_scratch_bytes(2)?
                .max(delta.verify_scratch_bytes()?),
        )
        .map_err(|_| overflow())?;
        let coordinator = u64::try_from(delta.coordinator_bytes()).map_err(|_| overflow())?;
        let memory = RetentionOpenMemoryPlan {
            retained_base_bytes: physical
                .memory
                .retained_bytes
                .checked_add(coordinator)
                .ok_or_else(overflow)?,
            open_peak_bytes: physical
                .memory
                .open_peak_bytes
                .checked_add(coordinator)
                .ok_or_else(overflow)?,
            operation_peak_bytes: physical
                .memory
                .operation_peak_bytes
                .checked_add(delta_scratch)
                .ok_or_else(overflow)?,
        };
        memory.aggregate_peak()?;
        Ok(Box::new(PagedOpenAlgorithm {
            plan: RetentionOpenPlan {
                descriptor: request.descriptor.clone(),
                base_seq: cognivium_types::CommitSeq(physical.config.generation.base_seq()),
                memory,
            },
            config: physical.config,
            resources: self.resources.clone(),
            delta,
        }))
    }
}

#[derive(Debug)]
struct PagedOpenAlgorithm {
    plan: RetentionOpenPlan,
    config: PagedRetentionProviderConfig,
    resources: PagedRetentionResources,
    delta: RetentionDeltaConfig,
}

impl RetentionOpenAlgorithm for PagedOpenAlgorithm {
    fn plan(&self) -> &RetentionOpenPlan {
        &self.plan
    }
    fn open(
        self: Box<Self>,
        artifact: ArtifactRangeSnapshot,
        budget: &mut ResourceBudget,
    ) -> Result<OpenedRetentionProvider> {
        budget.check_deadline()?;
        let base = Arc::new(PagedRetentionProvider::open(
            self.plan.descriptor,
            artifact,
            self.config,
            self.resources.clone(),
            budget,
        )?);
        let delta = Arc::new(RetentionDeltaStore::new(
            self.plan.base_seq,
            self.delta,
            self.resources.memory(),
        )?);
        let opened = PagedRetentionOverlayProvider::open_with_report(base, delta, budget)?;
        Ok(OpenedRetentionProvider {
            provider: Arc::new(opened.provider),
            verification: opened.base_verification,
        })
    }
}

fn overflow() -> StableError {
    StableError::new(
        "PAGED_RETENTION_PROVIDER_LIMIT",
        "retention open adapter memory overflows",
    )
}
