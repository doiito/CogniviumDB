use super::*;
use cognivium_external_sort::{ScratchEncryption, ScratchRoot};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_resource_governor::IoContext;
use cognivium_retention_paged::{
    build::{LocatorScratchReadLimits, RetentionExternalGenerationPolicies},
    factory::{PagedRetentionBuildServices, PagedRetentionFactory, RetentionBuildSourceRecovery},
    provider::PagedRetentionResources,
};
use cognivium_retention_runtime::{RetentionFactoryRegistry, RetentionFactoryRegistryBuilder};

impl context::Context {
    pub(super) fn registry(&self) -> Result<RetentionFactoryRegistry> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let scratch_path = self
            .directory
            .join(crate::engine::projection_migration::SCRATCH_DIRECTORY);
        crate::engine::initialization::create_data_directory(
            &scratch_path,
            &self.governor,
            IoContext::maintenance(),
        )?;
        let scratch = ScratchRoot::open(
            &scratch_path,
            self.governor.clone(),
            self.projection.scratch_limits,
        )
        .map_err(retention_runtime::runtime_error)?;
        scratch
            .reconcile(&self.memory)
            .map_err(retention_runtime::runtime_error)?;
        let codecs = PageCodecRuntime::with_builtins(self.memory.clone())
            .map_err(retention_runtime::runtime_error)?;
        let resources = PagedRetentionResources::new(self.memory.clone(), codecs)
            .map_err(retention_runtime::runtime_error)?;
        let policy =
            retention_runtime::retention_sort_policy(self.config, self.projection.sort_policy);
        let protection = ScratchEncryption::new(
            self.provider.clone(),
            &self.key_id,
            self.database_id,
            self.security_domain,
            self.building.descriptor.generation.0,
        )
        .map_err(retention_runtime::runtime_error)?;
        let factory = PagedRetentionFactory::new(resources)
            .map_err(retention_runtime::runtime_error)?
            .with_build_services(PagedRetentionBuildServices {
                scratch,
                policies: RetentionExternalGenerationPolicies {
                    schedule: policy,
                    chunk: policy,
                    evidence: policy,
                    claim: policy,
                },
                locator_reads: LocatorScratchReadLimits {
                    maximum_read_calls: 1_000_000,
                    maximum_read_bytes: self.config.open_io_budget_bytes,
                },
                emergency_reserve_bytes: self.projection.scratch_emergency_reserve_bytes,
                source_recovery: RetentionBuildSourceRecovery::FixedAuthorityRestart,
            })
            .map_err(retention_runtime::runtime_error)?
            .with_scratch_encryption(protection);
        let mut registry = RetentionFactoryRegistryBuilder::new(&self.memory)
            .map_err(retention_runtime::runtime_error)?;
        registry
            .register(Arc::new(factory))
            .map_err(retention_runtime::runtime_error)?;
        Ok(registry.freeze())
    }
}
