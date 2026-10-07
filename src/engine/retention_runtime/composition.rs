//! The sole physical retention adapter wiring for Engine startup.

use std::sync::Arc;

use super::super::projection_migration::ProjectionMigrationRuntime;
use cognivium_common::SharedMemoryBudget;
use cognivium_external_sort::DuplicatePolicy;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_paged::build::{
    LocatorScratchReadLimits, RetentionExternalGenerationPolicies,
};
use cognivium_retention_paged::factory::{PagedRetentionBuildServices, PagedRetentionFactory};
use cognivium_retention_paged::provider::PagedRetentionResources;
use cognivium_retention_runtime::RetentionFactoryRegistryBuilder;

use super::{ActiveRetentionRuntime, RetentionRuntimeConfig, runtime_error};

pub(in crate::engine) fn with_paged_defaults(
    config: RetentionRuntimeConfig,
    memory: SharedMemoryBudget,
    codecs: PageCodecRuntime,
    projection: Option<&ProjectionMigrationRuntime>,
) -> crate::Result<ActiveRetentionRuntime> {
    let resources = PagedRetentionResources::new(memory.clone(), codecs).map_err(runtime_error)?;
    let mut registry = RetentionFactoryRegistryBuilder::new(&memory).map_err(runtime_error)?;
    let mut factory = PagedRetentionFactory::new(resources).map_err(runtime_error)?;
    if let Some(projection) = projection {
        let mut policy = projection.config().sort_policy;
        policy.duplicate_policy = DuplicatePolicy::Reject;
        factory = factory
            .with_build_services(PagedRetentionBuildServices {
                scratch: projection.scratch().clone(),
                policies: RetentionExternalGenerationPolicies {
                    schedule: policy,
                    chunk: policy,
                    evidence: policy,
                    claim: policy,
                },
                locator_reads: LocatorScratchReadLimits {
                    maximum_read_calls: 1_000_000,
                    maximum_read_bytes: config.open_io_budget_bytes,
                },
                emergency_reserve_bytes: projection.config().scratch_emergency_reserve_bytes,
            })
            .map_err(runtime_error)?;
    }
    registry
        .register(Arc::new(factory))
        .map_err(runtime_error)?;
    ActiveRetentionRuntime::new(config, registry.freeze())
}
