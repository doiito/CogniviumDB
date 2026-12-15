//! The sole physical retention adapter wiring for Engine startup.

use std::sync::Arc;

use super::super::projection_migration::ProjectionMigrationRuntime;
use cognivium_common::SharedMemoryBudget;
use cognivium_external_sort::{DuplicatePolicy, ScratchRunDurability};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_paged::build::{
    LocatorScratchReadLimits, RetentionExternalGenerationPolicies,
};
use cognivium_retention_paged::factory::{
    PagedRetentionBuildServices, PagedRetentionFactory, RetentionBuildSourceRecovery,
};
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
        let policy = retention_sort_policy(config, projection.config().sort_policy);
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
                source_recovery: RetentionBuildSourceRecovery::FixedAuthorityRestart,
            })
            .map_err(runtime_error)?;
    }
    registry
        .register(Arc::new(factory))
        .map_err(runtime_error)?;
    ActiveRetentionRuntime::new(config, registry.freeze())
}

pub(in crate::engine) fn retention_sort_policy(
    config: RetentionRuntimeConfig,
    mut policy: cognivium_external_sort::SortPolicy,
) -> cognivium_external_sort::SortPolicy {
    policy.duplicate_policy = DuplicatePolicy::Reject;
    policy.scratch_run_durability = if config.build_recomputable_sort_runs {
        ScratchRunDurability::Recomputable
    } else {
        ScratchRunDurability::Durable
    };
    policy
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_policy_keeps_durable_default_and_requires_explicit_recomputable_opt_in() {
        let inherited = cognivium_external_sort::SortPolicy {
            duplicate_policy: DuplicatePolicy::KeepLast,
            scratch_run_durability: ScratchRunDurability::Recomputable,
            ..Default::default()
        };
        let durable = retention_sort_policy(RetentionRuntimeConfig::default(), inherited);
        assert_eq!(durable.duplicate_policy, DuplicatePolicy::Reject);
        assert_eq!(
            durable.scratch_run_durability,
            ScratchRunDurability::Durable
        );

        let recomputable = retention_sort_policy(
            RetentionRuntimeConfig {
                build_recomputable_sort_runs: true,
                ..RetentionRuntimeConfig::default()
            },
            inherited,
        );
        assert_eq!(
            recomputable.scratch_run_durability,
            ScratchRunDurability::Recomputable
        );
    }
}
