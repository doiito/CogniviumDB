//! The sole physical retention adapter wiring for Engine startup.

use std::sync::Arc;

use cognivium_common::SharedMemoryBudget;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_paged::factory::PagedRetentionOpenFactory;
use cognivium_retention_paged::provider::PagedRetentionResources;
use cognivium_retention_runtime::RetentionFactoryRegistryBuilder;

use super::{ActiveRetentionRuntime, RetentionRuntimeConfig, runtime_error};

pub(in crate::engine) fn with_paged_defaults(
    config: RetentionRuntimeConfig,
    memory: SharedMemoryBudget,
    codecs: PageCodecRuntime,
) -> crate::Result<ActiveRetentionRuntime> {
    let resources = PagedRetentionResources::new(memory.clone(), codecs).map_err(runtime_error)?;
    let mut registry = RetentionFactoryRegistryBuilder::new(&memory).map_err(runtime_error)?;
    registry
        .register(Arc::new(
            PagedRetentionOpenFactory::new(resources).map_err(runtime_error)?,
        ))
        .map_err(runtime_error)?;
    ActiveRetentionRuntime::new(config, registry.freeze())
}
