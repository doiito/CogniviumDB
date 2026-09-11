use cognivium_index_artifact_local::ArtifactLoadMemory;
use cognivium_index_runtime::IndexMemoryRuntime;

use super::*;

pub(super) fn validate_index_memory_resource_config(config: &DatabaseConfig) -> Result<()> {
    config
        .resources
        .validate_child_memory_limit(config.resources.index_artifact_load_hard_bytes)
        .map_err(|error| {
            Error::InvalidInput(format!(
                "index artifact load memory limit is incompatible with the process parent: {}",
                error.message
            ))
        })?;
    config
        .resources
        .validate_child_memory_limit(config.resources.index_provider_memory_hard_bytes)
        .map_err(|error| {
            Error::InvalidInput(format!(
                "index provider memory limit is incompatible with the process parent: {}",
                error.message
            ))
        })
}

pub(super) fn provider_memory(
    governor: &ResourceGovernor,
    config: &DatabaseConfig,
) -> Result<IndexMemoryRuntime> {
    governor
        .memory_pool(config.resources.index_provider_memory_hard_bytes)
        .map(IndexMemoryRuntime::new)
        .map_err(resource_error)
}

pub(super) fn artifact_load_memory(
    governor: &ResourceGovernor,
    config: &DatabaseConfig,
) -> Result<ArtifactLoadMemory> {
    governor
        .memory_pool(config.resources.index_artifact_load_hard_bytes)
        .map(ArtifactLoadMemory::new)
        .map_err(resource_error)
}
