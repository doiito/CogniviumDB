use cognivium_index_artifact_local::ArtifactLoadMemory;
use cognivium_index_bm25_paged::PagedFullTextQueryMemory;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::PagedVectorQueryMemory;

use super::*;

pub(super) fn validate_index_memory_resource_config(config: &DatabaseConfig) -> Result<()> {
    if config.index_artifact_max_file_bytes == 0
        || config.index_artifact_max_generation_bytes == 0
        || config.index_artifact_max_file_bytes > config.index_artifact_max_generation_bytes
    {
        return Err(Error::InvalidInput(
            "index artifact file and generation byte limits are invalid".into(),
        ));
    }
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
        })?;
    config
        .resources
        .validate_child_memory_limit(config.resources.paged_vector_query_memory_hard_bytes)
        .map_err(|error| {
            Error::InvalidInput(format!(
                "paged vector query memory limit is incompatible with the process parent: {}",
                error.message
            ))
        })?;
    config
        .resources
        .validate_child_memory_limit(config.resources.paged_fulltext_query_memory_hard_bytes)
        .map_err(|error| {
            Error::InvalidInput(format!(
                "paged full-text query memory limit is incompatible with the process parent: {}",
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

pub(super) fn paged_vector_query_memory(
    governor: &ResourceGovernor,
    config: &DatabaseConfig,
) -> Result<PagedVectorQueryMemory> {
    governor
        .memory_pool(config.resources.paged_vector_query_memory_hard_bytes)
        .map(PagedVectorQueryMemory::new)
        .map_err(resource_error)
}

pub(super) fn paged_fulltext_query_memory(
    governor: &ResourceGovernor,
    config: &DatabaseConfig,
) -> Result<PagedFullTextQueryMemory> {
    governor
        .memory_pool(config.resources.paged_fulltext_query_memory_hard_bytes)
        .map(PagedFullTextQueryMemory::new)
        .map_err(resource_error)
}
