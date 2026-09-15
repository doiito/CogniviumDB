use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::GraphProjection;
use cognivium_index_api::IndexDelta;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, artifact_files_memory_bytes, checked_add, checked_mul,
    index_deltas_memory_bytes, to_u64,
};

use crate::config::AnalyticsConfig;
use crate::model::StoredJob;

pub(crate) fn build(
    deltas: &[IndexDelta],
    config: &AnalyticsConfig,
) -> Result<IndexMemoryEstimate> {
    let input = index_deltas_memory_bytes(deltas)?;
    let rows = to_u64(deltas.len())?;
    let jobs = u64::try_from(config.jobs.len()).map_err(|_| overflow())?;
    let graph = checked_mul(rows, 1_024)?;
    let results = checked_mul(checked_mul(rows, jobs)?, 160)?;
    let retained = checked_add(16 * 1_048_576, checked_add(graph, results)?)?;
    let peak = checked_add(checked_mul(retained, 3)?, checked_mul(input, 2)?)?;
    IndexMemoryEstimate::new(peak, retained)
}

pub(crate) fn open(
    artifact: &cognivium_index_api::ArtifactSnapshot,
    decoded_bytes: u64,
) -> Result<IndexMemoryEstimate> {
    let files = artifact_files_memory_bytes(artifact)?;
    let retained = checked_add(
        16 * 1_048_576,
        // JSON-backed v1 temporarily coexists with decoded strings, dense vectors,
        // BTree job nodes and the retained encoded artifact. Four decoded-byte
        // equivalents conservatively cover short-ID graphs where container
        // overhead dominates the textual payload; v2 range-open will replace
        // this with section-specific bounds.
        checked_add(files, checked_mul(decoded_bytes, 4)?)?,
    )?;
    IndexMemoryEstimate::new(checked_add(retained, decoded_bytes)?, retained)
}

pub(crate) fn resident(
    projection: &GraphProjection,
    jobs: &[StoredJob],
    artifact_bytes: u64,
) -> Result<u64> {
    let mut estimator = MemoryEstimator::new();
    estimator.add(4_096)?;
    estimator.add_allocation(artifact_bytes)?;
    estimator.add_vec_capacity(projection.vertices.capacity(), 64)?;
    for vertex in &projection.vertices {
        estimator.add_string_capacity(vertex.tenant.allocation_bytes())?;
        estimator.add_string_capacity(vertex.id.allocation_bytes())?;
    }
    estimator.add_vec_capacity(projection.outgoing_offsets.capacity(), 8)?;
    estimator.add_vec_capacity(projection.outgoing_neighbors.capacity(), 4)?;
    estimator.add_vec_capacity(projection.incoming_offsets.capacity(), 8)?;
    estimator.add_vec_capacity(projection.incoming_neighbors.capacity(), 4)?;
    let encoded = serde_json::to_vec(jobs)
        .map_err(|error| StableError::new("GRAPH_ANALYTICS_FORMAT", error.to_string()))?;
    estimator.add_allocation(checked_mul(to_u64(encoded.capacity())?, 2)?)?;
    Ok(estimator.bytes())
}

fn overflow() -> StableError {
    StableError::new("INDEX_MEMORY_SIZE", "analytics memory estimate overflow")
}
