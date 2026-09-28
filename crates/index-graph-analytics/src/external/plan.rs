use cognivium_common::{Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{ExternalBuildPlan, ExternalBuildProjection, ExternalBuildSourceShape};
use cognivium_types::ProviderId;

use crate::paged::PagedAnalyticsConfig;

const FINAL_FILE_COUNT: u32 = 6;
const RUN_RECORD_OWNERSHIP_BYTES: u64 = 200;
const AUXILIARY_RECORD_OWNERSHIP_BYTES: u64 = 128;
const FILE_ENVELOPE_BYTES: u64 = 1024 * 1024;
const METADATA_BOUND_BYTES: u64 = 16 * 1024 * 1024;
const CONTROL_FILE_COUNT: u64 = 2;
const RESULT_ROW_BOUND_BYTES: u64 = 96;
const RESULT_RUN_RECORD_BOUND_BYTES: u64 = 4_352;
const RESULT_RECORD_OWNERSHIP_BYTES: u64 = 128;
const TOPOLOGY_EDGE_BOUND_BYTES: u64 = 32;
const MAX_RUN_RECORD_BOUND_BYTES: u64 = 32 * 1024;
const EXTERNAL_SORT_PHASES: u16 = 5;
const RESULT_SORT_PHASES: u16 = 2;

pub(crate) fn build_plan(
    config: &PagedAnalyticsConfig,
    canonical_config: &[u8],
    source: ExternalBuildSourceShape,
) -> Result<ExternalBuildPlan> {
    source.validate()?;
    validate_source(canonical_config)?;
    if source.maximum_records > config.analytics.max_edges {
        return Err(limit(
            "unprofiled authority may exceed configured maximum eligible edges",
        ));
    }
    let eligible = source.maximum_records.min(config.analytics.max_edges);
    let maximum_record = source
        .maximum_record_bytes
        .checked_add(MAX_RUN_RECORD_BOUND_BYTES)
        .ok_or_else(|| limit("unprofiled run record bound overflow"))?;
    let endpoint_records = mul(eligible, 2)?;
    let primary_records = add(endpoint_records, eligible)?;
    let primary_payload = mul(primary_records, maximum_record)?;
    let auxiliary_records = mul(eligible, 4)?;
    let auxiliary_payload = mul(auxiliary_records, add(maximum_record, 64)?)?;
    let projection = PlanningProjection {
        primary_records,
        primary_payload,
        primary_record: maximum_record,
        primary_batch: add(mul(maximum_record, 6)?, source.maximum_record_bytes)?,
        auxiliary_records,
        auxiliary_payload,
        auxiliary_record: add(maximum_record, 64)?,
        maximum_vertex_records: endpoint_records,
        accepted_source_records: eligible,
    };
    plan_from(config, source, projection)
}

pub(crate) fn build_profiled_plan(
    config: &PagedAnalyticsConfig,
    canonical_config: &[u8],
    source: ExternalBuildSourceShape,
    projection: &ExternalBuildProjection,
    provider: &ProviderId,
    config_digest: &cognivium_common::Digest,
) -> Result<ExternalBuildPlan> {
    source.validate()?;
    validate_source(canonical_config)?;
    projection.validate(source)?;
    if &projection.provider != provider || &projection.config_digest != config_digest {
        return Err(contract(
            "external projection does not bind provider and normalized config",
        ));
    }
    let accepted_source_records = projection.maximum_auxiliary_records / 4;
    if accepted_source_records > config.analytics.max_edges
        || projection.maximum_primary_records
            > mul(source.maximum_records.min(config.analytics.max_edges), 3)?
        || projection.maximum_auxiliary_records
            > mul(source.maximum_records.min(config.analytics.max_edges), 4)?
    {
        return Err(limit(
            "profiled graph expansion exceeds configured source bounds",
        ));
    }
    let maximum_vertex_records = projection
        .maximum_primary_records
        .checked_sub(accepted_source_records)
        .ok_or_else(|| contract("profiled graph endpoint count is inconsistent"))?;
    plan_from(
        config,
        source,
        PlanningProjection {
            primary_records: projection.maximum_primary_records,
            primary_payload: projection.maximum_primary_payload_bytes,
            primary_record: projection.maximum_primary_record_bytes,
            primary_batch: projection.maximum_primary_batch_memory_bytes,
            auxiliary_records: projection.maximum_auxiliary_records,
            auxiliary_payload: projection.maximum_auxiliary_payload_bytes,
            auxiliary_record: projection.maximum_auxiliary_record_bytes,
            maximum_vertex_records,
            accepted_source_records,
        },
    )
}

#[derive(Debug, Clone, Copy)]
struct PlanningProjection {
    primary_records: u64,
    primary_payload: u64,
    primary_record: u64,
    primary_batch: u64,
    auxiliary_records: u64,
    auxiliary_payload: u64,
    auxiliary_record: u64,
    maximum_vertex_records: u64,
    accepted_source_records: u64,
}

fn plan_from(
    config: &PagedAnalyticsConfig,
    source: ExternalBuildSourceShape,
    projection: PlanningProjection,
) -> Result<ExternalBuildPlan> {
    let policy = config.external;
    let page = u64::from(config.analytics.page_bytes);
    if projection.primary_record > policy.run_memory_bytes
        || projection.auxiliary_record > policy.run_memory_bytes
        || projection.primary_batch > policy.run_memory_bytes
    {
        return Err(limit("one graph expansion batch exceeds run memory"));
    }
    if projection.primary_record > page || projection.auxiliary_record > page {
        return Err(limit(
            "one graph run record exceeds the configured page payload",
        ));
    }
    let primary_charge = stream_charge(
        projection.primary_payload,
        projection.primary_records,
        RUN_RECORD_OWNERSHIP_BYTES,
    )?;
    let auxiliary_charge = stream_charge(
        projection.auxiliary_payload,
        projection.auxiliary_records,
        AUXILIARY_RECORD_OWNERSHIP_BYTES,
    )?;
    let primary_runs = run_count(primary_charge, projection.primary_records, config)?;
    let auxiliary_runs = run_count(auxiliary_charge, projection.auxiliary_records, config)?;
    let maximum_runs = primary_runs.max(auxiliary_runs).max(1);
    let pass_depth = merge_depth(primary_runs.max(auxiliary_runs).max(1), policy.fan_in)?;
    let result_depth = merge_depth_u64(config.analytics.max_result_rows.max(1), policy.fan_in)?;
    let maximum_merge_passes = pass_depth
        .checked_mul(EXTERNAL_SORT_PHASES)
        .and_then(|passes| {
            result_depth
                .checked_mul(RESULT_SORT_PHASES)
                .and_then(|result| passes.checked_add(result))
        })
        .map(|passes| passes.max(1))
        .filter(|passes| *passes <= policy.maximum_merge_passes)
        .ok_or_else(|| limit("graph external sort exceeds merge-pass policy"))?;

    let primary_set = add(primary_charge, mul(u64::from(primary_runs.max(1)), 4096)?)?;
    let auxiliary_set = add(
        auxiliary_charge,
        mul(u64::from(auxiliary_runs.max(1)), 4096)?,
    )?;
    let result_payload = mul(
        config.analytics.max_result_rows,
        RESULT_RUN_RECORD_BOUND_BYTES,
    )?;
    let result_set = stream_charge(
        result_payload,
        config.analytics.max_result_rows,
        RESULT_RECORD_OWNERSHIP_BYTES,
    )?;
    // Peak covers retained primary/vertex/destination/forward runs while the
    // reverse branch owns its input and merge-output run sets, plus both
    // chunk buffers. This is lifetime-based rather than per-stage.
    let maximum_scratch_bytes = add(
        add(add(primary_set, mul(auxiliary_set, 5)?)?, result_set)?,
        mul(policy.run_memory_bytes, 2)?,
    )?;
    if maximum_scratch_bytes > policy.maximum_scratch_bytes {
        return Err(limit("graph scratch byte plan exceeds hard cap"));
    }

    let maximum_vertices = projection
        .maximum_vertex_records
        .min(config.analytics.max_vertices);
    let vertex_bytes = mul(maximum_vertices, projection.primary_record.max(64))?;
    let topology_bytes = mul(
        projection.accepted_source_records,
        TOPOLOGY_EDGE_BOUND_BYTES,
    )?;
    let result_bytes = mul(config.analytics.max_result_rows, RESULT_ROW_BOUND_BYTES)?;
    let maximum_final_bytes = [
        vertex_bytes,
        topology_bytes,
        result_bytes,
        mul(METADATA_BOUND_BYTES, CONTROL_FILE_COUNT)?,
        mul(FILE_ENVELOPE_BYTES, u64::from(FINAL_FILE_COUNT))?,
    ]
    .into_iter()
    .try_fold(0_u64, add)?;
    if maximum_final_bytes > policy.maximum_final_bytes {
        return Err(limit("graph final artifact plan exceeds hard cap"));
    }
    let maximum_workspace_bytes = add(maximum_scratch_bytes, maximum_final_bytes)?;
    let largest_run_set = primary_runs.max(auxiliary_runs).max(1);
    let result_levels = u32::from(result_depth)
        .checked_add(1)
        .ok_or_else(|| limit("graph result compaction level plan overflow"))?;
    let result_entries = u32::from(policy.fan_in)
        .checked_mul(result_levels)
        .and_then(|entries| entries.checked_mul(2))
        .ok_or_else(|| limit("graph result compaction entry plan overflow"))?;
    let maximum_scratch_entries = largest_run_set
        .checked_add(largest_run_set.div_ceil(u32::from(policy.fan_in)))
        .and_then(|value| value.checked_add(result_entries))
        .and_then(|value| value.checked_add(12))
        .ok_or_else(|| limit("graph scratch entry plan overflow"))?;

    let extent = u64::from(config.layout.maximum_extent_bytes);
    let largest_record = projection
        .primary_record
        .max(projection.auxiliary_record)
        .max(1);
    let chunk_memory = add(
        mul(policy.run_memory_bytes, 2)?,
        projection.primary_batch.max(largest_record),
    )?;
    let merge_memory = add(
        mul(
            u64::from(policy.fan_in),
            add(add(add(extent, page)?, largest_record)?, 512)?,
        )?,
        add(add(extent, page)?, largest_record)?,
    )?;
    let ordinal_memory = add(mul(extent, 3)?, mul(page, 4)?)?;
    // Algorithms own heap vectors independently from the artifact workspace.
    // This deliberately uses the projected graph authority rather than the
    // run buffer size: PageRank/community need several vertex vectors while
    // BFS/similarity may materialize bounded adjacency batches.
    let algorithm_memory = add(
        add(
            mul(maximum_vertices, 256)?,
            mul(projection.accepted_source_records, 32)?,
        )?,
        add(mul(policy.run_memory_bytes, 3)?, extent)?,
    )?;
    let final_memory = add(
        u64::from(config.layout.maximum_root_bytes),
        add(mul(page, 8)?, METADATA_BOUND_BYTES)?,
    )?;
    let peak = chunk_memory
        .max(merge_memory)
        .max(ordinal_memory)
        .max(algorithm_memory)
        .max(final_memory)
        .max(policy.run_memory_bytes);

    ExternalBuildPlan {
        memory: IndexMemoryEstimate::new(peak, 0)?,
        run_memory_bytes: policy.run_memory_bytes,
        maximum_scratch_bytes,
        maximum_workspace_bytes,
        maximum_scratch_entries,
        maximum_final_bytes,
        final_file_count: FINAL_FILE_COUNT,
        fan_in: policy.fan_in,
        maximum_runs,
        maximum_merge_passes,
    }
    .validate(source)
}

fn validate_source(canonical_config: &[u8]) -> Result<()> {
    if canonical_config.is_empty() {
        return Err(contract("canonical graph config is empty"));
    }
    Ok(())
}

fn stream_charge(payload: u64, records: u64, overhead: u64) -> Result<u64> {
    if records == 0 {
        return Ok(0);
    }
    add(mul(payload, 2)?, mul(records, overhead)?)
}

fn run_count(charge: u64, records: u64, config: &PagedAnalyticsConfig) -> Result<u32> {
    if records == 0 {
        return Ok(0);
    }
    let runs = charge.div_ceil(config.external.run_memory_bytes).max(1);
    u32::try_from(runs.min(records))
        .ok()
        .filter(|runs| *runs <= config.external.maximum_runs)
        .ok_or_else(|| limit("graph external stream exceeds run-count policy"))
}

fn merge_depth(mut runs: u32, fan_in: u16) -> Result<u16> {
    let mut passes = 1_u16;
    while runs > u32::from(fan_in) {
        runs = runs.div_ceil(u32::from(fan_in));
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("graph merge depth overflow"))?;
    }
    Ok(passes)
}

fn merge_depth_u64(mut runs: u64, fan_in: u16) -> Result<u16> {
    let mut passes = 0_u16;
    while runs > 1 {
        runs = runs.div_ceil(u64::from(fan_in));
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("graph result merge depth overflow"))?;
    }
    Ok(passes)
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("graph external plan byte count overflow"))
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("graph external plan byte count overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_common::Digest;
    use cognivium_index_api::ExternalBuildProjection;
    use cognivium_types::CommitSeq;

    use super::*;

    fn source(records: u64, bytes: u64) -> ExternalBuildSourceShape {
        ExternalBuildSourceShape {
            snapshot: CommitSeq(11),
            maximum_records: records,
            maximum_input_bytes: bytes,
            maximum_record_bytes: bytes.checked_div(records).unwrap_or(0),
            maximum_text_bytes: 0,
        }
    }

    #[test]
    fn empty_plan_still_has_six_files_and_no_retained_memory() {
        let config = PagedAnalyticsConfig::default();
        let plan = build_plan(&config, b"config", source(0, 0)).unwrap();
        assert_eq!(plan.final_file_count, 6);
        assert_eq!(plan.memory.retained_bytes, 0);
        assert!(plan.memory.peak_bytes >= plan.run_memory_bytes);
    }

    #[test]
    fn plan_is_monotonic_for_larger_authority() {
        let config = PagedAnalyticsConfig::default();
        let small = build_plan(&config, b"config", source(10, 10_000)).unwrap();
        let large = build_plan(&config, b"config", source(100, 100_000)).unwrap();
        assert!(large.maximum_scratch_bytes >= small.maximum_scratch_bytes);
        assert!(large.maximum_final_bytes >= small.maximum_final_bytes);
        assert!(large.maximum_runs >= small.maximum_runs);
    }

    #[test]
    fn projection_must_bind_provider_config_and_source() {
        let config = PagedAnalyticsConfig::default();
        let source = source(1, 1_000);
        let provider = ProviderId::parse("builtin.graph.analytics.paged").unwrap();
        let digest = Digest::blake3(b"config");
        let projection = ExternalBuildProjection {
            provider: provider.clone(),
            config_digest: digest.clone(),
            source_snapshot: source.snapshot,
            source_records: 1,
            source_bytes: 1_000,
            source_tenant_bytes: 8,
            source_resource_id_bytes: 8,
            maximum_tenant_bytes: 8,
            maximum_resource_id_bytes: 8,
            maximum_primary_records: 3,
            maximum_primary_payload_bytes: 1_500,
            maximum_primary_record_bytes: 500,
            maximum_primary_batch_memory_bytes: 3_000,
            maximum_auxiliary_records: 4,
            maximum_auxiliary_payload_bytes: 2_000,
            maximum_auxiliary_record_bytes: 500,
            projection_digest: Digest::blake3(b"projection"),
        };
        assert!(
            build_profiled_plan(&config, b"config", source, &projection, &provider, &digest,)
                .is_ok()
        );
        assert!(
            build_profiled_plan(
                &config,
                b"config",
                source,
                &projection,
                &provider,
                &Digest::blake3(b"wrong"),
            )
            .is_err()
        );
    }

    #[test]
    fn policy_rejects_overflow_and_run_exhaustion_before_build() {
        let mut config = PagedAnalyticsConfig::default();
        config.external.maximum_runs = 1;
        config.external.run_memory_bytes = 4 * 1024 * 1024;
        assert!(build_plan(&config, b"config", source(100_000, 100_000_000)).is_err());

        config.external.maximum_runs = 65_536;
        let overflow = ExternalBuildSourceShape {
            snapshot: CommitSeq(11),
            maximum_records: config.analytics.max_edges,
            maximum_input_bytes: u64::MAX,
            maximum_record_bytes: u64::MAX,
            maximum_text_bytes: 0,
        };
        assert!(build_plan(&config, b"config", overflow).is_err());
    }

    #[test]
    fn run_record_must_fit_one_crc_and_codec_page_before_build() {
        let config = PagedAnalyticsConfig::default();
        let source = source(1, 1_000);
        let provider = ProviderId::parse("builtin.graph.analytics.paged").unwrap();
        let digest = Digest::blake3(b"config");
        let oversized = u64::from(config.analytics.page_bytes) + 1;
        let projection = ExternalBuildProjection {
            provider: provider.clone(),
            config_digest: digest.clone(),
            source_snapshot: source.snapshot,
            source_records: 1,
            source_bytes: 1_000,
            source_tenant_bytes: 8,
            source_resource_id_bytes: 8,
            maximum_tenant_bytes: 8,
            maximum_resource_id_bytes: 8,
            maximum_primary_records: 3,
            maximum_primary_payload_bytes: oversized * 3,
            maximum_primary_record_bytes: oversized,
            maximum_primary_batch_memory_bytes: oversized * 6,
            maximum_auxiliary_records: 4,
            maximum_auxiliary_payload_bytes: oversized * 4,
            maximum_auxiliary_record_bytes: oversized,
            projection_digest: Digest::blake3(b"projection"),
        };
        assert_eq!(
            build_profiled_plan(&config, b"config", source, &projection, &provider, &digest,)
                .unwrap_err()
                .code,
            "GRAPH_ANALYTICS_LIMIT"
        );
    }
}
