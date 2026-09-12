use cognivium_common::{Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{ExternalBuildPlan, ExternalBuildProjection, ExternalBuildSourceShape};

use super::run::{RunSpec, maximum_run_bytes, maximum_run_set_bytes};
use crate::PagedFullTextConfig;
use crate::config::{MAX_METADATA_BYTES, MAX_STRING_BYTES, MAX_TOP_BYTES};

const DEFAULT_RUN_MEMORY_BYTES: u64 = 32 * 1024 * 1024;
const DEFAULT_FAN_IN: u16 = 16;
const DEFAULT_MAX_RUNS: u32 = 4_096;
const DEFAULT_MAX_MERGE_PASSES: u16 = 16;
const DEFAULT_MAX_SCRATCH_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
const DEFAULT_MAX_FINAL_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
const INPUT_EXPANSION_BUDGET: u64 = 16;
const RECORD_EXPANSION_BUDGET: u64 = 1_024;
const FILE_ENVELOPE_BUDGET: u64 = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExternalPlanPolicy {
    pub(crate) run_memory_bytes: u64,
    pub(crate) fan_in: u16,
    pub(crate) maximum_runs: u32,
    pub(crate) maximum_merge_passes: u16,
    pub(crate) maximum_scratch_bytes: u64,
    pub(crate) maximum_final_bytes: u64,
}

impl Default for ExternalPlanPolicy {
    fn default() -> Self {
        Self {
            run_memory_bytes: DEFAULT_RUN_MEMORY_BYTES,
            fan_in: DEFAULT_FAN_IN,
            maximum_runs: DEFAULT_MAX_RUNS,
            maximum_merge_passes: DEFAULT_MAX_MERGE_PASSES,
            maximum_scratch_bytes: DEFAULT_MAX_SCRATCH_BYTES,
            maximum_final_bytes: DEFAULT_MAX_FINAL_BYTES,
        }
    }
}

pub(crate) fn run_spec(
    config: &PagedFullTextConfig,
    canonical_config: &[u8],
    snapshot: cognivium_types::CommitSeq,
) -> Result<RunSpec> {
    let maximum_record_bytes = config
        .max_document_metadata_bytes
        .checked_add(MAX_STRING_BYTES * 3)
        .and_then(|value| value.checked_add(64))
        .ok_or_else(|| limit("external maximum record byte count overflow"))?;
    RunSpec {
        page_payload_bytes: config.data_page_bytes,
        maximum_record_bytes,
        snapshot,
        config_digest: *blake3::hash(canonical_config).as_bytes(),
    }
    .validate()
}

pub(crate) fn build_plan(
    config: &PagedFullTextConfig,
    analyzer_memory: IndexMemoryEstimate,
    source: ExternalBuildSourceShape,
    spec: RunSpec,
    policy: ExternalPlanPolicy,
) -> Result<ExternalBuildPlan> {
    source.validate()?;
    spec.validate()?;
    analyzer_memory.validate()?;
    validate_policy(policy)?;
    if spec.snapshot != source.snapshot || source.maximum_records > config.bm25.max_documents {
        return Err(limit(
            "external source shape exceeds the configured document bound",
        ));
    }
    let expanded_bytes = source
        .maximum_input_bytes
        .checked_mul(INPUT_EXPANSION_BUDGET)
        .and_then(|value| {
            source
                .maximum_records
                .checked_mul(RECORD_EXPANSION_BUDGET)
                .and_then(|records| value.checked_add(records))
        })
        .and_then(|value| value.checked_add(FILE_ENVELOPE_BUDGET))
        .ok_or_else(|| limit("external expansion budget overflow"))?;
    let maximum_runs_u64 = expanded_bytes.div_ceil(policy.run_memory_bytes).max(1);
    let maximum_runs = u32::try_from(maximum_runs_u64)
        .ok()
        .filter(|runs| *runs <= policy.maximum_runs)
        .ok_or_else(|| limit("external source exceeds the configured run count"))?;
    let maximum_scratch_entries = maximum_runs
        .checked_add(maximum_runs.div_ceil(u32::from(policy.fan_in)))
        .and_then(|value| value.checked_add(4))
        .ok_or_else(|| limit("external scratch entry bound overflow"))?;
    let maximum_merge_passes = merge_passes(maximum_runs_u64, policy.fan_in)?
        .checked_mul(2)
        .filter(|passes| *passes <= policy.maximum_merge_passes)
        .ok_or_else(|| limit("external build exceeds the configured merge passes"))?;
    let maximum_scratch_bytes = expanded_bytes
        .checked_mul(3)
        .and_then(|value| value.checked_add(policy.run_memory_bytes.saturating_mul(2)))
        .filter(|value| *value <= policy.maximum_scratch_bytes)
        .ok_or_else(|| limit("external scratch byte budget exceeds its hard cap"))?;
    let maximum_final_bytes = expanded_bytes
        .checked_mul(2)
        .and_then(|value| value.checked_add(MAX_METADATA_BYTES as u64))
        .filter(|value| *value <= policy.maximum_final_bytes)
        .ok_or_else(|| limit("external final byte budget exceeds its hard cap"))?;
    let maximum_workspace_bytes = maximum_scratch_bytes
        .checked_add(maximum_final_bytes)
        .ok_or_else(|| limit("external workspace byte budget overflow"))?;
    let page = spec.maximum_record_bytes as u64;
    let chunk_memory = policy
        .run_memory_bytes
        .checked_mul(2)
        .and_then(|value| value.checked_add(page))
        .and_then(|value| value.checked_add(analyzer_memory.peak_bytes))
        .ok_or_else(|| limit("external chunk memory bound overflow"))?;
    let merge_memory = u64::from(policy.fan_in)
        .checked_mul(
            page.checked_add((MAX_STRING_BYTES * 3 + 256) as u64)
                .ok_or_else(|| limit("external merge reader memory overflow"))?,
        )
        .and_then(|value| value.checked_add(page))
        .ok_or_else(|| limit("external merge memory bound overflow"))?;
    let final_memory = (MAX_TOP_BYTES as u64)
        .checked_add(page.saturating_mul(4))
        .and_then(|value| value.checked_add(MAX_METADATA_BYTES as u64))
        .ok_or_else(|| limit("external final memory bound overflow"))?;
    let memory = IndexMemoryEstimate::new(chunk_memory.max(merge_memory).max(final_memory), 0)?;
    ExternalBuildPlan {
        memory,
        run_memory_bytes: policy.run_memory_bytes,
        maximum_scratch_bytes,
        maximum_workspace_bytes,
        maximum_scratch_entries,
        maximum_final_bytes,
        final_file_count: 3,
        fan_in: policy.fan_in,
        maximum_runs,
        maximum_merge_passes,
    }
    .validate(source)
}

pub(crate) fn build_profiled_plan(
    config: &PagedFullTextConfig,
    analyzer_memory: IndexMemoryEstimate,
    source: ExternalBuildSourceShape,
    projection: &ExternalBuildProjection,
    spec: RunSpec,
    policy: ExternalPlanPolicy,
) -> Result<ExternalBuildPlan> {
    source.validate()?;
    projection.validate(source)?;
    spec.validate()?;
    analyzer_memory.validate()?;
    validate_policy(policy)?;
    if spec.snapshot != source.snapshot || source.maximum_records > config.bm25.max_documents {
        return Err(limit(
            "external source shape exceeds the configured document bound",
        ));
    }
    if projection.maximum_primary_record_bytes > spec.maximum_record_bytes as u64
        || projection.maximum_auxiliary_record_bytes > spec.maximum_record_bytes as u64
        || projection.maximum_primary_batch_memory_bytes > policy.run_memory_bytes
    {
        return Err(limit(
            "profiled external record exceeds the configured run shape",
        ));
    }

    let primary_charge = projection
        .maximum_primary_payload_bytes
        .checked_mul(2)
        .and_then(|value| value.checked_add(source.maximum_input_bytes))
        .and_then(|value| {
            projection
                .maximum_primary_records
                .checked_mul(200)
                .and_then(|records| value.checked_add(records))
        })
        .ok_or_else(|| limit("profiled primary memory charge overflow"))?;
    let auxiliary_charge = projection
        .maximum_auxiliary_payload_bytes
        .checked_mul(2)
        .and_then(|value| {
            projection
                .maximum_auxiliary_records
                .checked_mul(168)
                .and_then(|records| value.checked_add(records))
        })
        .ok_or_else(|| limit("profiled auxiliary memory charge overflow"))?;
    let primary_runs = run_count_bound(primary_charge, projection.maximum_primary_records, policy)?;
    let auxiliary_runs = run_count_bound(
        auxiliary_charge,
        projection.maximum_auxiliary_records,
        policy,
    )?;
    let maximum_runs = primary_runs.max(auxiliary_runs).max(1);
    let maximum_merge_passes = checked_merge_passes(primary_runs, policy.fan_in)?
        .checked_add(checked_merge_passes(auxiliary_runs, policy.fan_in)?)
        .map(|passes| passes.max(1))
        .filter(|passes| *passes <= policy.maximum_merge_passes)
        .ok_or_else(|| limit("profiled build exceeds configured merge passes"))?;
    let primary_set = maximum_run_set_bytes(
        projection.maximum_primary_records,
        projection.maximum_primary_payload_bytes,
        u64::from(primary_runs.max(1)),
    )?;
    let primary_run = maximum_run_bytes(
        projection.maximum_primary_records,
        projection.maximum_primary_payload_bytes,
    )?;
    let auxiliary_set = maximum_run_set_bytes(
        projection.maximum_auxiliary_records,
        projection.maximum_auxiliary_payload_bytes,
        u64::from(auxiliary_runs.max(1)),
    )?;
    let auxiliary_run = maximum_run_bytes(
        projection.maximum_auxiliary_records,
        projection.maximum_auxiliary_payload_bytes,
    )?;

    let source_merge_peak = checked_add(primary_set, primary_run)?;
    let directory_merge_peak =
        checked_add(primary_run, checked_add(auxiliary_set, auxiliary_run)?)?;
    let maximum_scratch_bytes = source_merge_peak
        .max(directory_merge_peak)
        .checked_add(policy.run_memory_bytes)
        .filter(|value| *value <= policy.maximum_scratch_bytes)
        .ok_or_else(|| limit("profiled scratch byte budget exceeds its hard cap"))?;
    let data_final = primary_run
        .checked_mul(2)
        .and_then(|value| value.checked_add(FILE_ENVELOPE_BUDGET))
        .ok_or_else(|| limit("profiled data final byte bound overflow"))?;
    let directory_final = auxiliary_run
        .checked_mul(2)
        .and_then(|value| value.checked_add(MAX_TOP_BYTES as u64))
        .and_then(|value| value.checked_add(FILE_ENVELOPE_BUDGET))
        .ok_or_else(|| limit("profiled directory final byte bound overflow"))?;
    let maximum_final_bytes = data_final
        .checked_add(directory_final)
        .and_then(|value| value.checked_add(MAX_METADATA_BYTES as u64))
        .filter(|value| *value <= policy.maximum_final_bytes)
        .ok_or_else(|| limit("profiled final byte budget exceeds its hard cap"))?;
    let data_write_peak = primary_run
        .checked_add(auxiliary_run)
        .and_then(|value| value.checked_add(data_final))
        .ok_or_else(|| limit("profiled data-write workspace bound overflow"))?;
    let directory_write_peak = auxiliary_run
        .checked_add(data_final)
        .and_then(|value| value.checked_add(directory_final))
        .ok_or_else(|| limit("profiled directory-write workspace bound overflow"))?;
    let maximum_workspace_bytes = maximum_scratch_bytes
        .max(data_write_peak)
        .max(directory_write_peak)
        .max(maximum_final_bytes);
    let primary_entries = primary_runs
        .checked_add(primary_runs.div_ceil(u32::from(policy.fan_in)))
        .ok_or_else(|| limit("profiled primary scratch entry bound overflow"))?;
    let auxiliary_entries = auxiliary_runs
        .checked_add(auxiliary_runs.div_ceil(u32::from(policy.fan_in)))
        .ok_or_else(|| limit("profiled auxiliary scratch entry bound overflow"))?;
    let maximum_scratch_entries = primary_entries
        .max(auxiliary_entries)
        .checked_add(4)
        .ok_or_else(|| limit("profiled scratch entry bound overflow"))?;

    let page = spec.maximum_record_bytes as u64;
    let chunk_memory = policy
        .run_memory_bytes
        .checked_mul(2)
        .and_then(|value| value.checked_add(page))
        .and_then(|value| value.checked_add(analyzer_memory.peak_bytes))
        .ok_or_else(|| limit("external chunk memory bound overflow"))?;
    let merge_memory = u64::from(policy.fan_in)
        .checked_mul(
            page.checked_add((MAX_STRING_BYTES * 3 + 256) as u64)
                .ok_or_else(|| limit("external merge reader memory overflow"))?,
        )
        .and_then(|value| value.checked_add(page))
        .ok_or_else(|| limit("external merge memory bound overflow"))?;
    let final_memory = (MAX_TOP_BYTES as u64)
        .checked_add(page.saturating_mul(4))
        .and_then(|value| value.checked_add(MAX_METADATA_BYTES as u64))
        .ok_or_else(|| limit("external final memory bound overflow"))?;
    ExternalBuildPlan {
        memory: IndexMemoryEstimate::new(chunk_memory.max(merge_memory).max(final_memory), 0)?,
        run_memory_bytes: policy.run_memory_bytes,
        maximum_scratch_bytes,
        maximum_workspace_bytes,
        maximum_scratch_entries,
        maximum_final_bytes,
        final_file_count: 3,
        fan_in: policy.fan_in,
        maximum_runs,
        maximum_merge_passes,
    }
    .validate(source)
}

fn run_count_bound(charge: u64, records: u64, policy: ExternalPlanPolicy) -> Result<u32> {
    if records == 0 {
        return Ok(0);
    }
    let by_charge = charge
        .checked_mul(2)
        .and_then(|value| value.checked_add(policy.run_memory_bytes - 1))
        .map(|value| value / policy.run_memory_bytes)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| limit("profiled run count overflow"))?;
    u32::try_from(by_charge.min(records))
        .ok()
        .filter(|runs| *runs <= policy.maximum_runs)
        .ok_or_else(|| limit("profiled source exceeds configured run count"))
}

fn checked_merge_passes(runs: u32, fan_in: u16) -> Result<u16> {
    if runs == 0 {
        Ok(0)
    } else {
        merge_passes(u64::from(runs), fan_in)
    }
}

fn checked_add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("profiled workspace byte bound overflow"))
}

fn merge_passes(mut runs: u64, fan_in: u16) -> Result<u16> {
    let mut passes = 1_u16;
    while runs > u64::from(fan_in) {
        runs = runs.div_ceil(u64::from(fan_in));
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("external merge pass count overflow"))?;
    }
    Ok(passes)
}

fn validate_policy(policy: ExternalPlanPolicy) -> Result<()> {
    if policy.run_memory_bytes == 0
        || !(2..=256).contains(&policy.fan_in)
        || policy.maximum_runs == 0
        || policy.maximum_merge_passes == 0
        || policy.maximum_scratch_bytes < policy.run_memory_bytes
        || policy.maximum_final_bytes == 0
    {
        return Err(contract("external build policy is invalid"));
    }
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_types::CommitSeq;

    use super::*;

    #[test]
    fn plan_is_zero_retained_and_rejects_source_before_read() {
        let config = PagedFullTextConfig::default();
        let source = ExternalBuildSourceShape {
            snapshot: CommitSeq(9),
            maximum_records: 1_000,
            maximum_input_bytes: 1_000_000,
            maximum_record_bytes: 1_000,
            maximum_text_bytes: 512,
        };
        let spec = run_spec(&config, b"config", source.snapshot).unwrap();
        let analyzer = IndexMemoryEstimate::new(256_000, 128_000).unwrap();
        let plan = build_plan(
            &config,
            analyzer,
            source,
            spec,
            ExternalPlanPolicy::default(),
        )
        .unwrap();
        assert_eq!(plan.memory.retained_bytes, 0);
        assert_eq!(plan.final_file_count, 3);
        assert!(plan.memory.peak_bytes >= plan.run_memory_bytes);

        let oversized = ExternalBuildSourceShape {
            maximum_records: config.bm25.max_documents + 1,
            ..source
        };
        assert_eq!(
            build_plan(
                &config,
                analyzer,
                oversized,
                spec,
                ExternalPlanPolicy::default(),
            )
            .unwrap_err()
            .code,
            "PAGED_FULLTEXT_LIMIT"
        );
    }
}
