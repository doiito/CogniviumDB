use cognivium_common::{Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{ExternalBuildPlan, ExternalBuildSourceShape};

use super::run::RunSpec;
use crate::PagedFullTextConfig;
use crate::config::{MAX_METADATA_BYTES, MAX_STRING_BYTES, MAX_TOP_BYTES};

const DEFAULT_RUN_MEMORY_BYTES: u64 = 32 * 1024 * 1024;
const DEFAULT_FAN_IN: u16 = 16;
const DEFAULT_MAX_RUNS: u32 = 4_096;
const DEFAULT_MAX_MERGE_PASSES: u16 = 16;
const DEFAULT_MAX_SCRATCH_BYTES: u64 = 2 * 1024 * 1024 * 1024 * 1024;
const DEFAULT_MAX_FINAL_BYTES: u64 = 2 * 1024 * 1024 * 1024 * 1024;
const RUN_RECORD_OWNER_BYTES: u64 = 192;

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
    source: ExternalBuildSourceShape,
    spec: RunSpec,
    policy: ExternalPlanPolicy,
) -> Result<ExternalBuildPlan> {
    source.validate()?;
    spec.validate()?;
    validate_policy(policy)?;
    if spec.snapshot != source.snapshot || source.maximum_records > config.bm25.max_documents {
        return Err(limit(
            "external source shape exceeds the configured document bound",
        ));
    }
    let minimum_input = source
        .maximum_input_bytes
        .checked_add(
            source
                .maximum_records
                .checked_mul(RUN_RECORD_OWNER_BYTES)
                .ok_or_else(|| limit("external source accounting overflow"))?,
        )
        .ok_or_else(|| limit("external source accounting overflow"))?;
    let estimated_runs = minimum_input.div_ceil(policy.run_memory_bytes).max(1);
    if estimated_runs > u64::from(policy.maximum_runs) {
        return Err(limit("external source exceeds the configured run count"));
    }
    let maximum_scratch_entries = policy
        .maximum_runs
        .checked_add(policy.maximum_runs.div_ceil(u32::from(policy.fan_in)))
        .and_then(|value| value.checked_add(4))
        .ok_or_else(|| limit("external scratch entry bound overflow"))?;
    let page = spec.maximum_record_bytes as u64;
    let chunk_memory = policy
        .run_memory_bytes
        .checked_mul(2)
        .and_then(|value| value.checked_add(page))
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
        maximum_scratch_bytes: policy.maximum_scratch_bytes,
        maximum_scratch_entries,
        maximum_final_bytes: policy.maximum_final_bytes,
        final_file_count: 3,
        fan_in: policy.fan_in,
        maximum_runs: policy.maximum_runs,
        maximum_merge_passes: policy.maximum_merge_passes,
    }
    .validate(source)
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
        };
        let spec = run_spec(&config, b"config", source.snapshot).unwrap();
        let plan = build_plan(&config, source, spec, ExternalPlanPolicy::default()).unwrap();
        assert_eq!(plan.memory.retained_bytes, 0);
        assert_eq!(plan.final_file_count, 3);
        assert!(plan.memory.peak_bytes >= plan.run_memory_bytes);

        let oversized = ExternalBuildSourceShape {
            maximum_records: config.bm25.max_documents + 1,
            ..source
        };
        assert_eq!(
            build_plan(&config, oversized, spec, ExternalPlanPolicy::default())
                .unwrap_err()
                .code,
            "PAGED_FULLTEXT_LIMIT"
        );
    }
}
