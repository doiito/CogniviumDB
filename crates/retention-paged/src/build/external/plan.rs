use cognivium_common::{Result, StableError};
use cognivium_external_sort::{
    DuplicatePolicy, ExternalSortAdmissionPlan, SortPlan, SortPolicy, SourceShape,
};
use cognivium_page_codec::PageCodecRuntime;

use super::RetentionExternalTableSourceShape;
use crate::build::{RetentionTableBuildConfig, RetentionTableBuildPlan, plan_retention_table};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionExternalTableBuildPlan {
    pub source: RetentionExternalTableSourceShape,
    pub sort: SortPlan,
    pub admission: ExternalSortAdmissionPlan,
    pub table: RetentionTableBuildPlan,
    pub maximum_combined_memory_bytes: u64,
    pub maximum_combined_device_bytes: u64,
}

pub fn plan_external_retention_table(
    source: RetentionExternalTableSourceShape,
    policy: SortPolicy,
    config: RetentionTableBuildConfig,
    codecs: &PageCodecRuntime,
) -> Result<RetentionExternalTableBuildPlan> {
    let source = source.validate()?;
    config.validate(source.table)?;
    if source.snapshot != config.data.base_seq
        || source.snapshot != config.data.delta_seq
        || policy.duplicate_policy != DuplicatePolicy::Reject
    {
        return Err(contract(
            "retention external plan requires one snapshot and duplicate rejection",
        ));
    }
    let table = plan_retention_table(source.table, config, codecs)?;
    let sort = SortPlan::build(
        SourceShape {
            records: source.records,
            key_bytes: source.key_bytes,
            value_bytes: source.value_bytes,
            maximum_key_bytes: source.maximum_key_bytes,
            maximum_value_bytes: source.maximum_value_bytes,
        },
        policy,
    )?;
    let admission = ExternalSortAdmissionPlan::build(sort, Some(codecs))?;
    let maximum_combined_memory_bytes = admission
        .main_memory_bytes
        .checked_add(admission.codec_session_bytes)
        .and_then(|bytes| bytes.checked_add(table.maximum_operation_memory_bytes as u64))
        .ok_or_else(|| limit("retention external combined memory bound overflow"))?;
    let maximum_combined_device_bytes = sort
        .maximum_scratch_bytes
        .checked_add(table.maximum_final_bytes)
        .and_then(|bytes| bytes.checked_add(table.scratch.maximum_file_bytes))
        .ok_or_else(|| limit("retention external combined device bound overflow"))?;
    Ok(RetentionExternalTableBuildPlan {
        source,
        sort,
        admission,
        table,
        maximum_combined_memory_bytes,
        maximum_combined_device_bytes,
    })
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_PLAN_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_PLAN_LIMIT", message)
}
