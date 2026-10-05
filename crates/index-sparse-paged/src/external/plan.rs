use cognivium_common::Result;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{ExternalBuildPlan, ExternalBuildSourceShape};

use crate::PagedSparseConfig;

use super::run::{RunSpec, maximum_record_payload, maximum_run_bytes};
use super::{contract, limit};

const RUN_OWNER_BYTES: u64 = 256;
const SORT_SLOT_BYTES: u64 = 16;
const RUN_ENVELOPE_BYTES: u64 = 224;
const ROOT_OWNER_MULTIPLIER: u64 = 8;

pub(crate) fn plan_external(
    config: &PagedSparseConfig,
    source: ExternalBuildSourceShape,
    spec: RunSpec,
) -> Result<ExternalBuildPlan> {
    config.validate()?;
    source.validate()?;
    spec.validate()?;
    if source.snapshot != spec.snapshot
        || source.maximum_records > config.build.documents.maximum_entries
    {
        return Err(contract("sparse external plan is not bound to its source"));
    }
    let documents = source.maximum_records;
    let postings = documents
        .checked_mul(u64::from(config.build.maximum_entries_per_document))
        .ok_or_else(|| limit("sparse external posting bound overflows"))?
        .min(config.build.postings.maximum_total_postings)
        .min(config.build.documents.maximum_total_sparse_entries);
    let output_records = documents
        .checked_add(postings)
        .ok_or_else(|| limit("sparse external output record bound overflows"))?;
    let maximum_record_memory = maximum_record_payload(spec)?
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(RUN_OWNER_BYTES + SORT_SLOT_BYTES + 8))
        .ok_or_else(|| limit("sparse external record memory bound overflows"))?;
    if maximum_record_memory > config.external.run_memory_bytes {
        return Err(limit("one sparse external record exceeds run memory"));
    }
    let records_per_run = (config.external.run_memory_bytes / maximum_record_memory).max(1);
    let initial_runs_u64 = output_records.div_ceil(records_per_run).max(1);
    let maximum_runs = u32::try_from(initial_runs_u64)
        .ok()
        .filter(|runs| *runs <= config.external.maximum_runs)
        .ok_or_else(|| limit("sparse external initial run count exceeds policy"))?;
    let maximum_merge_passes = merge_passes(initial_runs_u64, config.external.fan_in)?;
    if maximum_merge_passes > config.external.maximum_merge_passes {
        return Err(limit("sparse external merge pass count exceeds policy"));
    }

    let one_generation_run = maximum_run_bytes(spec, output_records.max(1))?;
    let next_runs = initial_runs_u64.div_ceil(u64::from(config.external.fan_in));
    let run_envelopes = initial_runs_u64
        .checked_add(next_runs)
        .and_then(|count| count.checked_mul(RUN_ENVELOPE_BYTES))
        .ok_or_else(|| limit("sparse external run envelope bound overflows"))?;
    let merge_scratch = one_generation_run
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(run_envelopes))
        .ok_or_else(|| limit("sparse external merge scratch bound overflows"))?;

    let maximum_final_bytes = u64::from(config.build.meta.maximum_meta_bytes)
        .checked_add(config.build.postings.directory.maximum_directory_bytes)
        .and_then(|bytes| bytes.checked_add(config.build.postings.maximum_postings_bytes))
        .and_then(|bytes| bytes.checked_add(config.build.documents.maximum_directory_bytes))
        .ok_or_else(|| limit("sparse external final byte bound overflows"))?;
    let maximum_scratch_bytes = merge_scratch.max(config.external.run_memory_bytes);
    if maximum_scratch_bytes > config.external.maximum_scratch_bytes
        || maximum_final_bytes > config.external.maximum_final_bytes
    {
        return Err(limit("sparse external storage bounds exceed policy"));
    }
    let maximum_workspace_bytes = maximum_scratch_bytes
        .checked_add(maximum_final_bytes)
        .ok_or_else(|| limit("sparse external workspace bound overflows"))?;
    let maximum_scratch_entries = initial_runs_u64
        .checked_add(next_runs)
        .and_then(|value| value.checked_add(1))
        .and_then(|value| u32::try_from(value).ok())
        .ok_or_else(|| limit("sparse external scratch entry bound overflows"))?;

    let one_merge_reader = maximum_record_memory
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(u64::from(config.external.read_window_bytes)))
        .ok_or_else(|| limit("sparse merge reader memory overflows"))?;
    let merge_memory = u64::from(config.external.fan_in)
        .checked_mul(one_merge_reader)
        .ok_or_else(|| limit("sparse merge memory overflows"))?;
    let layout_memory = u64::from(config.build.postings.directory.maximum_root_bytes)
        .checked_add(u64::from(config.build.documents.maximum_root_bytes))
        .and_then(|bytes| bytes.checked_mul(ROOT_OWNER_MULTIPLIER))
        .and_then(|bytes| {
            bytes.checked_add(u64::from(config.build.postings.page.maximum_page_bytes) * 3)
        })
        .and_then(|bytes| {
            bytes.checked_add(u64::from(config.build.postings.directory.leaf_page_bytes) * 2)
        })
        .and_then(|bytes| bytes.checked_add(u64::from(config.build.documents.leaf_page_bytes) * 2))
        .and_then(|bytes| bytes.checked_add(u64::from(config.external.read_window_bytes)))
        .ok_or_else(|| limit("sparse external layout memory overflows"))?;
    let identity_memory = config
        .model
        .cloned_memory_bytes()?
        .checked_mul(4)
        .ok_or_else(|| limit("sparse external identity ownership overflows"))?;
    let memory = IndexMemoryEstimate::new(
        config
            .external
            .run_memory_bytes
            .max(merge_memory)
            .max(layout_memory)
            .checked_add(identity_memory)
            .ok_or_else(|| limit("sparse external total memory overflows"))?,
        0,
    )?;
    ExternalBuildPlan {
        memory,
        run_memory_bytes: config.external.run_memory_bytes,
        maximum_scratch_bytes,
        maximum_workspace_bytes,
        maximum_scratch_entries,
        maximum_final_bytes,
        final_file_count: 4,
        fan_in: config.external.fan_in,
        maximum_runs,
        maximum_merge_passes,
    }
    .validate(source)
}

fn merge_passes(mut runs: u64, fan_in: u16) -> Result<u16> {
    let mut passes = 1_u16;
    while runs > 1 {
        runs = runs.div_ceil(u64::from(fan_in));
        if runs > 1 {
            passes = passes
                .checked_add(1)
                .ok_or_else(|| limit("sparse merge pass count overflows"))?;
        }
    }
    Ok(passes)
}
