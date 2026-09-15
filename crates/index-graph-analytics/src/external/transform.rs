use cognivium_common::{Result, StableError};
use cognivium_index_api::{ExternalBuildPlan, TrackedArtifactBuildWorkspace};

use super::chunk::{SpillRun, spill_chunk};
use super::record::RunRecord;
use super::run::{RunRecordSource, RunSpec};

const RECORD_OWNER_AND_SORT_BYTES: u64 = 200;

#[derive(Debug)]
pub(crate) struct TransformSpill {
    pub(crate) runs: Vec<SpillRun>,
    pub(crate) records: u64,
    pub(crate) payload_bytes: u64,
}

pub(crate) fn spill_record_source(
    source: &mut dyn RunRecordSource,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    maximum_records: u64,
    maximum_payload_bytes: u64,
) -> Result<TransformSpill> {
    let spec = spec.validate()?;
    let mut chunk = Vec::<RunRecord>::new();
    let mut chunk_bytes = 0_u64;
    let mut runs = Vec::new();
    let mut records = 0_u64;
    let mut payload_bytes = 0_u64;
    while let Some(record) = source.next_record()? {
        let encoded = record.encoded_bytes()? as u64;
        let charge = add(mul(encoded, 2)?, RECORD_OWNER_AND_SORT_BYTES)?;
        if encoded > u64::from(spec.maximum_record_bytes) || charge > plan.run_memory_bytes {
            return Err(limit("transformed graph record exceeds run memory"));
        }
        records = add(records, 1)?;
        payload_bytes = add(payload_bytes, encoded)?;
        if records > maximum_records || payload_bytes > maximum_payload_bytes {
            return Err(limit("transformed graph stream exceeds frozen projection"));
        }
        if !chunk.is_empty()
            && chunk_bytes
                .checked_add(charge)
                .is_none_or(|value| value > plan.run_memory_bytes)
        {
            spill_chunk(&mut chunk, workspace, spec, plan, &mut runs)?;
            chunk_bytes = 0;
        }
        chunk_bytes = add(chunk_bytes, charge)?;
        chunk.push(record);
    }
    if !chunk.is_empty() {
        spill_chunk(&mut chunk, workspace, spec, plan, &mut runs)?;
    }
    Ok(TransformSpill {
        runs,
        records,
        payload_bytes,
    })
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("graph transform byte count overflow"))
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("graph transform byte count overflow"))
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}
