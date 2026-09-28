use std::cmp::Ordering;

use cognivium_common::{Result, StableError};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactBuildWorkspace, DeltaOperation, ExternalBuildPlan, ExternalBuildProfiler,
    IndexDeltaSource, ScratchArtifact,
};

use crate::PagedVectorConfig;
use crate::build::external::run::{RunEmitter, RunRecord, RunSpec, RunSummary};
use crate::build::external::workspace::TrackedWorkspace;

const RUN_RECORD_OWNER_BYTES: u64 = 160;
const SORT_POINTER_BYTES: u64 = 8;

#[derive(Debug, Clone)]
pub(crate) struct SpillRun {
    pub(crate) artifact: ScratchArtifact,
    pub(crate) summary: RunSummary,
}

#[derive(Debug)]
pub(crate) struct SpillResult {
    pub(crate) runs: Vec<SpillRun>,
    pub(crate) source_records: u64,
    pub(crate) source_bytes: u64,
}

pub(crate) fn spill_chunks(
    source: &mut dyn IndexDeltaSource,
    workspace: &mut TrackedWorkspace<'_>,
    config: &PagedVectorConfig,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    maximum_run_bytes: u64,
    mut profiler: Option<&mut dyn ExternalBuildProfiler>,
) -> Result<SpillResult> {
    let mut chunk = Vec::new();
    let mut chunk_bytes = 0_u64;
    let mut runs = Vec::new();
    let mut source_records = 0_u64;
    let mut source_bytes = 0_u64;
    let mut input_ordinal = 0_u64;
    let mut previous_commit = None;

    while let Some(delta) = source.next()? {
        if let Some(profiler) = profiler.as_deref_mut() {
            profiler.observe(&delta)?;
        }
        if delta.commit_seq > spec.snapshot
            || previous_commit.is_some_and(|previous| delta.commit_seq < previous)
        {
            return Err(corrupt("external source watermark is invalid"));
        }
        let delta_bytes = index_delta_memory_bytes(&delta)?;
        source_records = source_records
            .checked_add(1)
            .ok_or_else(|| limit("external source record count overflow"))?;
        source_bytes = source_bytes
            .checked_add(delta_bytes)
            .ok_or_else(|| limit("external source byte count overflow"))?;
        let ordinal = input_ordinal;
        input_ordinal = input_ordinal
            .checked_add(1)
            .ok_or_else(|| limit("external input ordinal overflow"))?;
        previous_commit = Some(delta.commit_seq);

        let Some(record) = to_run_record(delta, config, ordinal)? else {
            continue;
        };
        let charge = delta_bytes
            .checked_add(RUN_RECORD_OWNER_BYTES)
            .and_then(|bytes| bytes.checked_add(SORT_POINTER_BYTES))
            .ok_or_else(|| limit("external chunk charge overflow"))?;
        if charge > plan.run_memory_bytes {
            return Err(limit(
                "one external source record exceeds the run memory pool",
            ));
        }
        if !chunk.is_empty()
            && chunk_bytes
                .checked_add(charge)
                .is_none_or(|bytes| bytes > plan.run_memory_bytes)
        {
            spill_chunk(
                &mut chunk,
                workspace,
                spec,
                plan,
                maximum_run_bytes,
                &mut runs,
            )?;
            chunk_bytes = 0;
        }
        chunk_bytes = chunk_bytes
            .checked_add(charge)
            .ok_or_else(|| limit("external chunk byte count overflow"))?;
        chunk.push(record);
    }
    if !chunk.is_empty() {
        spill_chunk(
            &mut chunk,
            workspace,
            spec,
            plan,
            maximum_run_bytes,
            &mut runs,
        )?;
    }
    Ok(SpillResult {
        runs,
        source_records,
        source_bytes,
    })
}

fn to_run_record(
    delta: cognivium_index_api::IndexDelta,
    config: &PagedVectorConfig,
    input_ordinal: u64,
) -> Result<Option<RunRecord>> {
    if delta.operation == DeltaOperation::Noop {
        return Ok(None);
    }
    let key = crate::model::DocumentKey::new(delta.tenant.as_str(), delta.resource_id.as_str());
    let vector = match delta.operation {
        DeltaOperation::Upsert => delta
            .vector
            .map(|vector| {
                let vector = config.prepare_stored_vector(&vector)?;
                Ok(vector.into_owned())
            })
            .transpose()?,
        DeltaOperation::Delete => None,
        DeltaOperation::Noop => unreachable!("noop returned before record conversion"),
    };
    Ok(Some(RunRecord {
        key,
        commit: delta.commit_seq,
        input_ordinal,
        vector,
    }))
}

fn spill_chunk(
    chunk: &mut Vec<RunRecord>,
    workspace: &mut TrackedWorkspace<'_>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    maximum_run_bytes: u64,
    runs: &mut Vec<SpillRun>,
) -> Result<()> {
    if runs.len() >= plan.maximum_runs as usize {
        return Err(limit(
            "external build exceeds its maximum initial run count",
        ));
    }
    chunk.sort_unstable_by(|left, right| {
        left.key
            .cmp(&right.key)
            .then_with(|| right.commit.cmp(&left.commit))
            .then_with(|| right.input_ordinal.cmp(&left.input_ordinal))
    });
    chunk.dedup_by(|right, left| right.key == left.key);
    debug_assert!(
        chunk
            .windows(2)
            .all(|window| window[0].key.cmp(&window[1].key) == Ordering::Less)
    );
    let records = std::mem::take(chunk);
    let mut emitter = RunEmitter::from_records_bounded(spec, records, maximum_run_bytes)?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let summary = emitter
        .summary()
        .cloned()
        .ok_or_else(|| corrupt("external run emitter returned no summary"))?;
    if artifact.bytes != summary.file_bytes {
        return Err(corrupt(
            "external run bytes disagree with workspace receipt",
        ));
    }
    runs.push(SpillRun { artifact, summary });
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
