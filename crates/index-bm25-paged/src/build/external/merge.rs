use std::cmp::Reverse;
use std::collections::BinaryHeap;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactBuildWorkspace, ExternalBuildPlan};

use super::chunk::SpillRun;
use super::record::RunRecord;
use super::run::{RunEmitter, RunReader, RunRecordSource, RunSpec};
use super::workspace::TrackedWorkspace;

#[derive(Debug)]
pub(crate) struct MergeResult {
    pub(crate) run: SpillRun,
    pub(crate) passes: u16,
}

pub(crate) fn merge_runs(
    mut runs: Vec<SpillRun>,
    workspace: &mut TrackedWorkspace<'_>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
) -> Result<Option<MergeResult>> {
    if runs.is_empty() {
        return Ok(None);
    }
    let fan_in = usize::from(plan.fan_in);
    let mut passes = 0_u16;
    while runs.len() > fan_in {
        passes = next_pass(passes, plan)?;
        runs = merge_round(runs, workspace, spec, fan_in)?;
    }
    passes = next_pass(passes, plan)?;
    let mut final_round = merge_round(runs, workspace, spec, fan_in)?;
    if final_round.len() != 1 {
        return Err(corrupt("external final merge did not produce one run"));
    }
    Ok(Some(MergeResult {
        run: final_round.pop().expect("one merged run was checked"),
        passes,
    }))
}

fn next_pass(current: u16, plan: ExternalBuildPlan) -> Result<u16> {
    current
        .checked_add(1)
        .filter(|next| *next <= plan.maximum_merge_passes)
        .ok_or_else(|| limit("external build exceeds its merge pass bound"))
}

fn merge_round(
    runs: Vec<SpillRun>,
    workspace: &mut TrackedWorkspace<'_>,
    spec: RunSpec,
    fan_in: usize,
) -> Result<Vec<SpillRun>> {
    let mut remaining = runs.into_iter();
    let mut output = Vec::new();
    loop {
        let group: Vec<_> = remaining.by_ref().take(fan_in).collect();
        if group.is_empty() {
            break;
        }
        let maximum_records = group.iter().try_fold(0_u64, |total, run| {
            total
                .checked_add(run.summary.records)
                .ok_or_else(|| limit("external merge record bound overflow"))
        })?;
        let maximum_payload = group.iter().try_fold(0_u64, |total, run| {
            total
                .checked_add(run.summary.payload_bytes)
                .ok_or_else(|| limit("external merge payload bound overflow"))
        })?;
        let source = MergeSource::new(&group, spec)?;
        let mut emitter =
            RunEmitter::new(spec, maximum_records, maximum_payload, Box::new(source))?;
        let artifact = workspace.write_scratch(&mut emitter)?;
        let summary = emitter
            .summary()
            .cloned()
            .ok_or_else(|| corrupt("external merge emitter returned no summary"))?;
        if artifact.bytes != summary.file_bytes {
            return Err(corrupt("external merge bytes disagree with workspace"));
        }
        verify_run(&artifact, spec, &summary)?;
        for input in group {
            workspace.remove_scratch(input.artifact.id)?;
        }
        output.push(SpillRun { artifact, summary });
    }
    Ok(output)
}

pub(crate) fn verify_run(
    artifact: &cognivium_index_api::ScratchArtifact,
    spec: RunSpec,
    expected: &super::run::RunSummary,
) -> Result<()> {
    let mut reader = RunReader::open(artifact.source.clone(), spec)?;
    let mut records = 0_u64;
    while reader.next_record()?.is_some() {
        records = records
            .checked_add(1)
            .ok_or_else(|| corrupt("external verify record count overflow"))?;
    }
    if records != expected.records
        || reader.summary() != expected
        || artifact.bytes != expected.file_bytes
    {
        return Err(corrupt("external verified run summary changed"));
    }
    Ok(())
}

#[derive(Debug)]
struct MergeSource {
    readers: Vec<RunReader>,
    current: Vec<Option<RunRecord>>,
    heap: BinaryHeap<Reverse<(super::record::RunKey, usize)>>,
}

impl MergeSource {
    fn new(runs: &[SpillRun], spec: RunSpec) -> Result<Self> {
        let mut readers = Vec::with_capacity(runs.len());
        let mut current = Vec::with_capacity(runs.len());
        let mut heap = BinaryHeap::with_capacity(runs.len());
        for (ordinal, run) in runs.iter().enumerate() {
            let mut reader = RunReader::open(run.artifact.source.clone(), spec)?;
            let record = reader.next_record()?;
            if let Some(record) = &record {
                heap.push(Reverse((record.key.clone(), ordinal)));
            }
            readers.push(reader);
            current.push(record);
        }
        Ok(Self {
            readers,
            current,
            heap,
        })
    }

    fn take_and_refill(&mut self, index: usize) -> Result<RunRecord> {
        let record = self
            .current
            .get_mut(index)
            .and_then(Option::take)
            .ok_or_else(|| corrupt("external merge heap has no current record"))?;
        let next = self.readers[index].next_record()?;
        if let Some(next) = &next {
            self.heap.push(Reverse((next.key.clone(), index)));
        }
        self.current[index] = next;
        Ok(record)
    }
}

impl RunRecordSource for MergeSource {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        let Some(Reverse((key, index))) = self.heap.pop() else {
            return Ok(None);
        };
        let record = self.take_and_refill(index)?;
        if self
            .heap
            .peek()
            .is_some_and(|Reverse((next, _))| next == &key)
        {
            return Err(corrupt("external source contains a duplicate tagged key"));
        }
        Ok(Some(record))
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}
