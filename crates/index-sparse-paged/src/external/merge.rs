use std::cmp::Reverse;
use std::collections::BinaryHeap;

use cognivium_common::Result;
use cognivium_index_api::{ArtifactBuildWorkspace, ExternalBuildPlan};

use super::run::{RunEmitter, RunKey, RunReader, RunRecord, RunRecordSource, RunSpec};
use super::spill::SpillRun;
use super::{corrupt, limit};

#[derive(Debug)]
pub(crate) struct MergeResult {
    pub(crate) run: SpillRun,
    pub(crate) passes: u16,
}

pub(crate) fn merge_runs(
    mut runs: Vec<SpillRun>,
    workspace: &mut cognivium_index_api::TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    read_window_bytes: u32,
) -> Result<Option<MergeResult>> {
    if runs.is_empty() {
        return Ok(None);
    }
    let fan_in = usize::from(plan.fan_in);
    let mut passes = 0_u16;
    while runs.len() > 1 {
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("sparse merge pass count overflows"))?;
        if passes > plan.maximum_merge_passes {
            return Err(limit("sparse merge exceeds its pass bound"));
        }
        let mut remaining = runs.into_iter();
        let mut next = Vec::new();
        loop {
            let group: Vec<_> = remaining.by_ref().take(fan_in).collect();
            if group.is_empty() {
                break;
            }
            let maximum_records = group.iter().try_fold(0_u64, |total, run| {
                total
                    .checked_add(run.summary.records)
                    .ok_or_else(|| limit("sparse merge record bound overflows"))
            })?;
            let source = MergeSource::new(&group, spec, read_window_bytes)?;
            let mut emitter = RunEmitter::new(spec, maximum_records, Box::new(source))?;
            let artifact = workspace.write_scratch(&mut emitter)?;
            let summary = emitter
                .summary()
                .cloned()
                .ok_or_else(|| corrupt("sparse merge emitter returned no summary"))?;
            if artifact.bytes != summary.file_bytes {
                return Err(corrupt("sparse merge bytes disagree with workspace"));
            }
            verify_run(artifact.source.clone(), spec, read_window_bytes, &summary)?;
            for input in group {
                workspace.remove_scratch(input.artifact.id)?;
            }
            next.push(SpillRun { artifact, summary });
        }
        runs = next;
    }
    let run = runs
        .pop()
        .ok_or_else(|| corrupt("sparse merge lost its final run"))?;
    Ok(Some(MergeResult { run, passes }))
}

pub(crate) fn verify_run(
    source: std::sync::Arc<dyn cognivium_index_api::ArtifactByteSource>,
    spec: RunSpec,
    read_window_bytes: u32,
    expected: &super::run::RunSummary,
) -> Result<()> {
    let mut reader = RunReader::open(source, spec, read_window_bytes)?;
    while reader.next_record()?.is_some() {}
    if reader.summary() != expected {
        return Err(corrupt("sparse run summary changed after publication"));
    }
    Ok(())
}

#[derive(Debug)]
struct MergeSource {
    readers: Vec<RunReader>,
    current: Vec<Option<RunRecord>>,
    heap: BinaryHeap<Reverse<(RunKey, usize)>>,
}

impl MergeSource {
    fn new(runs: &[SpillRun], spec: RunSpec, read_window_bytes: u32) -> Result<Self> {
        let mut readers = Vec::with_capacity(runs.len());
        let mut current = Vec::with_capacity(runs.len());
        let mut heap = BinaryHeap::with_capacity(runs.len());
        for (ordinal, run) in runs.iter().enumerate() {
            let mut reader = RunReader::open(run.artifact.source.clone(), spec, read_window_bytes)?;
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
            .ok_or_else(|| corrupt("sparse merge heap has no current record"))?;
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
            return Err(corrupt("sparse merge encountered a duplicate key"));
        }
        Ok(Some(record))
    }
}
