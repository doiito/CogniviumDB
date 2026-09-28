use std::cmp::Reverse;
use std::collections::BinaryHeap;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactBuildWorkspace, ExternalBuildPlan};

use crate::PagedVectorConfig;
use crate::authority_plan::AuthorityPlan;
use crate::build::external::chunk::SpillRun;
use crate::build::external::run::{RunEmitter, RunReader, RunRecord, RunRecordSource, RunSpec};
use crate::build::external::workspace::TrackedWorkspace;

#[derive(Debug)]
pub(crate) struct MergeResult {
    pub(crate) run: SpillRun,
    pub(crate) passes: u16,
    pub(crate) data_plan: AuthorityPlan,
}

pub(crate) fn merge_runs(
    mut runs: Vec<SpillRun>,
    workspace: &mut TrackedWorkspace<'_>,
    config: &PagedVectorConfig,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    maximum_run_bytes: u64,
) -> Result<Option<MergeResult>> {
    if runs.is_empty() {
        return Ok(None);
    }
    let fan_in = usize::from(plan.fan_in);
    let mut passes = 0_u16;
    while runs.len() > fan_in {
        passes = next_pass(passes, plan)?;
        runs = merge_round(
            runs,
            workspace,
            config,
            spec,
            fan_in,
            false,
            maximum_run_bytes,
        )?
        .0;
    }
    passes = next_pass(passes, plan)?;
    let (mut final_round, data_plan) = merge_round(
        runs,
        workspace,
        config,
        spec,
        fan_in,
        true,
        maximum_run_bytes,
    )?;
    if final_round.len() != 1 {
        return Err(corrupt("final external merge did not produce one run"));
    }
    Ok(Some(MergeResult {
        run: final_round.pop().expect("one final run was checked"),
        passes,
        data_plan: data_plan
            .ok_or_else(|| corrupt("final external merge returned no data plan"))?,
    }))
}

fn next_pass(current: u16, plan: ExternalBuildPlan) -> Result<u16> {
    let next = current
        .checked_add(1)
        .ok_or_else(|| limit("external merge pass count overflow"))?;
    if next > plan.maximum_merge_passes {
        return Err(limit("external build exceeds its merge pass bound"));
    }
    Ok(next)
}

fn merge_round(
    runs: Vec<SpillRun>,
    workspace: &mut TrackedWorkspace<'_>,
    config: &PagedVectorConfig,
    spec: RunSpec,
    fan_in: usize,
    drop_tombstones: bool,
    maximum_run_bytes: u64,
) -> Result<(Vec<SpillRun>, Option<AuthorityPlan>)> {
    let mut remaining = runs.into_iter();
    let mut output = Vec::new();
    let mut data_plan = None;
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
        let source = MergeSource::new(&group, spec, drop_tombstones)?;
        let mut emitter = if drop_tombstones {
            RunEmitter::new_bounded_with_data_plan(
                spec,
                maximum_records,
                maximum_run_bytes,
                Box::new(source),
                config,
            )?
        } else {
            RunEmitter::new_bounded(spec, maximum_records, maximum_run_bytes, Box::new(source))?
        };
        let artifact = workspace.write_scratch(&mut emitter)?;
        let summary = emitter
            .summary()
            .cloned()
            .ok_or_else(|| corrupt("merged run emitter returned no summary"))?;
        if artifact.bytes != summary.file_bytes {
            return Err(corrupt("merged run bytes disagree with workspace receipt"));
        }
        if let Some(final_plan) = emitter.data_plan()
            && data_plan.replace(final_plan).is_some()
        {
            return Err(corrupt(
                "final external merge produced more than one data plan",
            ));
        }
        verify_run(&artifact, spec, &summary)?;
        for input in group {
            workspace.remove_scratch(input.artifact.id)?;
        }
        output.push(SpillRun { artifact, summary });
    }
    Ok((output, data_plan))
}

pub(crate) fn verify_run(
    artifact: &cognivium_index_api::ScratchArtifact,
    spec: RunSpec,
    expected: &crate::build::external::run::RunSummary,
) -> Result<()> {
    let mut reader = RunReader::open(artifact.source.clone(), spec)?;
    let mut records = 0_u64;
    while reader.next_record()?.is_some() {
        records = records
            .checked_add(1)
            .ok_or_else(|| corrupt("verified run record count overflow"))?;
    }
    if records != expected.records || artifact.bytes != expected.file_bytes {
        return Err(corrupt("verified run summary changed after publication"));
    }
    Ok(())
}

#[derive(Debug)]
struct MergeSource {
    readers: Vec<RunReader>,
    current: Vec<Option<RunRecord>>,
    heap: BinaryHeap<Reverse<(crate::model::DocumentKey, usize)>>,
    drop_tombstones: bool,
}

impl MergeSource {
    fn new(runs: &[SpillRun], spec: RunSpec, drop_tombstones: bool) -> Result<Self> {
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
            drop_tombstones,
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
        loop {
            let Some(Reverse((key, index))) = self.heap.pop() else {
                return Ok(None);
            };
            let mut winner = self.take_and_refill(index)?;
            while self
                .heap
                .peek()
                .is_some_and(|Reverse((next, _))| next == &key)
            {
                let Reverse((_, duplicate_index)) = self.heap.pop().expect("peeked heap entry");
                let candidate = self.take_and_refill(duplicate_index)?;
                if (candidate.commit, candidate.input_ordinal)
                    > (winner.commit, winner.input_ordinal)
                {
                    winner = candidate;
                }
            }
            if !self.drop_tombstones || winner.vector.is_some() {
                return Ok(Some(winner));
            }
        }
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
