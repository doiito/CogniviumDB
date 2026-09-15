use std::cmp::Reverse;
use std::collections::BinaryHeap;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, TrackedArtifactBuildWorkspace,
};

use super::chunk::SpillRun;
use super::record::RunRecord;
use super::run::{RunEmitter, RunReader, RunRecordSource, RunSpec};

#[derive(Debug, Clone)]
pub(crate) struct WeightedSpillRun {
    pub(crate) run: SpillRun,
    pub(crate) total_weight: u64,
}

#[derive(Debug)]
pub(crate) struct WeightedMergeResult {
    pub(crate) run: WeightedSpillRun,
    pub(crate) passes: u16,
}

pub(crate) fn merge_weighted_runs(
    mut runs: Vec<WeightedSpillRun>,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
) -> Result<Option<WeightedMergeResult>> {
    if runs.is_empty() {
        return Ok(None);
    }
    validate_plan(plan)?;
    if runs.len() > plan.maximum_runs as usize {
        return Err(limit("weighted initial runs exceed frozen plan"));
    }
    let required = merge_depth(runs.len() as u64, plan.fan_in)?;
    if required > plan.maximum_merge_passes {
        return Err(limit("weighted merge rounds exceed frozen plan"));
    }
    let mut passes = 0_u16;
    while runs.len() > 1 {
        passes = passes
            .checked_add(1)
            .filter(|value| *value <= plan.maximum_merge_passes)
            .ok_or_else(|| limit("weighted merge pass count overflow"))?;
        let mut next = Vec::new();
        next.try_reserve(runs.len().div_ceil(plan.fan_in as usize))
            .map_err(|_| limit("weighted merge metadata allocation failed"))?;
        for group in runs.chunks(plan.fan_in as usize) {
            if group.len() == 1 {
                next.push(group[0].clone());
            } else {
                let output = merge_group(group, workspace, spec)?;
                for input in group {
                    workspace.remove_scratch(input.run.artifact.id)?;
                }
                next.push(output);
            }
        }
        runs = next;
    }
    Ok(Some(WeightedMergeResult {
        run: runs
            .pop()
            .ok_or_else(|| contract("weighted merge lost its final run"))?,
        passes,
    }))
}

fn merge_group(
    group: &[WeightedSpillRun],
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
) -> Result<WeightedSpillRun> {
    let maximum_records = group
        .iter()
        .try_fold(0_u64, |total, run| add(total, run.run.summary.records))?;
    let maximum_payload_bytes = group.iter().try_fold(0_u64, |total, run| {
        add(total, run.run.summary.payload_bytes)
    })?;
    let expected_weight = group
        .iter()
        .try_fold(0_u64, |total, run| add(total, run.total_weight))?;
    let source = WeightedMergeSource::open(group, workspace, spec, expected_weight)?;
    let mut emitter = RunEmitter::new(
        spec,
        maximum_records,
        maximum_payload_bytes,
        Box::new(source),
    )?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let summary = emitter
        .summary()
        .cloned()
        .ok_or_else(|| contract("weighted merge emitter returned no summary"))?;
    if artifact.bytes != summary.file_bytes || summary.records > maximum_records {
        return Err(contract("weighted merged run summary differs"));
    }
    Ok(WeightedSpillRun {
        run: SpillRun { artifact, summary },
        total_weight: expected_weight,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct HeapEntry {
    record: RunRecord,
    source: usize,
}

#[derive(Debug)]
struct WeightedMergeSource {
    readers: Vec<RunReader>,
    heap: BinaryHeap<Reverse<HeapEntry>>,
    expected_weight: u64,
    observed_weight: u64,
    previous_output: Option<(u32, u32)>,
}

#[derive(Debug)]
struct PoppedEdge {
    record: RunRecord,
    reader: usize,
    source: u32,
    destination: u32,
    weight: u64,
}

impl WeightedMergeSource {
    fn open(
        runs: &[WeightedSpillRun],
        workspace: &TrackedArtifactBuildWorkspace<'_>,
        spec: RunSpec,
        expected_weight: u64,
    ) -> Result<Self> {
        let mut readers = Vec::new();
        readers
            .try_reserve_exact(runs.len())
            .map_err(|_| limit("weighted merge reader allocation failed"))?;
        for run in runs {
            let artifact = workspace.open_scratch(run.run.artifact.id)?;
            if artifact.digest != run.run.artifact.digest
                || artifact.bytes != run.run.artifact.bytes
            {
                return Err(corrupt("weighted scratch identity changed before merge"));
            }
            readers.push(RunReader::open(artifact.source, spec, &run.run.summary)?);
        }
        let mut output = Self {
            readers,
            heap: BinaryHeap::new(),
            expected_weight,
            observed_weight: 0,
            previous_output: None,
        };
        output
            .heap
            .try_reserve(runs.len())
            .map_err(|_| limit("weighted merge heap allocation failed"))?;
        for source in 0..output.readers.len() {
            output.advance(source)?;
        }
        Ok(output)
    }

    fn advance(&mut self, source: usize) -> Result<()> {
        if let Some(record) = self.readers[source].next_record()? {
            record.decode_weighted_edge()?;
            self.heap.push(Reverse(HeapEntry { record, source }));
        }
        Ok(())
    }

    fn pop(&mut self) -> Result<Option<PoppedEdge>> {
        let Some(Reverse(entry)) = self.heap.pop() else {
            return Ok(None);
        };
        let (source, destination, weight) = entry.record.decode_weighted_edge()?;
        Ok(Some(PoppedEdge {
            record: entry.record,
            reader: entry.source,
            source,
            destination,
            weight,
        }))
    }
}

impl RunRecordSource for WeightedMergeSource {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        let Some(first) = self.pop()? else {
            if self.observed_weight != self.expected_weight {
                return Err(corrupt("weighted merge input total differs"));
            }
            return Ok(None);
        };
        self.advance(first.reader)?;
        let edge_source = first.source;
        let destination = first.destination;
        let mut weight = first.weight;
        self.observed_weight = add(self.observed_weight, weight)?;
        while self
            .heap
            .peek()
            .is_some_and(|entry| first.record.same_identity(&entry.0.record))
        {
            let duplicate = self
                .pop()?
                .ok_or_else(|| contract("weighted merge heap changed while peeking"))?;
            if (duplicate.source, duplicate.destination) != (edge_source, destination) {
                return Err(corrupt("weighted duplicate identity decoded differently"));
            }
            self.advance(duplicate.reader)?;
            weight = add(weight, duplicate.weight)?;
            self.observed_weight = add(self.observed_weight, duplicate.weight)?;
        }
        if self
            .previous_output
            .is_some_and(|previous| previous >= (edge_source, destination))
        {
            return Err(corrupt("weighted merged output is not strictly ordered"));
        }
        self.previous_output = Some((edge_source, destination));
        Ok(Some(RunRecord::weighted_edge(
            edge_source,
            destination,
            weight,
        )?))
    }
}

fn validate_plan(plan: ExternalBuildPlan) -> Result<()> {
    if plan.run_memory_bytes == 0
        || !(2..=64).contains(&plan.fan_in)
        || plan.maximum_runs == 0
        || plan.maximum_merge_passes == 0
    {
        return Err(contract("weighted merge plan is invalid"));
    }
    Ok(())
}

fn merge_depth(mut runs: u64, fan_in: u16) -> Result<u16> {
    let mut passes = 0_u16;
    while runs > 1 {
        runs = runs.div_ceil(u64::from(fan_in));
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("weighted merge depth overflow"))?;
    }
    Ok(passes)
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("weighted merge integer overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_WEIGHTED_AGGREGATION", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::Arc;

    use cognivium_common::Digest;
    use cognivium_index_api::memory::IndexMemoryEstimate;
    use cognivium_index_api::{
        ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ExternalBuildSourceShape,
        ScratchArtifact, ScratchId,
    };
    use cognivium_types::CommitSeq;

    use super::*;

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(&self.0[start..end]);
            Ok(())
        }
    }

    #[derive(Debug, Default)]
    struct MemoryWorkspace {
        next: u64,
        values: BTreeMap<ScratchId, Vec<u8>>,
    }

    impl ArtifactBuildWorkspace for MemoryWorkspace {
        fn write_scratch(
            &mut self,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ScratchArtifact> {
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes)?;
            self.next += 1;
            let id = ScratchId::from_workspace(self.next);
            self.values.insert(id, bytes.clone());
            Ok(ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
                source: Arc::new(Bytes(bytes)),
            })
        }

        fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
            let bytes = self
                .values
                .get(&id)
                .ok_or_else(|| contract("missing weighted test scratch"))?;
            Ok(ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(bytes),
                source: Arc::new(Bytes(bytes.clone())),
            })
        }

        fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
            self.values
                .remove(&id)
                .map(|_| ())
                .ok_or_else(|| contract("missing weighted test scratch"))
        }

        fn write_final(
            &mut self,
            _name: &str,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            Err(contract("final output is outside weighted merge test"))
        }
    }

    fn spec() -> RunSpec {
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(41), b"weighted-merge").unwrap()
    }

    fn plan(maximum_merge_passes: u16) -> ExternalBuildPlan {
        ExternalBuildPlan {
            memory: IndexMemoryEstimate::new(96 * 1024, 0).unwrap(),
            run_memory_bytes: 32 * 1024,
            maximum_scratch_bytes: 32 * 1024 * 1024,
            maximum_workspace_bytes: 40 * 1024 * 1024,
            maximum_scratch_entries: 64,
            maximum_final_bytes: 8 * 1024 * 1024,
            final_file_count: 6,
            fan_in: 2,
            maximum_runs: 8,
            maximum_merge_passes,
        }
        .validate(ExternalBuildSourceShape {
            snapshot: CommitSeq(41),
            maximum_records: 1,
            maximum_input_bytes: 1,
            maximum_record_bytes: 1,
            maximum_text_bytes: 0,
        })
        .unwrap()
    }

    fn write_run(
        workspace: &mut TrackedArtifactBuildWorkspace<'_>,
        edges: &[(u32, u32, u64)],
    ) -> WeightedSpillRun {
        let records = edges
            .iter()
            .map(|(source, destination, weight)| {
                RunRecord::weighted_edge(*source, *destination, *weight).unwrap()
            })
            .collect::<Vec<_>>();
        let mut emitter = RunEmitter::from_records(spec(), records).unwrap();
        let artifact = workspace.write_scratch(&mut emitter).unwrap();
        WeightedSpillRun {
            run: SpillRun {
                artifact,
                summary: emitter.summary().unwrap().clone(),
            },
            total_weight: edges.iter().map(|edge| edge.2).sum(),
        }
    }

    #[test]
    fn fixed_fan_in_merge_aggregates_duplicates_and_conserves_weight() {
        let plan = plan(8);
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        let runs = vec![
            write_run(&mut workspace, &[(0, 1, 2), (2, 0, 3)]),
            write_run(&mut workspace, &[(0, 1, 5), (1, 1, 7)]),
            write_run(&mut workspace, &[(0, 1, 11), (2, 0, 13)]),
            write_run(&mut workspace, &[(1, 1, 17), (2, 2, 19)]),
        ];
        let result = merge_weighted_runs(runs, &mut workspace, spec(), plan)
            .unwrap()
            .unwrap();
        assert_eq!(result.passes, 2);
        assert_eq!(result.run.total_weight, 77);
        assert_eq!(workspace.usage().scratch_current_entries, 1);
        let artifact = workspace.open_scratch(result.run.run.artifact.id).unwrap();
        let mut reader = RunReader::open(artifact.source, spec(), &result.run.run.summary).unwrap();
        let mut values = Vec::new();
        while let Some(record) = reader.next_record().unwrap() {
            values.push(record.decode_weighted_edge().unwrap());
        }
        assert_eq!(values, vec![(0, 1, 18), (1, 1, 24), (2, 0, 16), (2, 2, 19)]);
    }

    #[test]
    fn insufficient_passes_fail_before_workspace_mutation() {
        let plan = plan(1);
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        let runs = (0..4)
            .map(|source| write_run(&mut workspace, &[(source, source, 1)]))
            .collect::<Vec<_>>();
        let before = workspace.usage();
        assert!(merge_weighted_runs(runs, &mut workspace, spec(), plan).is_err());
        assert_eq!(workspace.usage(), before);
    }
}
