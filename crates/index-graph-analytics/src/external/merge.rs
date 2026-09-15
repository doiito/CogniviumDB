use std::cmp::Reverse;
use std::collections::BinaryHeap;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, TrackedArtifactBuildWorkspace,
};

use super::chunk::SpillRun;
use super::record::{RecordKind, RunRecord};
use super::run::{RunEmitter, RunReader, RunRecordSource, RunSpec};

const RUN_CHAIN_DOMAIN: &[u8] = b"cognivium.graph-analytics.external-run-chain.v2\0";

#[derive(Debug)]
pub(crate) struct MergeResult {
    pub(crate) run: SpillRun,
    pub(crate) passes: u16,
    pub(crate) chain_digest: Digest,
}

pub(crate) fn merge_runs(
    mut runs: Vec<SpillRun>,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
) -> Result<Option<MergeResult>> {
    if runs.is_empty() {
        return Ok(None);
    }
    if runs.len() > plan.maximum_runs as usize {
        return Err(limit("graph initial runs exceed frozen plan"));
    }
    let required = merge_depth(runs.len() as u64, plan.fan_in)?;
    if required > plan.maximum_merge_passes {
        return Err(limit("graph merge rounds exceed frozen plan"));
    }
    let mut chain = blake3::Hasher::new();
    chain.update(RUN_CHAIN_DOMAIN);
    chain.update(&spec.snapshot.0.to_le_bytes());
    chain.update(&spec.config_digest);
    for run in &runs {
        update_run_chain(&mut chain, run);
    }

    let mut passes = 0_u16;
    while runs.len() > 1 {
        passes = passes
            .checked_add(1)
            .filter(|passes| *passes <= plan.maximum_merge_passes)
            .ok_or_else(|| limit("graph merge pass count overflow"))?;
        let mut next = Vec::new();
        next.try_reserve(runs.len().div_ceil(plan.fan_in as usize))
            .map_err(|_| limit("graph merge metadata allocation failed"))?;
        for group in runs.chunks(plan.fan_in as usize) {
            if group.len() == 1 {
                next.push(group[0].clone());
            } else {
                let output = merge_run_group(group, workspace, spec)?;
                update_run_chain(&mut chain, &output);
                for input in group {
                    workspace.remove_scratch(input.artifact.id)?;
                }
                next.push(output);
            }
        }
        runs = next;
    }
    let run = runs
        .pop()
        .ok_or_else(|| contract("graph merge lost its final run"))?;
    Ok(Some(MergeResult {
        run,
        passes,
        chain_digest: Digest::from_blake3_bytes(*chain.finalize().as_bytes()),
    }))
}

pub(crate) fn merge_run_group(
    group: &[SpillRun],
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
) -> Result<SpillRun> {
    let maximum_records = group
        .iter()
        .try_fold(0_u64, |total, run| add(total, run.summary.records))?;
    let maximum_payload_bytes = group
        .iter()
        .try_fold(0_u64, |total, run| add(total, run.summary.payload_bytes))?;
    let source = MergeSource::open(group, workspace, spec)?;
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
        .ok_or_else(|| contract("graph merge emitter returned no summary"))?;
    if artifact.bytes != summary.file_bytes {
        return Err(contract(
            "graph merged run bytes differ from workspace receipt",
        ));
    }
    Ok(SpillRun { artifact, summary })
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct HeapEntry {
    record: RunRecord,
    source: usize,
}

#[derive(Debug)]
struct MergeSource {
    readers: Vec<RunReader>,
    heap: BinaryHeap<Reverse<HeapEntry>>,
    previous: Option<RunRecord>,
}

impl MergeSource {
    fn open(
        runs: &[SpillRun],
        workspace: &TrackedArtifactBuildWorkspace<'_>,
        spec: RunSpec,
    ) -> Result<Self> {
        let mut readers = Vec::new();
        readers
            .try_reserve_exact(runs.len())
            .map_err(|_| limit("graph merge reader allocation failed"))?;
        for run in runs {
            let artifact = workspace.open_scratch(run.artifact.id)?;
            if artifact.digest != run.artifact.digest || artifact.bytes != run.artifact.bytes {
                return Err(corrupt("graph scratch identity changed before merge"));
            }
            readers.push(RunReader::open(artifact.source, spec, &run.summary)?);
        }
        let mut output = Self {
            readers,
            heap: BinaryHeap::new(),
            previous: None,
        };
        output
            .heap
            .try_reserve(runs.len())
            .map_err(|_| limit("graph merge heap allocation failed"))?;
        for source in 0..output.readers.len() {
            output.advance(source)?;
        }
        Ok(output)
    }

    fn advance(&mut self, source: usize) -> Result<()> {
        if let Some(record) = self.readers[source].next_record()? {
            self.heap.push(Reverse(HeapEntry { record, source }));
        }
        Ok(())
    }
}

impl RunRecordSource for MergeSource {
    fn next_record(&mut self) -> Result<Option<RunRecord>> {
        loop {
            let Some(Reverse(entry)) = self.heap.pop() else {
                return Ok(None);
            };
            self.advance(entry.source)?;
            if let Some(previous) = &self.previous
                && previous.same_identity(&entry.record)
            {
                if previous.kind() == RecordKind::Endpoint && previous == &entry.record {
                    continue;
                }
                return Err(corrupt(
                    "graph merge found duplicate or conflicting claim identity",
                ));
            }
            self.previous = Some(entry.record.clone());
            return Ok(Some(entry.record));
        }
    }
}

fn merge_depth(mut runs: u64, fan_in: u16) -> Result<u16> {
    let mut passes = 0_u16;
    while runs > 1 {
        runs = runs.div_ceil(u64::from(fan_in));
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("graph merge depth overflow"))?;
    }
    Ok(passes)
}

fn update_run_chain(hasher: &mut blake3::Hasher, run: &SpillRun) {
    update_text(hasher, &run.artifact.digest.algorithm);
    update_text(hasher, &run.artifact.digest.value);
    hasher.update(&run.artifact.bytes.to_le_bytes());
    hasher.update(&run.summary.records.to_le_bytes());
    hasher.update(&run.summary.pages.to_le_bytes());
    hasher.update(&run.summary.payload_digest);
}

fn update_text(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value.as_bytes());
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("graph merge byte count overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::Arc;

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
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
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
                .ok_or_else(|| contract("missing test scratch"))?;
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
                .ok_or_else(|| contract("missing test scratch"))
        }

        fn write_final(
            &mut self,
            _name: &str,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            Err(contract("final output is outside merge test"))
        }
    }

    fn spec() -> RunSpec {
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(9), b"config").unwrap()
    }

    fn plan(maximum_runs: u32, maximum_merge_passes: u16) -> ExternalBuildPlan {
        ExternalBuildPlan {
            memory: IndexMemoryEstimate::new(96 * 1024, 0).unwrap(),
            run_memory_bytes: 32 * 1024,
            maximum_scratch_bytes: 32 * 1024 * 1024,
            maximum_workspace_bytes: 40 * 1024 * 1024,
            maximum_scratch_entries: 64,
            maximum_final_bytes: 8 * 1024 * 1024,
            final_file_count: 6,
            fan_in: 2,
            maximum_runs,
            maximum_merge_passes,
        }
        .validate(ExternalBuildSourceShape {
            snapshot: CommitSeq(9),
            maximum_records: 1,
            maximum_input_bytes: 1,
            maximum_record_bytes: 1,
            maximum_text_bytes: 0,
        })
        .unwrap()
    }

    fn write_run(
        workspace: &mut TrackedArtifactBuildWorkspace<'_>,
        mut records: Vec<RunRecord>,
    ) -> SpillRun {
        records.sort_unstable();
        let mut emitter = RunEmitter::from_records(spec(), records).unwrap();
        let artifact = workspace.write_scratch(&mut emitter).unwrap();
        SpillRun {
            artifact,
            summary: emitter.summary().unwrap().clone(),
        }
    }

    #[test]
    fn multiround_merge_is_sorted_deduplicates_endpoints_and_cleans_inputs() {
        let plan = plan(8, 8);
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        let mut runs = Vec::new();
        for index in 0..5 {
            runs.push(write_run(
                &mut workspace,
                vec![
                    RunRecord::endpoint("tenant", "shared").unwrap(),
                    RunRecord::endpoint("tenant", &format!("v-{index}")).unwrap(),
                ],
            ));
        }
        let merged = merge_runs(runs, &mut workspace, spec(), plan)
            .unwrap()
            .unwrap();
        assert_eq!(merged.passes, 3);
        assert_ne!(merged.chain_digest, Digest::blake3(b""));
        assert_eq!(workspace.usage().scratch_current_entries, 1);
        let artifact = workspace.open_scratch(merged.run.artifact.id).unwrap();
        let mut reader = RunReader::open(artifact.source, spec(), &merged.run.summary).unwrap();
        let mut values = Vec::new();
        while let Some(record) = reader.next_record().unwrap() {
            values.push(record);
        }
        assert_eq!(values.len(), 6);
        assert!(values.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn duplicate_claim_across_runs_fails_closed() {
        let plan = plan(2, 8);
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        let edge =
            RunRecord::edge(RecordKind::EdgeBySource, "tenant", "a", "b", "claim", "rel").unwrap();
        let runs = vec![
            write_run(&mut workspace, vec![edge.clone()]),
            write_run(&mut workspace, vec![edge]),
        ];
        let error = merge_runs(runs, &mut workspace, spec(), plan).unwrap_err();
        assert_eq!(error.code, "GRAPH_ANALYTICS_EXTERNAL_CORRUPT");
    }

    #[test]
    fn pass_limit_rejects_before_writing_output() {
        let plan = plan(5, 1);
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, plan.workspace_plan()).unwrap();
        let runs = (0..5)
            .map(|index| {
                write_run(
                    &mut workspace,
                    vec![RunRecord::endpoint("tenant", &format!("v-{index}")).unwrap()],
                )
            })
            .collect::<Vec<_>>();
        let before = workspace.usage();
        assert!(merge_runs(runs, &mut workspace, spec(), plan).is_err());
        assert_eq!(workspace.usage(), before);
    }
}
