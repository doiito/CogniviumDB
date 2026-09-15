use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{ArtifactBuildWorkspace, TrackedArtifactBuildWorkspace};

use super::chunk::SpillRun;
use super::merge::merge_run_group;
use super::run::RunSpec;

const RESULT_CHAIN_DOMAIN: &[u8] = b"cognivium.graph-analytics.result-run-chain.v1\0";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResultCompactionReceipt {
    pub(crate) initial_runs: u64,
    pub(crate) merge_operations: u64,
    pub(crate) merge_passes: u16,
    pub(crate) peak_live_runs: u32,
    pub(crate) records: u64,
    pub(crate) payload_bytes: u64,
    pub(crate) chain_digest: Digest,
}

#[derive(Debug)]
pub(crate) struct CompactedResultRun {
    pub(crate) run: Option<SpillRun>,
    pub(crate) receipt: ResultCompactionReceipt,
}

#[derive(Debug)]
pub(crate) struct ResultRunCompactor {
    spec: RunSpec,
    fan_in: u16,
    maximum_initial_runs: u64,
    maximum_levels: u16,
    levels: Vec<Vec<SpillRun>>,
    initial_runs: u64,
    merge_operations: u64,
    merge_passes: u16,
    peak_live_runs: u32,
    records: u64,
    payload_bytes: u64,
    chain: blake3::Hasher,
    finished: bool,
}

impl ResultRunCompactor {
    pub(crate) fn new(
        spec: RunSpec,
        fan_in: u16,
        maximum_initial_runs: u64,
        maximum_merge_passes: u16,
    ) -> Result<Self> {
        let spec = spec.validate()?;
        if !(2..=256).contains(&fan_in) || maximum_initial_runs == 0 {
            return Err(contract("result compactor bounds are invalid"));
        }
        let required = merge_depth(maximum_initial_runs, fan_in)?;
        if required > maximum_merge_passes {
            return Err(limit("result compactor exceeds merge-pass policy"));
        }
        let maximum_levels = required
            .checked_add(1)
            .ok_or_else(|| limit("result compactor level count overflows"))?;
        let mut levels = Vec::new();
        levels
            .try_reserve_exact(maximum_levels as usize)
            .map_err(|_| limit("result compactor level allocation failed"))?;
        levels.resize_with(maximum_levels as usize, Vec::new);
        let mut chain = blake3::Hasher::new();
        chain.update(RESULT_CHAIN_DOMAIN);
        chain.update(&spec.snapshot.0.to_le_bytes());
        chain.update(&spec.config_digest);
        chain.update(&fan_in.to_le_bytes());
        Ok(Self {
            spec,
            fan_in,
            maximum_initial_runs,
            maximum_levels,
            levels,
            initial_runs: 0,
            merge_operations: 0,
            merge_passes: 0,
            peak_live_runs: 0,
            records: 0,
            payload_bytes: 0,
            chain,
            finished: false,
        })
    }

    pub(crate) fn push(
        &mut self,
        run: SpillRun,
        workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    ) -> Result<()> {
        self.ready()?;
        self.initial_runs = self
            .initial_runs
            .checked_add(1)
            .filter(|runs| *runs <= self.maximum_initial_runs)
            .ok_or_else(|| limit("result compactor initial run bound exceeded"))?;
        self.records = add(self.records, run.summary.records)?;
        self.payload_bytes = add(self.payload_bytes, run.summary.payload_bytes)?;
        update_chain(&mut self.chain, 0, &run);
        self.push_level(0, run, workspace)
    }

    pub(crate) fn finish(
        mut self,
        workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    ) -> Result<CompactedResultRun> {
        self.ready()?;
        let mut carry = None;
        for level in 0..usize::from(self.maximum_levels) {
            let mut group = std::mem::take(&mut self.levels[level]);
            if let Some(run) = carry.take() {
                group.push(run);
            }
            carry = match group.len() {
                0 => None,
                1 => group.pop(),
                _ => Some(self.merge(level, group, workspace)?),
            };
        }
        if self.levels.iter().any(|level| !level.is_empty()) {
            return Err(contract("result compactor retained a level after finish"));
        }
        if let Some(run) = &carry
            && (run.summary.records != self.records
                || run.summary.payload_bytes != self.payload_bytes)
        {
            return Err(corrupt("compacted result run does not conserve totals"));
        }
        if carry.is_none() && (self.records != 0 || self.payload_bytes != 0) {
            return Err(corrupt("result compactor lost a non-empty run chain"));
        }
        self.finished = true;
        let chain_digest = Digest::from_blake3_bytes(*self.chain.finalize().as_bytes());
        Ok(CompactedResultRun {
            run: carry,
            receipt: ResultCompactionReceipt {
                initial_runs: self.initial_runs,
                merge_operations: self.merge_operations,
                merge_passes: self.merge_passes,
                peak_live_runs: self.peak_live_runs,
                records: self.records,
                payload_bytes: self.payload_bytes,
                chain_digest,
            },
        })
    }

    fn push_level(
        &mut self,
        level: usize,
        run: SpillRun,
        workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    ) -> Result<()> {
        let should_merge = {
            let slots = self
                .levels
                .get_mut(level)
                .ok_or_else(|| limit("result compactor exceeded its level plan"))?;
            slots
                .try_reserve_exact(1)
                .map_err(|_| limit("result compactor run directory allocation failed"))?;
            slots.push(run);
            slots.len() == usize::from(self.fan_in)
        };
        self.observe_live()?;
        if !should_merge {
            return Ok(());
        }
        let group = std::mem::take(&mut self.levels[level]);
        let merged = self.merge(level, group, workspace)?;
        self.push_level(level + 1, merged, workspace)
    }

    fn merge(
        &mut self,
        level: usize,
        group: Vec<SpillRun>,
        workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    ) -> Result<SpillRun> {
        if group.len() < 2 || group.len() > usize::from(self.fan_in) {
            return Err(contract("result compactor merge group is outside fan-in"));
        }
        let expected_records = group
            .iter()
            .try_fold(0_u64, |total, run| add(total, run.summary.records))?;
        let expected_payload = group
            .iter()
            .try_fold(0_u64, |total, run| add(total, run.summary.payload_bytes))?;
        let output = merge_run_group(&group, workspace, self.spec)?;
        if output.summary.records != expected_records
            || output.summary.payload_bytes != expected_payload
        {
            return Err(corrupt("result compaction merge does not conserve totals"));
        }
        update_chain(
            &mut self.chain,
            u16::try_from(level + 1).map_err(|_| limit("result merge level exceeds u16"))?,
            &output,
        );
        self.merge_operations = self
            .merge_operations
            .checked_add(1)
            .ok_or_else(|| limit("result merge operation count overflows"))?;
        self.merge_passes = self
            .merge_passes
            .max(u16::try_from(level + 1).map_err(|_| limit("result merge pass exceeds u16"))?);
        for input in group {
            workspace.remove_scratch(input.artifact.id)?;
        }
        Ok(output)
    }

    fn observe_live(&mut self) -> Result<()> {
        let live = self.levels.iter().try_fold(0_u32, |total, level| {
            total
                .checked_add(
                    u32::try_from(level.len())
                        .map_err(|_| limit("result live run count exceeds u32"))?,
                )
                .ok_or_else(|| limit("result live run count overflows"))
        })?;
        self.peak_live_runs = self.peak_live_runs.max(live);
        Ok(())
    }

    fn ready(&self) -> Result<()> {
        if self.finished {
            Err(contract("result compactor is already finished"))
        } else {
            Ok(())
        }
    }
}

fn merge_depth(mut runs: u64, fan_in: u16) -> Result<u16> {
    let mut depth = 0_u16;
    while runs > 1 {
        runs = runs.div_ceil(u64::from(fan_in));
        depth = depth
            .checked_add(1)
            .ok_or_else(|| limit("result compactor merge depth overflows"))?;
    }
    Ok(depth)
}

fn update_chain(chain: &mut blake3::Hasher, level: u16, run: &SpillRun) {
    chain.update(&level.to_le_bytes());
    chain.update(&run.artifact.bytes.to_le_bytes());
    update_text(chain, &run.artifact.digest.algorithm);
    update_text(chain, &run.artifact.digest.value);
    chain.update(&run.summary.records.to_le_bytes());
    chain.update(&run.summary.payload_bytes.to_le_bytes());
    chain.update(&run.summary.payload_digest);
}

fn update_text(chain: &mut blake3::Hasher, value: &str) {
    chain.update(&(value.len() as u64).to_le_bytes());
    chain.update(value.as_bytes());
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("result compaction total overflows"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_RESULT_COMPACTION_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_RESULT_COMPACTION_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::Arc;

    use cognivium_index_api::{
        ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ArtifactWorkspacePlan,
        ScratchArtifact, ScratchId,
    };
    use cognivium_types::CommitSeq;

    use super::*;
    use crate::external::record::{ResultTenantSpan, RunRecord};
    use crate::external::run::{RunEmitter, RunReader};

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
        scratch: BTreeMap<ScratchId, Vec<u8>>,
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
            self.scratch.insert(id, bytes.clone());
            Ok(ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
                source: Arc::new(Bytes(bytes)),
            })
        }

        fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
            let bytes = self
                .scratch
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
            self.scratch
                .remove(&id)
                .map(|_| ())
                .ok_or_else(|| contract("missing test scratch"))
        }

        fn write_final(
            &mut self,
            _name: &str,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            Err(contract("final output is outside compactor test"))
        }
    }

    fn spec() -> RunSpec {
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(9), b"config").unwrap()
    }

    fn plan() -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 64 * 1024 * 1024,
            maximum_workspace_bytes: 80 * 1024 * 1024,
            maximum_scratch_entries: 32,
            maximum_final_bytes: 16 * 1024 * 1024,
            final_file_count: 6,
        }
    }

    fn run(workspace: &mut TrackedArtifactBuildWorkspace<'_>, ordinal: u32) -> SpillRun {
        let record = RunRecord::score_result(
            "score",
            "tenant",
            ordinal,
            f64::from(ordinal),
            ResultTenantSpan::new(0, 19).unwrap(),
        )
        .unwrap();
        let mut emitter = RunEmitter::from_records(spec(), vec![record]).unwrap();
        let artifact = workspace.write_scratch(&mut emitter).unwrap();
        SpillRun {
            artifact,
            summary: emitter.summary().unwrap().clone(),
        }
    }

    #[test]
    fn fan_in_boundaries_compact_online_and_conserve_every_record() {
        for count in [2_u32, 3, 4, 10] {
            let mut inner = MemoryWorkspace::default();
            let mut workspace = TrackedArtifactBuildWorkspace::new(&mut inner, plan()).unwrap();
            let mut compactor = ResultRunCompactor::new(spec(), 3, 20, 4).unwrap();
            for ordinal in 0..count {
                let next = run(&mut workspace, ordinal);
                compactor.push(next, &mut workspace).unwrap();
            }
            let output = compactor.finish(&mut workspace).unwrap();
            let final_run = output.run.unwrap();
            assert_eq!(output.receipt.initial_runs, u64::from(count));
            assert_eq!(output.receipt.records, u64::from(count));
            assert!(output.receipt.peak_live_runs <= 3 * 4);
            let artifact = workspace.open_scratch(final_run.artifact.id).unwrap();
            let mut reader = RunReader::open(artifact.source, spec(), &final_run.summary).unwrap();
            let mut seen = Vec::new();
            while let Some(record) = reader.next_record().unwrap() {
                let key = record.key_fields().unwrap();
                seen.push(u32::from_be_bytes(key[3].try_into().unwrap()));
            }
            assert_eq!(seen, (0..count).collect::<Vec<_>>());
            assert_eq!(workspace.usage().scratch_current_entries, 1);
        }
    }

    #[test]
    fn duplicate_result_identity_fails_without_deleting_inputs() {
        let mut inner = MemoryWorkspace::default();
        let mut workspace = TrackedArtifactBuildWorkspace::new(&mut inner, plan()).unwrap();
        let mut compactor = ResultRunCompactor::new(spec(), 2, 4, 2).unwrap();
        compactor
            .push(run(&mut workspace, 0), &mut workspace)
            .unwrap();
        let duplicate = run(&mut workspace, 0);
        assert!(compactor.push(duplicate, &mut workspace).is_err());
        assert_eq!(workspace.usage().scratch_current_entries, 2);
    }
}
