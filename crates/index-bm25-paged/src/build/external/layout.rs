use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactBuildWorkspace, ExternalBuildPlan};

use super::chunk::SpillRun;
use super::record::RunRecord;
use super::run::{RunEmitter, RunSpec};
use super::workspace::TrackedWorkspace;
use crate::format::DirectoryEntry;

const DIRECTORY_RECORD_OWNER_BYTES: u64 = 160;
const SORT_POINTER_BYTES: u64 = 8;

#[derive(Debug)]
pub(crate) struct DirectorySpiller<'a, 'b> {
    workspace: &'a mut TrackedWorkspace<'b>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    chunk: Vec<RunRecord>,
    chunk_bytes: u64,
    runs: Vec<SpillRun>,
    entries: u64,
    payload_bytes: u64,
}

impl<'a, 'b> DirectorySpiller<'a, 'b> {
    pub(crate) fn new(
        workspace: &'a mut TrackedWorkspace<'b>,
        spec: RunSpec,
        plan: ExternalBuildPlan,
    ) -> Self {
        Self {
            workspace,
            spec,
            plan,
            chunk: Vec::new(),
            chunk_bytes: 0,
            runs: Vec::new(),
            entries: 0,
            payload_bytes: 0,
        }
    }

    pub(crate) fn push(&mut self, entry: DirectoryEntry) -> Result<()> {
        let record = RunRecord::directory(entry);
        let encoded_bytes = record.encoded_bytes()? as u64;
        let charge = encoded_bytes
            .checked_mul(2)
            .and_then(|value| value.checked_add(DIRECTORY_RECORD_OWNER_BYTES))
            .and_then(|value| value.checked_add(SORT_POINTER_BYTES))
            .ok_or_else(|| limit("directory layout memory charge overflow"))?;
        if charge > self.plan.run_memory_bytes {
            return Err(limit("one directory entry exceeds the run memory pool"));
        }
        if !self.chunk.is_empty()
            && self
                .chunk_bytes
                .checked_add(charge)
                .is_none_or(|value| value > self.plan.run_memory_bytes)
        {
            self.flush()?;
        }
        self.chunk_bytes = self
            .chunk_bytes
            .checked_add(charge)
            .ok_or_else(|| limit("directory layout chunk charge overflow"))?;
        self.entries = self
            .entries
            .checked_add(1)
            .ok_or_else(|| limit("directory layout entry count overflow"))?;
        self.payload_bytes = self
            .payload_bytes
            .checked_add(encoded_bytes)
            .ok_or_else(|| limit("directory layout payload byte count overflow"))?;
        self.chunk.push(record);
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<(Vec<SpillRun>, u64, u64)> {
        if !self.chunk.is_empty() {
            self.flush()?;
        }
        Ok((self.runs, self.entries, self.payload_bytes))
    }

    fn flush(&mut self) -> Result<()> {
        if self.runs.len() >= self.plan.maximum_runs as usize {
            return Err(limit("directory layout exceeds its initial run count"));
        }
        self.chunk
            .sort_unstable_by(|left, right| left.key.cmp(&right.key));
        if self.chunk.windows(2).any(|pair| pair[0].key >= pair[1].key) {
            return Err(corrupt("directory layout contains a duplicate key"));
        }
        let records = std::mem::take(&mut self.chunk);
        let mut emitter = RunEmitter::from_records(self.spec, records)?;
        let artifact = self.workspace.write_scratch(&mut emitter)?;
        let summary = emitter
            .summary()
            .cloned()
            .ok_or_else(|| corrupt("directory layout emitter returned no summary"))?;
        if artifact.bytes != summary.file_bytes {
            return Err(corrupt("directory layout bytes disagree with workspace"));
        }
        self.runs.push(SpillRun { artifact, summary });
        self.chunk_bytes = 0;
        Ok(())
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}
