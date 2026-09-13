use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFile, ArtifactFileEmitter, ScratchArtifact, ScratchId,
};

use super::RetentionGenerationBuildPlan;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetentionWorkspaceUsage {
    pub workspace_peak_bytes: u64,
    pub final_bytes: u64,
    pub final_write_calls: u64,
    pub scratch_peak_bytes: u64,
    pub scratch_written_bytes: u64,
    pub scratch_write_calls: u64,
    pub scratch_open_calls: u64,
    pub scratch_remove_calls: u64,
}

pub(super) struct TrackedRetentionWorkspace<'a> {
    inner: &'a mut dyn ArtifactBuildWorkspace,
    plan: RetentionGenerationBuildPlan,
    usage: RetentionWorkspaceUsage,
    final_mask: u8,
    scratch: Option<(ScratchId, u64)>,
    scratch_open_calls: Cell<u64>,
}

impl<'a> TrackedRetentionWorkspace<'a> {
    pub(super) fn new(
        inner: &'a mut dyn ArtifactBuildWorkspace,
        plan: RetentionGenerationBuildPlan,
    ) -> Self {
        Self {
            inner,
            plan,
            usage: RetentionWorkspaceUsage::default(),
            final_mask: 0,
            scratch: None,
            scratch_open_calls: Cell::new(0),
        }
    }

    pub(super) fn finish(mut self) -> Result<RetentionWorkspaceUsage> {
        self.usage.scratch_open_calls = self.scratch_open_calls.get();
        if self.scratch.is_some()
            || self.final_mask != u8::MAX
            || self.usage.final_write_calls != u64::from(self.plan.final_file_count)
            || self.usage.scratch_write_calls != 4
            || self.usage.scratch_open_calls != 4
            || self.usage.scratch_remove_calls != 4
            || self.usage.final_bytes > self.plan.maximum_final_bytes
            || self.usage.scratch_peak_bytes > self.plan.maximum_scratch_bytes
            || self.usage.workspace_peak_bytes > self.plan.maximum_workspace_bytes
        {
            return Err(contract(
                "retention generation workspace lifecycle is incomplete",
            ));
        }
        Ok(self.usage)
    }

    fn observe_peak(&mut self) -> Result<()> {
        let scratch = self.scratch.map_or(0, |(_, bytes)| bytes);
        let current = self
            .usage
            .final_bytes
            .checked_add(scratch)
            .ok_or_else(|| limit("retention workspace actual byte count overflow"))?;
        self.usage.workspace_peak_bytes = self.usage.workspace_peak_bytes.max(current);
        if self.usage.workspace_peak_bytes > self.plan.maximum_workspace_bytes {
            return Err(limit(
                "retention workspace exceeded its frozen capacity plan",
            ));
        }
        Ok(())
    }
}

impl ArtifactBuildWorkspace for TrackedRetentionWorkspace<'_> {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        if self.scratch.is_some() {
            return Err(contract(
                "retention generation permits only one live scratch artifact",
            ));
        }
        let artifact = self.inner.write_scratch(emitter)?;
        self.scratch = Some((artifact.id, artifact.bytes));
        self.usage.scratch_write_calls = checked_increment(
            self.usage.scratch_write_calls,
            "retention scratch write count overflow",
        )?;
        self.usage.scratch_written_bytes = self
            .usage
            .scratch_written_bytes
            .checked_add(artifact.bytes)
            .ok_or_else(|| limit("retention scratch written bytes overflow"))?;
        self.usage.scratch_peak_bytes = self.usage.scratch_peak_bytes.max(artifact.bytes);
        let validation = if artifact.bytes > self.plan.maximum_scratch_bytes {
            Err(limit(
                "retention scratch exceeded the generation capacity plan",
            ))
        } else {
            self.observe_peak()
        };
        if let Err(primary) = validation {
            let cleanup = self.inner.remove_scratch(artifact.id);
            if cleanup.is_ok() {
                self.scratch = None;
                self.usage.scratch_remove_calls = checked_increment(
                    self.usage.scratch_remove_calls,
                    "retention scratch remove count overflow",
                )?;
            }
            return combine_cleanup(primary, cleanup);
        }
        Ok(artifact)
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        if self.scratch.map(|(owned, _)| owned) != Some(id) {
            return Err(contract("retention scratch reopen is not owned"));
        }
        let artifact = self.inner.open_scratch(id)?;
        self.scratch_open_calls
            .set(self.scratch_open_calls.get().saturating_add(1));
        Ok(artifact)
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        if self.scratch.map(|(owned, _)| owned) != Some(id) {
            return Err(contract("retention scratch removal is not owned"));
        }
        self.inner.remove_scratch(id)?;
        self.scratch = None;
        self.usage.scratch_remove_calls = checked_increment(
            self.usage.scratch_remove_calls,
            "retention scratch remove count overflow",
        )?;
        Ok(())
    }

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        let bit = final_name_bit(name)
            .ok_or_else(|| contract("retention final artifact name is not canonical"))?;
        if self.final_mask & bit != 0 {
            return Err(contract("retention final artifact name is duplicated"));
        }
        let file = self.inner.write_final(name, emitter)?;
        self.final_mask |= bit;
        self.usage.final_write_calls = checked_increment(
            self.usage.final_write_calls,
            "retention final write count overflow",
        )?;
        self.usage.final_bytes = self
            .usage
            .final_bytes
            .checked_add(file.bytes)
            .ok_or_else(|| limit("retention final byte count overflow"))?;
        if self.usage.final_bytes > self.plan.maximum_final_bytes {
            return Err(limit(
                "retention finals exceeded the generation capacity plan",
            ));
        }
        self.observe_peak()?;
        Ok(file)
    }
}

fn final_name_bit(name: &str) -> Option<u8> {
    Some(match name {
        "schedule.data" => 1 << 0,
        "schedule.tree" => 1 << 1,
        "chunk.data" => 1 << 2,
        "chunk.tree" => 1 << 3,
        "evidence.data" => 1 << 4,
        "evidence.tree" => 1 << 5,
        "claim.data" => 1 << 6,
        "claim.tree" => 1 << 7,
        _ => return None,
    })
}

fn checked_increment(value: u64, message: &'static str) -> Result<u64> {
    value.checked_add(1).ok_or_else(|| limit(message))
}

fn combine_cleanup(primary: StableError, cleanup: Result<()>) -> Result<ScratchArtifact> {
    match cleanup {
        Ok(()) => Err(primary),
        Err(cleanup) => Err(StableError::new(
            "PAGED_RETENTION_WORKSPACE_CLEANUP",
            format!(
                "{}: {}; scratch cleanup also failed ({}): {}",
                primary.code, primary.message, cleanup.code, cleanup.message
            ),
        )),
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_WORKSPACE_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_WORKSPACE_LIMIT", message)
}
use std::cell::Cell;
