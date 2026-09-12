use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFile, ArtifactFileEmitter, ScratchArtifact, ScratchId,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct WorkspaceUsage {
    pub(crate) scratch_current_bytes: u64,
    pub(crate) scratch_peak_bytes: u64,
    pub(crate) scratch_current_entries: u32,
    pub(crate) scratch_peak_entries: u32,
    pub(crate) final_bytes: u64,
    pub(crate) final_files: u32,
}

pub(crate) struct TrackedWorkspace<'a> {
    inner: &'a mut dyn ArtifactBuildWorkspace,
    scratch: BTreeMap<ScratchId, u64>,
    usage: WorkspaceUsage,
}

impl std::fmt::Debug for TrackedWorkspace<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TrackedWorkspace")
            .field("scratch_entries", &self.scratch.len())
            .field("usage", &self.usage)
            .finish_non_exhaustive()
    }
}

impl<'a> TrackedWorkspace<'a> {
    pub(crate) fn new(inner: &'a mut dyn ArtifactBuildWorkspace) -> Self {
        Self {
            inner,
            scratch: BTreeMap::new(),
            usage: WorkspaceUsage::default(),
        }
    }

    pub(crate) fn usage(&self) -> WorkspaceUsage {
        self.usage
    }

    pub(crate) fn has_scratch(&self) -> bool {
        !self.scratch.is_empty()
    }
}

impl ArtifactBuildWorkspace for TrackedWorkspace<'_> {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let artifact = self.inner.write_scratch(emitter)?;
        if self.scratch.insert(artifact.id, artifact.bytes).is_some() {
            return Err(contract("workspace returned a duplicate scratch identity"));
        }
        self.usage.scratch_current_bytes = self
            .usage
            .scratch_current_bytes
            .checked_add(artifact.bytes)
            .ok_or_else(|| contract("scratch byte accounting overflow"))?;
        self.usage.scratch_current_entries = self
            .usage
            .scratch_current_entries
            .checked_add(1)
            .ok_or_else(|| contract("scratch entry accounting overflow"))?;
        self.usage.scratch_peak_bytes = self
            .usage
            .scratch_peak_bytes
            .max(self.usage.scratch_current_bytes);
        self.usage.scratch_peak_entries = self
            .usage
            .scratch_peak_entries
            .max(self.usage.scratch_current_entries);
        Ok(artifact)
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        if !self.scratch.contains_key(&id) {
            return Err(contract("scratch identity is not tracked by the builder"));
        }
        self.inner.open_scratch(id)
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        let bytes = *self
            .scratch
            .get(&id)
            .ok_or_else(|| contract("scratch identity is not tracked by the builder"))?;
        self.inner.remove_scratch(id)?;
        self.scratch.remove(&id);
        self.usage.scratch_current_bytes = self
            .usage
            .scratch_current_bytes
            .checked_sub(bytes)
            .ok_or_else(|| contract("scratch byte accounting underflow"))?;
        self.usage.scratch_current_entries = self
            .usage
            .scratch_current_entries
            .checked_sub(1)
            .ok_or_else(|| contract("scratch entry accounting underflow"))?;
        Ok(())
    }

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        let file = self.inner.write_final(name, emitter)?;
        self.usage.final_bytes = self
            .usage
            .final_bytes
            .checked_add(file.bytes)
            .ok_or_else(|| contract("final byte accounting overflow"))?;
        self.usage.final_files = self
            .usage
            .final_files
            .checked_add(1)
            .ok_or_else(|| contract("final file accounting overflow"))?;
        Ok(file)
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CONTRACT", message)
}
