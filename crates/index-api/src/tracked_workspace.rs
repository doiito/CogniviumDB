use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};

use crate::{
    ArtifactBuildWorkspace, ArtifactFile, ArtifactFileEmitter, ArtifactRangeFile,
    ArtifactSeekableFileEmitter, ArtifactWorkspacePlan, ScratchArtifact, ScratchId,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArtifactWorkspaceUsage {
    pub scratch_current_bytes: u64,
    pub scratch_peak_bytes: u64,
    pub scratch_current_entries: u32,
    pub scratch_peak_entries: u32,
    pub final_bytes: u64,
    pub final_files: u32,
}

/// Plan-enforcing facade over a store-owned build workspace. Namespace and
/// durability remain owned by the artifact store; providers share identical
/// scratch/final identity and resource accounting semantics.
pub struct TrackedArtifactBuildWorkspace<'a> {
    inner: &'a mut dyn ArtifactBuildWorkspace,
    plan: ArtifactWorkspacePlan,
    scratch: BTreeMap<ScratchId, u64>,
    finals: BTreeMap<String, ArtifactFile>,
    usage: ArtifactWorkspaceUsage,
}

impl std::fmt::Debug for TrackedArtifactBuildWorkspace<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TrackedArtifactBuildWorkspace")
            .field("scratch_entries", &self.scratch.len())
            .field("final_entries", &self.finals.len())
            .field("usage", &self.usage)
            .finish_non_exhaustive()
    }
}

impl<'a> TrackedArtifactBuildWorkspace<'a> {
    pub fn new(
        inner: &'a mut dyn ArtifactBuildWorkspace,
        plan: ArtifactWorkspacePlan,
    ) -> Result<Self> {
        Ok(Self {
            inner,
            plan: plan.validate()?,
            scratch: BTreeMap::new(),
            finals: BTreeMap::new(),
            usage: ArtifactWorkspaceUsage::default(),
        })
    }

    pub fn usage(&self) -> ArtifactWorkspaceUsage {
        self.usage
    }

    pub fn has_scratch(&self) -> bool {
        !self.scratch.is_empty()
    }

    pub fn final_file(&self, name: &str) -> Option<&ArtifactFile> {
        self.finals.get(name)
    }

    fn validate_coexistence(&self) -> Result<()> {
        let current = add(
            self.usage.scratch_current_bytes,
            self.usage.final_bytes,
            "workspace coexistence byte count overflow",
        )?;
        if current > self.plan.maximum_workspace_bytes {
            return Err(limit(
                "workspace lifetime exceeds its frozen coexistence plan",
            ));
        }
        Ok(())
    }
}

impl ArtifactBuildWorkspace for TrackedArtifactBuildWorkspace<'_> {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let projected_bytes = add(
            self.usage.scratch_current_bytes,
            emitter.maximum_bytes(),
            "scratch admission byte count overflow",
        )?;
        let projected_entries = self
            .usage
            .scratch_current_entries
            .checked_add(1)
            .ok_or_else(|| limit("scratch admission entry count overflow"))?;
        if projected_bytes > self.plan.maximum_scratch_bytes
            || projected_entries > self.plan.maximum_scratch_entries
            || add(
                projected_bytes,
                self.usage.final_bytes,
                "scratch/final admission byte count overflow",
            )? > self.plan.maximum_workspace_bytes
        {
            return Err(limit("scratch emitter exceeds the frozen workspace plan"));
        }
        let artifact = self.inner.write_scratch(emitter)?;
        if artifact.bytes > emitter.maximum_bytes() {
            return Err(contract("workspace scratch emitter exceeded its maximum"));
        }
        if self.scratch.insert(artifact.id, artifact.bytes).is_some() {
            return Err(contract("workspace returned a duplicate scratch identity"));
        }
        self.usage.scratch_current_bytes = add(
            self.usage.scratch_current_bytes,
            artifact.bytes,
            "scratch byte accounting overflow",
        )?;
        self.usage.scratch_current_entries = projected_entries;
        self.usage.scratch_peak_bytes = self
            .usage
            .scratch_peak_bytes
            .max(self.usage.scratch_current_bytes);
        self.usage.scratch_peak_entries = self
            .usage
            .scratch_peak_entries
            .max(self.usage.scratch_current_entries);
        self.validate_coexistence()?;
        Ok(artifact)
    }

    fn write_seekable_scratch(
        &mut self,
        emitter: &mut dyn ArtifactSeekableFileEmitter,
    ) -> Result<ScratchArtifact> {
        let projected_bytes = add(
            self.usage.scratch_current_bytes,
            emitter.maximum_bytes(),
            "seekable scratch admission byte count overflow",
        )?;
        let projected_entries = self
            .usage
            .scratch_current_entries
            .checked_add(1)
            .ok_or_else(|| limit("seekable scratch admission entry count overflow"))?;
        if projected_bytes > self.plan.maximum_scratch_bytes
            || projected_entries > self.plan.maximum_scratch_entries
            || add(
                projected_bytes,
                self.usage.final_bytes,
                "seekable scratch/final admission byte count overflow",
            )? > self.plan.maximum_workspace_bytes
        {
            return Err(limit(
                "seekable scratch emitter exceeds the frozen workspace plan",
            ));
        }
        let artifact = self.inner.write_seekable_scratch(emitter)?;
        if artifact.bytes > emitter.maximum_bytes() {
            return Err(contract(
                "workspace seekable scratch emitter exceeded its maximum",
            ));
        }
        if self.scratch.insert(artifact.id, artifact.bytes).is_some() {
            return Err(contract("workspace returned a duplicate scratch identity"));
        }
        self.usage.scratch_current_bytes = add(
            self.usage.scratch_current_bytes,
            artifact.bytes,
            "seekable scratch byte accounting overflow",
        )?;
        self.usage.scratch_current_entries = projected_entries;
        self.usage.scratch_peak_bytes = self
            .usage
            .scratch_peak_bytes
            .max(self.usage.scratch_current_bytes);
        self.usage.scratch_peak_entries = self
            .usage
            .scratch_peak_entries
            .max(self.usage.scratch_current_entries);
        self.validate_coexistence()?;
        Ok(artifact)
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        let expected = self
            .scratch
            .get(&id)
            .ok_or_else(|| contract("scratch identity is not tracked by the builder"))?;
        let artifact = self.inner.open_scratch(id)?;
        if expected != &artifact.bytes {
            return Err(contract("scratch artifact byte count changed after write"));
        }
        Ok(artifact)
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
        if name.is_empty() || self.finals.contains_key(name) {
            return Err(contract("final artifact name is empty or duplicated"));
        }
        let projected_bytes = add(
            self.usage.final_bytes,
            emitter.maximum_bytes(),
            "final admission byte count overflow",
        )?;
        let projected_files = self
            .usage
            .final_files
            .checked_add(1)
            .ok_or_else(|| limit("final admission file count overflow"))?;
        if projected_bytes > self.plan.maximum_final_bytes
            || projected_files > self.plan.final_file_count
            || add(
                self.usage.scratch_current_bytes,
                projected_bytes,
                "final/scratch admission byte count overflow",
            )? > self.plan.maximum_workspace_bytes
        {
            return Err(limit("final emitter exceeds the frozen workspace plan"));
        }
        let file = self.inner.write_final(name, emitter)?;
        if file.bytes > emitter.maximum_bytes() {
            return Err(contract("workspace final emitter exceeded its maximum"));
        }
        self.usage.final_bytes = add(
            self.usage.final_bytes,
            file.bytes,
            "final byte accounting overflow",
        )?;
        self.usage.final_files = projected_files;
        self.finals.insert(name.to_owned(), file.clone());
        self.validate_coexistence()?;
        Ok(file)
    }

    fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
        let expected = self
            .finals
            .get(name)
            .ok_or_else(|| contract("final artifact is not tracked by the builder"))?;
        let file = self.inner.open_final(name)?;
        if &file.metadata != expected || file.source.len() != expected.bytes {
            return Err(contract("final artifact changed after verified write"));
        }
        Ok(file)
    }
}

fn add(left: u64, right: u64, message: &'static str) -> Result<u64> {
    left.checked_add(right).ok_or_else(|| limit(message))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_EXTERNAL_WORKSPACE_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_EXTERNAL_WORKSPACE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::{self, SeekFrom, Write};
    use std::sync::Arc;

    use cognivium_common::Digest;

    use super::*;

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl crate::ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    #[derive(Debug)]
    struct Emitter(Vec<u8>, u64);

    #[derive(Debug)]
    struct SeekEmitter(u64);

    impl crate::ArtifactSeekableFileEmitter for SeekEmitter {
        fn maximum_bytes(&self) -> u64 {
            self.0
        }

        fn emit(&mut self, output: &mut dyn crate::ArtifactReadWriteSeek) -> Result<()> {
            output
                .write_all(b"old")
                .and_then(|()| output.seek(SeekFrom::Start(0)).map(|_| ()))
                .and_then(|()| output.write_all(b"new"))
                .map_err(|error| contract(error.to_string()))
        }
    }

    impl ArtifactFileEmitter for Emitter {
        fn maximum_bytes(&self) -> u64 {
            self.1
        }

        fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
            output
                .write_all(&self.0)
                .map_err(|error| contract(error.to_string()))
        }
    }

    #[derive(Debug, Default)]
    struct MemoryWorkspace {
        next: u64,
        scratch: BTreeMap<ScratchId, Vec<u8>>,
        finals: BTreeMap<String, Vec<u8>>,
    }

    impl MemoryWorkspace {
        fn emit(emitter: &mut dyn ArtifactFileEmitter) -> Result<Vec<u8>> {
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes)?;
            Ok(bytes)
        }

        fn emit_seekable(emitter: &mut dyn crate::ArtifactSeekableFileEmitter) -> Result<Vec<u8>> {
            let mut output = io::Cursor::new(Vec::new());
            emitter.emit(&mut output)?;
            Ok(output.into_inner())
        }
    }

    impl ArtifactBuildWorkspace for MemoryWorkspace {
        fn write_scratch(
            &mut self,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ScratchArtifact> {
            let bytes = Self::emit(emitter)?;
            self.next += 1;
            let id = ScratchId::from_workspace(self.next);
            let artifact = ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
                source: Arc::new(Bytes(bytes.clone())),
            };
            self.scratch.insert(id, bytes);
            Ok(artifact)
        }

        fn write_seekable_scratch(
            &mut self,
            emitter: &mut dyn crate::ArtifactSeekableFileEmitter,
        ) -> Result<ScratchArtifact> {
            let bytes = Self::emit_seekable(emitter)?;
            self.next += 1;
            let id = ScratchId::from_workspace(self.next);
            let artifact = ScratchArtifact {
                id,
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
                source: Arc::new(Bytes(bytes.clone())),
            };
            self.scratch.insert(id, bytes);
            Ok(artifact)
        }

        fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
            let bytes = self
                .scratch
                .get(&id)
                .ok_or_else(|| contract("missing scratch"))?;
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
                .ok_or_else(|| contract("missing scratch"))
        }

        fn write_final(
            &mut self,
            name: &str,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            let bytes = Self::emit(emitter)?;
            let file = ArtifactFile {
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
            };
            self.finals.insert(name.to_owned(), bytes);
            Ok(file)
        }

        fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
            let bytes = self
                .finals
                .get(name)
                .ok_or_else(|| contract("missing final"))?;
            Ok(ArtifactRangeFile {
                metadata: ArtifactFile {
                    bytes: bytes.len() as u64,
                    digest: Digest::blake3(bytes),
                },
                source: Arc::new(Bytes(bytes.clone())),
            })
        }
    }

    fn plan() -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 10,
            maximum_workspace_bytes: 18,
            maximum_scratch_entries: 2,
            maximum_final_bytes: 8,
            final_file_count: 2,
        }
    }

    #[test]
    fn tracker_enforces_identity_peaks_coexistence_and_final_readback() {
        let mut inner = MemoryWorkspace::default();
        let mut tracked = TrackedArtifactBuildWorkspace::new(&mut inner, plan()).unwrap();
        let scratch = tracked.write_scratch(&mut Emitter(vec![1; 6], 6)).unwrap();
        let seekable = tracked.write_seekable_scratch(&mut SeekEmitter(3)).unwrap();
        assert_eq!(tracked.open_scratch(scratch.id).unwrap().bytes, 6);
        let reopened = tracked.open_scratch(seekable.id).unwrap();
        let mut rewritten = [0_u8; 3];
        reopened.source.read_exact_at(0, &mut rewritten).unwrap();
        assert_eq!(&rewritten, b"new");
        tracked
            .write_final("one", &mut Emitter(vec![2; 7], 7))
            .unwrap();
        assert_eq!(tracked.open_final("one").unwrap().metadata.bytes, 7);
        assert!(
            tracked
                .write_final("two", &mut Emitter(vec![3; 2], 2))
                .is_err()
        );
        tracked.remove_scratch(scratch.id).unwrap();
        tracked.remove_scratch(seekable.id).unwrap();
        tracked
            .write_final("two", &mut Emitter(vec![3], 1))
            .unwrap();
        assert_eq!(tracked.usage().scratch_peak_bytes, 9);
        assert_eq!(tracked.usage().scratch_peak_entries, 2);
        assert_eq!(tracked.usage().final_bytes, 8);
        assert!(!tracked.has_scratch());
    }

    #[test]
    fn tracker_rejects_declared_limits_before_inner_mutation() {
        let mut inner = MemoryWorkspace::default();
        let mut tracked = TrackedArtifactBuildWorkspace::new(&mut inner, plan()).unwrap();
        assert!(
            tracked
                .write_scratch(&mut Emitter(vec![0; 11], 11))
                .is_err()
        );
        assert!(
            tracked
                .write_final("oversized", &mut Emitter(vec![0; 9], 9))
                .is_err()
        );
        assert_eq!(tracked.usage(), ArtifactWorkspaceUsage::default());
    }
}
