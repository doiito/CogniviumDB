//! Reusable black-box fault decorators for index Provider integration tests.
#![forbid(unsafe_code)]

use std::fmt;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter,
    ArtifactRangeFile, ArtifactSeekableFileEmitter, ArtifactSourceUsage, ExternalBuildProjection,
    ExternalBuildSourceShape, ExternalIndexBuildOutput, ExternalIndexBuilder, IndexDelta,
    IndexDeltaSource, ScratchArtifact, ScratchId,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FaultPhase {
    SourceNext,
    ScratchWrite,
    ScratchRead,
    ScratchOpen,
    ScratchRemove,
    FinalWrite,
    FinalOpen,
    FinalRead,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FaultEffect {
    Error,
    Panic,
    ProcessExit,
    PartialWrite,
    ReadError,
    CorruptRead,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FaultSpec {
    pub phase: FaultPhase,
    pub occurrence: u64,
    pub effect: FaultEffect,
}

impl FaultSpec {
    pub fn validate(self) -> Result<Self> {
        let effect_allowed = match self.phase {
            FaultPhase::ScratchWrite | FaultPhase::FinalWrite => matches!(
                self.effect,
                FaultEffect::Error
                    | FaultEffect::Panic
                    | FaultEffect::ProcessExit
                    | FaultEffect::PartialWrite
            ),
            FaultPhase::ScratchRead | FaultPhase::FinalRead => matches!(
                self.effect,
                FaultEffect::Error
                    | FaultEffect::Panic
                    | FaultEffect::ProcessExit
                    | FaultEffect::ReadError
                    | FaultEffect::CorruptRead
            ),
            FaultPhase::SourceNext
            | FaultPhase::ScratchOpen
            | FaultPhase::ScratchRemove
            | FaultPhase::FinalOpen => matches!(
                self.effect,
                FaultEffect::Error | FaultEffect::Panic | FaultEffect::ProcessExit
            ),
        };
        if self.occurrence == 0 || !effect_allowed {
            return Err(injected("fault specification is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug)]
pub struct FaultController {
    spec: FaultSpec,
    calls: AtomicU64,
    hits: AtomicU64,
}

impl FaultController {
    pub fn new(spec: FaultSpec) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            spec: spec.validate()?,
            calls: AtomicU64::new(0),
            hits: AtomicU64::new(0),
        }))
    }

    pub fn spec(&self) -> FaultSpec {
        self.spec
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::Relaxed)
    }

    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    fn hit(&self, phase: FaultPhase) -> Option<FaultEffect> {
        if self.spec.phase != phase {
            return None;
        }
        let call = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
        if call != self.spec.occurrence {
            return None;
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(self.spec.effect)
    }

    fn apply_control(&self, phase: FaultPhase) -> Result<Option<FaultEffect>> {
        let Some(effect) = self.hit(phase) else {
            return Ok(None);
        };
        match effect {
            FaultEffect::Error => Err(injected(format!("injected {phase:?} error"))),
            FaultEffect::Panic => panic!("injected {phase:?} panic"),
            FaultEffect::ProcessExit => std::process::exit(86),
            value => Ok(Some(value)),
        }
    }
}

pub struct FaultingSource {
    inner: Box<dyn IndexDeltaSource>,
    controller: Arc<FaultController>,
}

impl FaultingSource {
    pub fn new(inner: Box<dyn IndexDeltaSource>, controller: Arc<FaultController>) -> Self {
        Self { inner, controller }
    }
}

impl fmt::Debug for FaultingSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FaultingSource")
            .field("controller", &self.controller)
            .finish_non_exhaustive()
    }
}

impl IndexDeltaSource for FaultingSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.inner.shape()
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        self.inner.projection()
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        self.controller.apply_control(FaultPhase::SourceNext)?;
        self.inner.next()
    }

    fn next_sparse(&mut self) -> Result<Option<cognivium_index_api::sparse::SparseDocument>> {
        self.controller.apply_control(FaultPhase::SourceNext)?;
        self.inner.next_sparse()
    }
}

pub struct FaultingExternalBuilder {
    inner: Box<dyn ExternalIndexBuilder>,
    controller: Arc<FaultController>,
}

impl FaultingExternalBuilder {
    pub fn new(inner: Box<dyn ExternalIndexBuilder>, controller: Arc<FaultController>) -> Self {
        Self { inner, controller }
    }
}

impl fmt::Debug for FaultingExternalBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FaultingExternalBuilder")
            .field("controller", &self.controller)
            .finish_non_exhaustive()
    }
}

impl ExternalIndexBuilder for FaultingExternalBuilder {
    fn build(
        self: Box<Self>,
        watermark: cognivium_index_api::IndexWatermark,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        let mut workspace = FaultingWorkspace {
            inner: workspace,
            controller: self.controller,
        };
        self.inner.build(watermark, source, &mut workspace)
    }
}

struct FaultingWorkspace<'a> {
    inner: &'a mut dyn ArtifactBuildWorkspace,
    controller: Arc<FaultController>,
}

impl fmt::Debug for FaultingWorkspace<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FaultingWorkspace")
            .field("controller", &self.controller)
            .finish_non_exhaustive()
    }
}

impl ArtifactBuildWorkspace for FaultingWorkspace<'_> {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        if matches!(
            self.controller.apply_control(FaultPhase::ScratchWrite)?,
            Some(FaultEffect::PartialWrite)
        ) {
            let mut partial = PartialFailureEmitter::new(emitter);
            return self
                .inner
                .write_scratch(&mut partial)
                .map(|artifact| self.wrap_scratch(artifact));
        }
        self.inner
            .write_scratch(emitter)
            .map(|artifact| self.wrap_scratch(artifact))
    }

    fn write_seekable_scratch(
        &mut self,
        emitter: &mut dyn ArtifactSeekableFileEmitter,
    ) -> Result<ScratchArtifact> {
        if matches!(
            self.controller.apply_control(FaultPhase::ScratchWrite)?,
            Some(FaultEffect::PartialWrite)
        ) {
            return Err(StableError {
                code: "INJECTED_INDEX_FAULT".into(),
                message: "seekable scratch partial write".into(),
                retryable: true,
            });
        }
        self.inner
            .write_seekable_scratch(emitter)
            .map(|artifact| self.wrap_scratch(artifact))
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        self.controller.apply_control(FaultPhase::ScratchOpen)?;
        self.inner
            .open_scratch(id)
            .map(|artifact| self.wrap_scratch(artifact))
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.controller.apply_control(FaultPhase::ScratchRemove)?;
        self.inner.remove_scratch(id)
    }

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        if matches!(
            self.controller.apply_control(FaultPhase::FinalWrite)?,
            Some(FaultEffect::PartialWrite)
        ) {
            let mut partial = PartialFailureEmitter::new(emitter);
            return self.inner.write_final(name, &mut partial);
        }
        self.inner.write_final(name, emitter)
    }

    fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
        self.controller.apply_control(FaultPhase::FinalOpen)?;
        let mut file = self.inner.open_final(name)?;
        if self.controller.spec.phase == FaultPhase::FinalRead {
            file.source = Arc::new(FaultingByteSource {
                inner: file.source,
                controller: self.controller.clone(),
                phase: FaultPhase::FinalRead,
            });
        }
        Ok(file)
    }
}

impl FaultingWorkspace<'_> {
    fn wrap_scratch(&self, mut artifact: ScratchArtifact) -> ScratchArtifact {
        if self.controller.spec.phase == FaultPhase::ScratchRead {
            artifact.source = Arc::new(FaultingByteSource {
                inner: artifact.source,
                controller: self.controller.clone(),
                phase: FaultPhase::ScratchRead,
            });
        }
        artifact
    }
}

#[derive(Debug)]
struct FaultingByteSource {
    inner: Arc<dyn ArtifactByteSource>,
    controller: Arc<FaultController>,
    phase: FaultPhase,
}

impl ArtifactByteSource for FaultingByteSource {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let effect = self
            .controller
            .apply_control(self.phase)
            .map_err(|value| io::Error::other(value.to_string()))?;
        match effect {
            Some(FaultEffect::ReadError | FaultEffect::Error) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "injected artifact short read",
            )),
            Some(FaultEffect::CorruptRead) => {
                self.inner.read_exact_at(offset, output)?;
                let first = output.first_mut().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "cannot corrupt an empty read")
                })?;
                *first ^= 0x80;
                Ok(())
            }
            Some(FaultEffect::PartialWrite) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "partial-write fault cannot target a source",
            )),
            Some(FaultEffect::Panic | FaultEffect::ProcessExit) => unreachable!(),
            None => self.inner.read_exact_at(offset, output),
        }
    }

    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
    }

    fn usage(&self) -> ArtifactSourceUsage {
        self.inner.usage()
    }
}

struct PartialFailureEmitter<'a> {
    inner: &'a mut dyn ArtifactFileEmitter,
    fail_after: usize,
}

impl<'a> PartialFailureEmitter<'a> {
    fn new(inner: &'a mut dyn ArtifactFileEmitter) -> Self {
        let fail_after = usize::try_from(inner.maximum_bytes().min(64))
            .unwrap_or(64)
            .max(1);
        Self { inner, fail_after }
    }
}

impl fmt::Debug for PartialFailureEmitter<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PartialFailureEmitter")
            .field("maximum_bytes", &self.inner.maximum_bytes())
            .field("fail_after", &self.fail_after)
            .finish()
    }
}

impl ArtifactFileEmitter for PartialFailureEmitter<'_> {
    fn maximum_bytes(&self) -> u64 {
        self.inner.maximum_bytes()
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        let mut output = FailAfterWriter {
            inner: output,
            remaining: self.fail_after,
        };
        self.inner.emit(&mut output)
    }
}

struct FailAfterWriter<'a> {
    inner: &'a mut dyn Write,
    remaining: usize,
}

impl Write for FailAfterWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "injected partial artifact write",
            ));
        }
        let accepted = bytes.len().min(self.remaining);
        self.inner.write_all(&bytes[..accepted])?;
        self.remaining -= accepted;
        Ok(accepted)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn injected(message: impl Into<String>) -> StableError {
    StableError::new("TEST_ARTIFACT_FAULT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn specifications_reject_incompatible_effects() {
        assert!(
            FaultSpec {
                phase: FaultPhase::ScratchRead,
                occurrence: 1,
                effect: FaultEffect::CorruptRead,
            }
            .validate()
            .is_ok()
        );
        assert!(
            FaultSpec {
                phase: FaultPhase::SourceNext,
                occurrence: 1,
                effect: FaultEffect::PartialWrite,
            }
            .validate()
            .is_err()
        );
        assert!(
            FaultSpec {
                phase: FaultPhase::FinalWrite,
                occurrence: 0,
                effect: FaultEffect::Error,
            }
            .validate()
            .is_err()
        );
    }
}
