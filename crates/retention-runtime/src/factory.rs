use std::sync::Arc;

use cognivium_common::{Deadline, ResourceBudget, Result, SharedMemoryBudget};
use cognivium_index_api::ArtifactRangeSnapshot;
use cognivium_retention_api::delta::{RetentionDeltaLimits, RetentionMutableProvider};
use cognivium_retention_api::{RetentionDescriptor, RetentionVerificationReport};
use cognivium_types::{CommitSeq, ProviderId};

use crate::{RetentionBindRequest, RetentionConfiguration, contract, limit};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionOpenMemoryPlan {
    pub retained_base_bytes: u64,
    pub open_peak_bytes: u64,
    pub operation_peak_bytes: u64,
}

impl RetentionOpenMemoryPlan {
    pub fn aggregate_peak(self) -> Result<usize> {
        if self.retained_base_bytes == 0
            || self.open_peak_bytes < self.retained_base_bytes
            || self.operation_peak_bytes == 0
        {
            return Err(contract("retention open memory plan is inconsistent"));
        }
        let peak = self
            .retained_base_bytes
            .checked_add(self.operation_peak_bytes)
            .ok_or_else(|| limit("retention operation memory overflows"))?
            .max(self.open_peak_bytes);
        usize::try_from(peak).map_err(|_| limit("retention open memory exceeds address space"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionOpenPlan {
    pub descriptor: RetentionDescriptor,
    pub base_seq: CommitSeq,
    pub memory: RetentionOpenMemoryPlan,
}

pub struct RetentionOpenRequest<'a> {
    pub descriptor: &'a RetentionDescriptor,
    pub provider_config: &'a [u8],
    pub base_seq: CommitSeq,
    pub delta: RetentionDeltaLimits,
    pub deadline: Deadline,
}

impl std::fmt::Debug for RetentionOpenRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetentionOpenRequest")
            .field("provider", &self.descriptor.provider)
            .field("generation", &self.descriptor.generation)
            .field("base_seq", &self.base_seq)
            .field("config_bytes", &self.provider_config.len())
            .finish_non_exhaustive()
    }
}

/// Native trusted adapters own their actual parent-budget reservations. The
/// generic registry does not charge their retained nodes a second time.
#[derive(Debug)]
pub struct OpenedRetentionProvider {
    pub provider: Arc<dyn RetentionMutableProvider>,
    pub verification: RetentionVerificationReport,
}

pub trait RetentionOpenAlgorithm: Send + std::fmt::Debug {
    fn plan(&self) -> &RetentionOpenPlan;
    fn open(
        self: Box<Self>,
        artifact: ArtifactRangeSnapshot,
        budget: &mut ResourceBudget,
    ) -> Result<OpenedRetentionProvider>;
}

/// Preparation must not perform artifact/source I/O. The registry prepays its
/// bounded metadata; larger private plans must reserve the same parent pool.
pub trait RetentionGenerationFactory: Send + Sync + std::fmt::Debug {
    fn provider_id(&self) -> &ProviderId;
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool;
    /// Pure, identity-free normalization for exact public idempotency. The
    /// registry prepays two bounded output buffers; larger private metadata
    /// must reserve the same parent. No I/O. Default never guesses equivalence.
    fn canonicalize_options(&self, _options: &[u8], _deadline: Deadline) -> Result<Vec<u8>> {
        Err(cognivium_common::StableError::new(
            "RETENTION_OPTIONS_UNSUPPORTED",
            "retention factory does not support canonical public options",
        ))
    }
    /// Static validation precedes governed source profiling; preparation must
    /// not create scratch or final artifacts.
    fn prepare_build(
        &self,
        request: &crate::RetentionBuildRequest<'_>,
    ) -> Result<Box<dyn crate::RetentionBuildAlgorithm>>;
    /// Normalize identity-free options and bind only the server-supplied head
    /// and generation. No source/artifact I/O is allowed during this call.
    fn bind_configuration(
        &self,
        request: &RetentionBindRequest<'_>,
    ) -> Result<RetentionConfiguration>;
    fn prepare_open(
        &self,
        request: &RetentionOpenRequest<'_>,
    ) -> Result<Box<dyn RetentionOpenAlgorithm>>;
}
