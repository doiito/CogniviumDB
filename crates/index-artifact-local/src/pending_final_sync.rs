//! Owns original final-file handles until the joined pre-Manifest barrier.
use std::fs::File;

use cognivium_common::{Deadline, Result, SharedMemoryBudget};
use cognivium_index_api::ArtifactWorkspacePlan;
use cognivium_resource_governor::durability::{
    DurabilityBarrier, FileSyncBackend, SyncBarrierAccounts,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{LocalArtifactStore, error};

const FD_MEMORY_BYTES: usize = 1024;
const CONTROL_MEMORY_BYTES: usize = 4096;

pub(crate) fn required_memory_bytes(
    plan: ArtifactWorkspacePlan,
    participants: usize,
) -> Result<usize> {
    plan.validate()?;
    let barrier = DurabilityBarrier::new(participants)?;
    let count = plan.final_file_count as usize;
    let barrier_bytes = barrier.required_memory_bytes(count)?;
    count
        .checked_mul(FD_MEMORY_BYTES)
        .and_then(|bytes| bytes.checked_add(CONTROL_MEMORY_BYTES))
        .and_then(|bytes| bytes.checked_add(barrier_bytes))
        .ok_or_else(|| error("ARTIFACT_LIMIT", "pending durability memory overflow"))
}

#[derive(Debug)]
pub(crate) struct PendingFinalSync {
    files: Vec<File>,
    expected: usize,
    barrier: DurabilityBarrier,
    prepaid: SharedMemoryBudget,
    governor: DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
}

impl PendingFinalSync {
    pub(crate) fn new(
        plan: ArtifactWorkspacePlan,
        participants: usize,
        memory: &SharedMemoryBudget,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<Self> {
        let bytes = required_memory_bytes(plan, participants)?;
        let governor = governor.capture_required_write_operation()?;
        let deadline = governor.write_operation_deadline(Deadline::unbounded())?;
        // The original parent is charged once for the complete lifetime, even
        // while the producer runs. Worker reservations only use this prepaid
        // subledger; they cannot refill or double-charge the original parent.
        let prepaid = memory.reserve(bytes)?.into_prepaid_budget();
        let expected = plan.final_file_count as usize;
        let mut files = Vec::new();
        files
            .try_reserve_exact(expected)
            .map_err(|_| error("ARTIFACT_MEMORY", "pending file allocation failed"))?;
        if files.capacity() > expected {
            return Err(error(
                "ARTIFACT_MEMORY",
                "pending file allocation exceeds its prepaid bound",
            ));
        }
        Ok(Self {
            files,
            expected,
            barrier: DurabilityBarrier::new(participants)?,
            prepaid,
            governor,
            context,
            deadline,
        })
    }

    pub(crate) fn push(&mut self, file: File) -> Result<()> {
        if self.files.len() >= self.expected {
            return Err(error(
                "ARTIFACT_WORKSPACE_CONTRACT",
                "pending final handle exceeds its frozen count",
            ));
        }
        self.files.push(file);
        Ok(())
    }

    pub(crate) fn finish(self, backend: &dyn FileSyncBackend) -> Result<()> {
        if self.files.len() != self.expected {
            return Err(error(
                "ARTIFACT_WORKSPACE_CONTRACT",
                "pending final handles disagree with the frozen count",
            ));
        }
        self.barrier
            .sync_files(
                &self.files,
                SyncBarrierAccounts {
                    memory: &self.prepaid,
                    governor: &self.governor,
                    context: self.context,
                    deadline: self.deadline,
                },
                backend,
            )
            .map_err(crate::io::component_io_error)?;
        // All scoped workers have joined before files or parent fees drop.
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct StoreFileSync<'a>(pub(crate) &'a LocalArtifactStore);

impl FileSyncBackend for StoreFileSync<'_> {
    fn sync_all(&self, file: &File) -> std::io::Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.0
            .maybe_fail(crate::PublishFailurePoint::FileSync)
            .map_err(std::io::Error::other)?;
        // Keep the store reference in normal builds as well as fault tests.
        let _store = self.0;
        file.sync_all()
    }
}
