//! Fixed-size, transactionally maintained catalog inventory (not RSS accounting).

use cognivium_common::{Result, StableError};
use serde::Serialize;

use super::{RetentionGenerationRecord, RetentionLifecycleState};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RetentionLifecycleCounts {
    pub building: u64,
    pub ready: u64,
    pub active: u64,
    pub retired: u64,
    pub reclaimed: u64,
    pub failed: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RetentionCatalogSummary {
    pub revision: u64,
    pub total: u64,
    pub counts: RetentionLifecycleCounts,
    /// Logical config lengths, including retained historical catalog entries.
    pub provider_config_bytes: u64,
    /// Artifact bindings not yet Reclaimed, including Failed bound generations.
    pub referenced_artifact_bytes: u64,
}

impl RetentionCatalogSummary {
    pub(super) fn next_revision(mut self) -> Result<Self> {
        self.revision = self.revision.checked_add(1).ok_or_else(invalid)?;
        Ok(self)
    }

    pub(super) fn inserted(self, record: &RetentionGenerationRecord) -> Result<Self> {
        let mut next = self.next_revision()?;
        next.total = next.total.checked_add(1).ok_or_else(invalid)?;
        let count = next.count_mut(record.state);
        *count = count.checked_add(1).ok_or_else(invalid)?;
        next.provider_config_bytes = next
            .provider_config_bytes
            .checked_add(u64::try_from(record.provider_config.len()).map_err(|_| invalid())?)
            .ok_or_else(invalid)?;
        if let Some(artifact) = &record.artifact {
            next = next.add_artifact(artifact.total_bytes)?;
        }
        Ok(next)
    }

    pub(super) fn transitioned(
        mut self,
        from: RetentionLifecycleState,
        to: RetentionLifecycleState,
    ) -> Result<Self> {
        if from == to {
            return Err(invalid());
        }
        let from_count = self.count_mut(from);
        *from_count = from_count.checked_sub(1).ok_or_else(invalid)?;
        let to_count = self.count_mut(to);
        *to_count = to_count.checked_add(1).ok_or_else(invalid)?;
        Ok(self)
    }

    pub(super) fn add_artifact(mut self, bytes: u64) -> Result<Self> {
        self.referenced_artifact_bytes = self
            .referenced_artifact_bytes
            .checked_add(bytes)
            .ok_or_else(invalid)?;
        Ok(self)
    }

    pub(super) fn remove_artifact(mut self, bytes: u64) -> Result<Self> {
        self.referenced_artifact_bytes = self
            .referenced_artifact_bytes
            .checked_sub(bytes)
            .ok_or_else(invalid)?;
        Ok(self)
    }

    fn count_mut(&mut self, state: RetentionLifecycleState) -> &mut u64 {
        match state {
            RetentionLifecycleState::Building => &mut self.counts.building,
            RetentionLifecycleState::Ready => &mut self.counts.ready,
            RetentionLifecycleState::Active => &mut self.counts.active,
            RetentionLifecycleState::Retired => &mut self.counts.retired,
            RetentionLifecycleState::Reclaimed => &mut self.counts.reclaimed,
            RetentionLifecycleState::Failed => &mut self.counts.failed,
        }
    }
}

fn invalid() -> StableError {
    StableError::new(
        "RETENTION_CATALOG_STATISTICS",
        "retention catalog statistics overflow or disagree with lifecycle state",
    )
}
