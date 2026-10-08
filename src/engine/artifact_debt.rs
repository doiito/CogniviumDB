//! Shared, restartable physical compensation of durable terminal Catalog debt.
use super::*;
use cognivium_common::{
    MemoryReservation, SharedMemoryBudget, StableError,
    catalog_scan::{CatalogScanProgress, MAX_CATALOG_SCAN_EXAMINED},
};
use cognivium_index_api::ArtifactReclamationOutcome;
use cognivium_index_artifact_local::MAX_MANIFEST_BYTES;
use cognivium_index_catalog::{
    IndexReclamationCursor, IndexReclamationFilter, IndexReclamationPageRequest,
};
use cognivium_retention_catalog::{
    RetentionCatalog, RetentionReclamationCursor, RetentionReclamationFilter,
    RetentionReclamationPageRequest,
};

mod coordinator;
mod page;
pub(super) use coordinator::Coordinator;

type IndexProgress = CatalogScanProgress<(IndexId, Generation), IndexReclamationFilter>;
type RetentionProgress = CatalogScanProgress<Generation, RetentionReclamationFilter>;

#[derive(Debug)]
struct IndexSweep {
    filter: IndexReclamationFilter,
    cursor: Option<IndexReclamationCursor>,
}

#[derive(Debug)]
struct RetentionSweep {
    filter: RetentionReclamationFilter,
    cursor: Option<RetentionReclamationCursor>,
}

#[derive(Debug)]
pub(super) struct CatalogView {
    index: Arc<IndexCatalog>,
    retention: Arc<RetentionCatalog>,
    head: CommitSeq,
}

impl CatalogView {
    pub(super) fn from_state(state: &State) -> Self {
        Self {
            index: state.catalog.index_catalog.clone(),
            retention: state.catalog.retention_catalog.clone(),
            head: CommitSeq(state.commit_seq),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct WindowReport {
    pub physical: ArtifactReconcileReport,
    pub examined: usize,
    pub matched: usize,
    pub scan_complete: bool,
}

pub(super) fn work_budget(
    maximum: usize,
    deadline: Deadline,
) -> cognivium_common::Result<ResourceBudget> {
    let candidates = maximum
        .checked_mul(2)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| StableError::new("ARTIFACT_LIMIT", "candidate charge overflows"))?;
    let bytes = u64::try_from(maximum)
        .ok()
        .and_then(|count| count.checked_mul(MAX_MANIFEST_BYTES as u64 + 1))
        .ok_or_else(|| StableError::new("ARTIFACT_LIMIT", "I/O charge overflows"))?;
    Ok(ResourceBudget::new(candidates, bytes, deadline))
}

impl Database {
    fn artifact_debt_guard(&self) -> Result<std::sync::MutexGuard<'_, Coordinator>> {
        match self.artifact_debt.try_lock() {
            Ok(guard) => Ok(guard),
            Err(std::sync::TryLockError::WouldBlock) => Err(index_error(StableError {
                code: "ARTIFACT_RECOVERY_BUSY".into(),
                message: "artifact debt coordinator is busy".into(),
                retryable: true,
            })),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                // Only private scan policy is protected here. Progress is
                // promoted AFTER physical consume returns; unwind preserves
                // the old cursor. Retrying still needs a real durable barrier.
                // Never clear commit, WAL or Storage health fences here.
                let guard = poisoned.into_inner();
                self.artifact_debt.clear_poison();
                Ok(guard)
            }
        }
    }

    fn artifact_debt_view(&self) -> Result<CatalogView> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(CatalogView::from_state(&state))
    }

    pub(super) fn recover_artifact_debt_window(&self) -> Result<WindowReport> {
        // Check the original admission contract, then release commit before FS.
        drop(self.lock_commit()?);
        let view = self.artifact_debt_view()?;
        let mut coordinator = self.artifact_debt_guard()?;
        let deadline = Deadline::after(Duration::from_millis(
            self.resource_governor.config().io.default_wait_millis,
        ));
        let mut work = work_budget(MAX_CATALOG_SCAN_EXAMINED, deadline).map_err(index_error)?;
        let report = coordinator
            .global(
                &view,
                &self.artifact_store,
                indexes::IndexStartupMode::WritableRecovery,
                &mut work,
            )
            .map_err(index_error)?;
        tracing::debug!(
            examined = report.examined,
            matched = report.matched,
            scan_complete = report.scan_complete,
            "artifact debt window"
        );
        self.record_artifact_debt_attempt(&report.physical);
        Ok(report)
    }

    pub(super) fn recover_scoped_index_debt(
        &self,
        id: &IndexId,
        excluded: Option<CommitSeq>,
    ) -> Result<ArtifactReconcileReport> {
        let view = self.artifact_debt_view()?;
        let mut coordinator = self.artifact_debt_guard()?;
        let deadline = Deadline::after(Duration::from_millis(
            self.resource_governor.config().io.default_wait_millis,
        ));
        let mut work = work_budget(MAX_CATALOG_SCAN_EXAMINED, deadline).map_err(index_error)?;
        let report = coordinator
            .scoped(
                &view,
                &self.artifact_store,
                id,
                excluded,
                indexes::IndexStartupMode::WritableRecovery,
                &mut work,
            )
            .map_err(index_error)?;
        tracing::debug!(
            examined = report.examined,
            matched = report.matched,
            scan_complete = report.scan_complete,
            "scoped index debt window"
        );
        Ok(report.physical)
    }

    fn record_artifact_debt_attempt(&self, report: &ArtifactReconcileReport) {
        // Existing legacy totals count attempts (including Retention), not a
        // unique outstanding-debt gauge or proof that unexamined debt is zero.
        self.metrics
            .index_artifact_quarantines
            .fetch_add(report.quarantined, Ordering::Relaxed);
        self.metrics
            .index_artifact_physical_pending
            .fetch_add(report.physical_pending, Ordering::Relaxed);
    }

    #[cfg(all(test, feature = "fault-injection"))]
    pub(super) fn recover_index_debt_for_test(
        &self,
        id: &IndexId,
        mode: indexes::IndexStartupMode,
        deadline: Deadline,
    ) -> cognivium_common::Result<ArtifactReconcileReport> {
        let view = self
            .artifact_debt_view()
            .map_err(|error| StableError::new("TEST_VIEW", error.to_string()))?;
        let mut coordinator = Coordinator::new();
        let mut work = work_budget(MAX_CATALOG_SCAN_EXAMINED, deadline)?;
        Ok(coordinator
            .scoped(&view, &self.artifact_store, id, None, mode, &mut work)?
            .physical)
    }
}

#[cfg(test)]
mod tests;
