//! Post-WAL synchronization of process-local derived runtimes.
//!
//! Durable authority publication happens before this module runs. A failure
//! therefore fences the affected runtime and readiness; it never rewinds or
//! misreports the already committed transaction.

use std::sync::atomic::Ordering;

use cognivium_retention_catalog::RetentionGenerationRecord;
use cognivium_types::CommitSeq;

use super::retention_runtime::RetentionCommitSync;
use super::{Database, Error, Result, lock_error};
use crate::model::DurableRecord;

#[cfg(test)]
pub(in crate::engine) mod tests;

impl Database {
    pub(super) fn synchronize_retention_after_commit(
        &self,
        record: &DurableRecord,
        commit_seq: u64,
    ) -> bool {
        let result = self.synchronize_retention_after_commit_inner(record, commit_seq);
        if let Err(error) = &result {
            let _ = self.retention_runtime.fence(error);
            self.metrics.ready.store(false, Ordering::Release);
        }
        result.is_ok()
    }

    fn synchronize_retention_after_commit_inner(
        &self,
        record: &DurableRecord,
        commit_seq: u64,
    ) -> Result<()> {
        if record.commit_seq() != commit_seq {
            return Err(Error::Conflict(
                "retention synchronization received the wrong durable record".into(),
            ));
        }
        let (active, durable_head) = self.retention_snapshot()?;
        if durable_head != CommitSeq(commit_seq) {
            return Err(Error::RecoveryRequired {
                code: "RETENTION_RUNTIME_SEQUENCE".into(),
                message: "retention synchronization is not at the published durable head".into(),
            });
        }
        match self
            .retention_runtime
            .synchronize_commit(record, active.as_ref(), &self.storage)?
        {
            RetentionCommitSync::Inactive | RetentionCommitSync::Applied => Ok(()),
            RetentionCommitSync::ReopenRequired => {
                self.retention_runtime.restore_active_snapshot(
                    active,
                    durable_head,
                    &self.artifact_store,
                    &self.storage,
                    || self.retention_snapshot(),
                )?;
                Ok(())
            }
        }
    }

    fn retention_snapshot(&self) -> Result<(Option<RetentionGenerationRecord>, CommitSeq)> {
        let state = self.state.read().map_err(lock_error)?;
        let active = state
            .catalog
            .retention_catalog
            .active()
            .map_err(super::retention_runtime::runtime_error)?;
        Ok((active, CommitSeq(state.commit_seq)))
    }
}
