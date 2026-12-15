//! Linear public ownership: a report never substitutes for the real pinned candidate.
mod consume;
mod response;
pub use consume::RetentionCatchUpReceipt;
pub(in crate::engine) use response::observe_report as catch_up_response;

use cognivium_common::Deadline;
use cognivium_retention_control_api::{
    RetentionCatchUpRequest, RetentionCatchUpResponse, RetentionInspectionLimits,
    RetentionSwitchLimits,
};

use super::inspection::{InspectionPurpose, InspectionSession};
use super::{Database, RetentionManageScope, RetentionWriteReceipt, build::run_engine};
use crate::engine::retention_runtime::{
    OpenedRetentionCandidate, RetentionCandidateRequest, open_candidate,
};
use crate::{Error, Result};

/// Owns one real instance, read lease, shared-operation permit and cumulative
/// ledger until consumed or dropped. Never persist this capability itself.
/// Expiration rejects subsequent work; an idle handle still requires Drop.
///
/// ```compile_fail
/// fn clone_required<T: Clone>() {}
/// clone_required::<cogniviumdb::RetentionCaughtUpGeneration<'static>>();
/// ```
/// ```compile_fail
/// fn wire_required<T: serde::Serialize>() {}
/// wire_required::<cogniviumdb::RetentionCaughtUpGeneration<'static>>();
/// ```
/// ```compile_fail
/// fn wire_required<T: serde::de::DeserializeOwned>() {}
/// wire_required::<cogniviumdb::RetentionCaughtUpGeneration<'static>>();
/// ```
#[must_use = "consume for advance/switch/refresh or drop to release the lease and shared permit"]
pub struct RetentionCaughtUpGeneration<'a> {
    // Field order is deliberate: provider/lease drops before the session permit.
    pub(super) candidate: OpenedRetentionCandidate,
    pub(super) session: InspectionSession<'a>,
    pub(super) identity: [u8; 32],
    pub(super) limits: RetentionSwitchLimits,
}

impl std::fmt::Debug for RetentionCaughtUpGeneration<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RetentionCaughtUpGeneration { capability: opaque }")
    }
}

impl Database {
    /// Reconstruct a real isolated Ready/Active/Retired projection at one fixed
    /// durable head. Does not activate or change durable lifecycle/watermarks.
    pub fn catch_up_retention_generation<'a>(
        &'a self,
        tenant: &str,
        request: &RetentionCatchUpRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<RetentionCaughtUpGeneration<'a>> {
        super::ensure_system(tenant)?;
        request.validate().map_err(super::write::invalid)?;
        super::switch::admission::validate_limits(self, request.limits)?;
        let limits = request.limits;
        let mut session = InspectionSession::begin_for(
            self,
            tenant,
            request.generation,
            RetentionInspectionLimits {
                deadline_ms: limits.deadline_ms,
                maximum_candidates: limits.maximum_candidates,
                maximum_logical_io_bytes: limits.maximum_logical_io_bytes,
                maximum_device_io_bytes: limits.maximum_device_io_bytes,
                maximum_metadata_operations: limits.maximum_metadata_operations,
            },
            caller_deadline,
            InspectionPurpose::CatchUp,
        )?;
        let io = session.io.clone();
        let candidate = run_engine(&io, || {
            open_candidate(
                RetentionCandidateRequest {
                    record: &session.record,
                    expected: session.expected,
                    durable_head: session.head,
                    config: self.config.retention_runtime,
                },
                &self.artifact_store,
                &self.storage,
                self.retention_runtime.factory_registry(),
                &mut session.work,
            )
        })?;
        session.revalidate()?;
        Ok(RetentionCaughtUpGeneration {
            candidate,
            session,
            identity: scope.digest,
            limits,
        })
    }
}

impl<'a> RetentionCaughtUpGeneration<'a> {
    /// Consumes the old capability, including on error. The original absolute
    /// deadline and work/device accounts are never replenished.
    pub fn advance(mut self) -> Result<Self> {
        let (head, revision) = self.session.snapshot_current()?;
        let io = self.session.io.clone();
        let db = self.session.db;
        run_engine(&io, || {
            self.candidate.advance(
                &db.storage,
                db.retention_runtime.factory_registry().memory(),
                head,
                db.config.retention_runtime.maximum_catch_up_commits,
                &mut self.session.work,
            )
        })?;
        self.session.revalidate()?;
        self.session.head = head;
        self.session.revision = revision;
        Ok(self)
    }

    /// Fixed-size cumulative observation, not a persisted capability or lease.
    pub fn response(&self) -> Result<RetentionCatchUpResponse> {
        response::observe(self)
    }

    pub fn activate(
        self,
        key: &'a str,
        expected_active: Option<u64>,
        scope: &'a RetentionManageScope,
    ) -> Result<RetentionWriteReceipt> {
        super::switch::consume_caught_up(self, key, expected_active, scope, false)
    }

    pub fn rollback(
        self,
        key: &'a str,
        expected_active: u64,
        scope: &'a RetentionManageScope,
    ) -> Result<RetentionWriteReceipt> {
        super::switch::consume_caught_up(self, key, Some(expected_active), scope, true)
    }
}

fn conflict() -> Error {
    Error::CodedConflict {
        code: "RETENTION_CATCH_UP_LIFECYCLE".into(),
        message: "retention catch-up target lifecycle or identity changed".into(),
    }
}

#[cfg(test)]
mod tests;
