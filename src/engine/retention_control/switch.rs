//! One attempt, one ledger, one exact durable record. No implicit activation retry.
pub(super) mod admission;
mod commit;

use cognivium_common::{Deadline, MemoryReservation, ResourceBudget};
use cognivium_resource_governor::DeviceIoScopedOperation;
use cognivium_retention_catalog::{RetentionGenerationRecord, RetentionOpenState};
use cognivium_retention_control_api::RetentionSwitchRequest;
use cognivium_types::CommitSeq;

use super::{Database, RetentionManageScope, RetentionWriteReceipt};
use crate::Result;
use crate::engine::retention_runtime::{
    OpenedRetentionCandidate, RetentionCandidateRequest, RetentionOperationPermit,
    RetiredRetentionHandle, open_candidate,
};

struct SwitchSession<'a> {
    db: &'a Database,
    key: &'a str,
    scope: &'a RetentionManageScope,
    request: RetentionSwitchRequest,
    rollback: bool,
    digest: String,
    record: RetentionGenerationRecord,
    head: CommitSeq,
    candidate: Option<OpenedRetentionCandidate>,
    retired: Option<RetiredRetentionHandle>,
    budget: ResourceBudget,
    io: DeviceIoScopedOperation,
    response_memory: Option<MemoryReservation>,
    _metadata: MemoryReservation,
    _permit: RetentionOperationPermit<'a>,
}

enum SwitchStart<'a> {
    Replay(RetentionWriteReceipt),
    Pending(Box<SwitchSession<'a>>),
}

impl SwitchSession<'_> {
    fn prepare(&mut self) -> Result<()> {
        let io = self.io.clone();
        super::build::run_engine(&io, || {
            self.candidate = Some(open_candidate(
                RetentionCandidateRequest {
                    record: &self.record,
                    expected: if self.rollback {
                        RetentionOpenState::Retired
                    } else {
                        RetentionOpenState::Ready
                    },
                    durable_head: self.head,
                    config: self.db.config.retention_runtime,
                },
                &self.db.artifact_store,
                &self.db.storage,
                self.db.retention_runtime.factory_registry(),
                &mut self.budget,
            )?);
            Ok(())
        })
    }
}

pub(super) fn consume_caught_up<'a>(
    caught: super::catch_up::RetentionCaughtUpGeneration<'a>,
    key: &'a str,
    expected_active: Option<u64>,
    scope: &'a RetentionManageScope,
    rollback: bool,
) -> Result<RetentionWriteReceipt> {
    use cognivium_retention_api::RetentionLifecycleState;
    let request = RetentionSwitchRequest {
        generation: caught.session.record.descriptor.generation.0,
        expected_active,
        limits: caught.limits,
    };
    let db = caught.session.db;
    let digest = admission::request_digest(db, "system", key, request, scope, rollback)?;
    if caught.identity != scope.digest
        || caught.session.record.state
            != if rollback {
                RetentionLifecycleState::Retired
            } else {
                RetentionLifecycleState::Ready
            }
    {
        return Err(admission::conflict());
    }
    let super::catch_up::RetentionCaughtUpGeneration {
        candidate, session, ..
    } = caught;
    let super::inspection::InspectionSession {
        record,
        head,
        work,
        io,
        response_memory,
        _metadata,
        _permit,
        ..
    } = session;
    let mut session = SwitchSession {
        db,
        key,
        scope,
        request,
        rollback,
        digest,
        record,
        head,
        candidate: Some(candidate),
        retired: None,
        budget: work,
        io,
        response_memory,
        _metadata,
        _permit,
    };
    session.commit()
}

impl Database {
    pub fn activate_retention_generation(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionSwitchRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<RetentionWriteReceipt> {
        self.switch_retention(tenant, key, *request, scope, caller_deadline, false)
    }

    pub fn rollback_retention_generation(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionSwitchRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<RetentionWriteReceipt> {
        self.switch_retention(tenant, key, *request, scope, caller_deadline, true)
    }

    fn switch_retention(
        &self,
        tenant: &str,
        key: &str,
        request: RetentionSwitchRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
        rollback: bool,
    ) -> Result<RetentionWriteReceipt> {
        match self.begin_retention_switch(tenant, key, request, scope, caller_deadline, rollback)? {
            SwitchStart::Replay(receipt) => Ok(receipt),
            SwitchStart::Pending(mut session) => {
                session.prepare()?;
                session.commit()
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
