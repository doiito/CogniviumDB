//! Same owned management plan across external WAL keys and exact-parent CAS.
use super::{EncryptedDatabaseRuntime, Inner, common_ready_head_locked, require_commit_owners};
use crate::engine::{Error, ObjectPolicyLease, Result, instance::DatabaseInstance, object_policy};
use crate::model::IntegrationOperation;
use cognivium_common::SharedMemoryBudget;
use std::sync::{Arc, MutexGuard, TryLockError};

#[derive(Clone, Copy)]
pub(super) enum SecurityWriteKind {
    Management,
    AnchorBinding,
}

impl EncryptedDatabaseRuntime {
    pub(super) fn lock_security_plan(
        &self,
        kind: SecurityWriteKind,
    ) -> Result<MutexGuard<'_, Inner>> {
        self.inner.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => match kind {
                SecurityWriteKind::Management => Error::Backpressure {
                    code: "ENCRYPTED_POLICY_WRITE_BUSY".into(),
                    message: "encrypted policy transaction is busy".into(),
                },
                SecurityWriteKind::AnchorBinding => Error::Backpressure {
                    code: "OBJECT_SECURITY_ANCHOR_WRITE_BUSY".into(),
                    message: "encrypted anchor transaction is busy".into(),
                },
            },
            TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                message: "encrypted database runtime requires authenticated reopen".into(),
            },
        })
    }

    pub(super) fn commit_security_plan<'a>(
        &'a self,
        mut inner: MutexGuard<'a, Inner>,
        owned: object_policy::OwnedPolicyIntegrationRecord,
        policy: Option<ObjectPolicyLease>,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let kind = if matches!(
            owned.record.operation,
            IntegrationOperation::BindObjectSecurityAnchor { .. }
        ) {
            SecurityWriteKind::AnchorBinding
        } else {
            SecurityWriteKind::Management
        };
        let deadline = owned.deadline;
        let original_memory = inner.transaction_memory.clone();
        if !original_memory.charges_to(memory) {
            return Err(Error::CodedConflict {
                code: "ENCRYPTED_SECURITY_PLAN_OWNER".into(),
                message: "encrypted management transaction has a different parent budget".into(),
            });
        }
        let mut prepared = inner.coordinator.prepare_security_commit(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &original_memory,
            owned,
        )?;
        let (resumed, ticket, pressure_error) =
            self.continue_storage_pressure(inner, prepared, || self.lock_security_plan(kind))?;
        inner = resumed;
        prepared = ticket;
        if let Some(error) = pressure_error {
            drop(inner);
            drop(prepared);
            return Err(error);
        }
        let expected_head = prepared.original_head();
        let request = inner
            .replayed
            .wal
            .access()?
            .capture_append_rotation(prepared.payload_bytes())
            .map_err(crate::wal::map_error)?;
        let mut ready = None;
        if let Some(request) = request {
            prepared = prepared.detach_storage(&inner.replayed.storage)?;
            drop(inner);
            ready = Some(
                request
                    .prepare_until(deadline)
                    .and_then(|p| p.authenticate_parent_until(deadline))
                    .map_err(|error| {
                        if matches!(
                            error.code.as_str(),
                            "IO_ADMISSION_TIMEOUT" | "DEADLINE_EXCEEDED"
                        ) && deadline.check().is_err()
                        {
                            Error::DeadlineExceeded
                        } else {
                            crate::wal::map_error(error)
                        }
                    })?,
            );
            inner = self.lock_security_plan(kind)?;
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let head = common_ready_head_locked(&inner)?;
        require_commit_owners(&inner)?;
        if head != expected_head || !inner.transaction_memory.shares_account(&original_memory) {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_SECURITY_PLAN_STALE".into(),
                message: "encrypted management original commit parent or account changed".into(),
            });
        }
        if let Some(policy) = &policy {
            // Recheck the same already-authorized decision, not a new evaluator.
            policy.verify_owner(instance, memory)?;
            policy.verify_current_state(&inner.replayed.state)?;
        }
        if matches!(kind, SecurityWriteKind::AnchorBinding) {
            if policy.is_none() {
                return Err(Error::Forbidden);
            }
            object_policy::require_unbound_anchor(
                &inner.replayed.state.object_policies,
                prepared.tenant(),
            )?;
        }
        if let Some(ready) = ready {
            prepared = prepared.reattach_storage(&inner.replayed.storage, ready)?;
        }
        self.finish_storage_commit(inner, |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            coordinator.commit_prepared_security(
                &mut *replayed.wal.access()?,
                &replayed.storage,
                &mut replayed.state,
                active,
                prepared,
            )
        })
    }
}
