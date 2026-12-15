//! The six governance producers have one distinct final commit contract.
use super::*;
use crate::engine::governance_memory::{self, OwnedGovernanceRecord};
use std::{marker::PhantomData, ops::ControlFlow};

#[cfg(test)]
mod drop_probe;
#[cfg(test)]
pub(in crate::engine) use drop_probe::{GovernanceDropProbe, GovernanceDropScope};
#[cfg(test)]
mod clock_probe;
#[cfg(test)]
pub(in crate::engine) use clock_probe::{GovernanceClockProbe, GovernanceClockScope};

pub(in crate::engine) struct GovernanceContract;
pub(in crate::engine) type PreparedGovernanceCommit = PreparedCommit<GovernanceContract>;

impl EncryptedCommitCoordinator {
    pub(in crate::engine) fn prepare_governance_commit(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedGovernanceRecord,
    ) -> Result<ControlFlow<ManagementResponse, PreparedGovernanceCommit>> {
        let parts = owned.into_parts();
        let mut planning = parts.2;
        let record = parts.0;
        let deadline = parts.1;
        self.require_healthy()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        validate_management_envelope(&record)?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        // Preserve the original coordinator replay boundary, including actual
        // cached response sizing; native callers also replay under this guard.
        if let Some(cached) = state
            .knowledge
            .management_idempotency
            .get(&(tenant.clone(), idempotency_key.clone()))
        {
            return Ok(ControlFlow::Break(
                governance_memory::clone_replay_response(&mut planning, state, &tenant, cached)?,
            ));
        }
        hook_rules::validate_management_outbox_route(state, &record)?;
        let record = DurableRecord::Management(Box::new(record));
        let mut admission = self.prepare_durable(wal, storage, state, memory, &record)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: Some(deadline),
        };
        Ok(ControlFlow::Continue(PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            deadline,
            _contract: PhantomData,
            _planning: planning,
        }))
    }

    pub(in crate::engine) fn commit_prepared_governance(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedGovernanceCommit,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        self.require_healthy()?;
        let persisted = matches!(prepared.admission.wal_append, WalAppend::Persisted(_));
        // A successful physical append must reach its original typed apply
        // even when the caller endpoint expired during the final WAL sync.
        if !persisted {
            prepared
                .deadline
                .check()
                .map_err(|_| Error::DeadlineExceeded)?;
        }
        let expected = prepared.original_head();
        if state.commit_seq != expected
            || wal.head()
                != if persisted {
                    prepared.admission.commit_seq
                } else {
                    expected
                }
            || storage.head().map_err(storage_error)?.0 != expected
        {
            if persisted {
                return Err(self.fence(
                    "ENCRYPTED_GOVERNANCE_APPLY_PARENT",
                    "durable governance parent changed before logical publication",
                ));
            }
            return Err(Error::Backpressure {
                code: "ENCRYPTED_GOVERNANCE_PLAN_STALE".into(),
                message: "encrypted governance original commit parent changed".into(),
            });
        }
        // Hold the original fee beyond all candidate, payload and record data.
        let _planning = prepared._planning;
        let PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        let commit_seq = admission.commit_seq;
        self.commit_admission(wal, storage, state, admission, record, fault)?;
        self.synchronize_active(state, active, commit_seq)?;
        state
            .knowledge
            .management_idempotency
            .get(&(tenant, idempotency_key))
            .cloned()
            .ok_or_else(|| {
                self.fence(
                    "ENCRYPTED_MANAGEMENT_RESPONSE_MISSING",
                    "durable encrypted management response is absent after apply",
                )
            })
    }
}

impl PreparedGovernanceCommit {
    /// Keep governance's typed final contract; only persist its already
    /// admitted original record under the original exclusive physical owner.
    pub(in crate::engine) fn persist_original_wal(
        &mut self,
        wal: &mut EncryptedWalRuntime,
    ) -> Result<()> {
        self.persist_wal_admission(
            wal,
            "governance candidate is not admitted for original WAL I/O",
        )
    }
}
