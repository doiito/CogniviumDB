//! Native ingest's original owned plan and its final durable boundary.
use super::*;
use crate::engine::knowledge::OwnedKnowledgeRecord;
use std::marker::PhantomData;

impl EncryptedCommitCoordinator {
    pub(in crate::engine) fn prepare_knowledge_commit<D: Copy + Into<Option<Deadline>>>(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedKnowledgeRecord<D>,
    ) -> Result<PreparedKnowledgeCommit<D>> {
        let parts = owned.into_parts();
        let planning = parts.2;
        let record = parts.0;
        let deadline = parts.1;
        self.require_healthy()?;
        if let Some(deadline) = deadline.into() {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        }
        crate::engine::hook_rules::validate_knowledge_promotion_with_predecessor(
            state,
            &record,
            planning.predecessor(),
        )?;
        let tenant = record.observation.tenant_id.clone();
        let idempotency_key = record.observation.idempotency_key.clone();
        if record.audit.tenant_id != tenant
            || record.audit.commit_seq != record.commit_seq
            || record.outbox.as_ref().is_some_and(|outbox| {
                outbox.tenant_id != tenant || outbox.commit_seq != record.commit_seq
            })
        {
            return Err(Error::InvalidInput(
                "encrypted knowledge record audit/outbox identity differs".into(),
            ));
        }
        let record = DurableRecord::Knowledge(Box::new(record));
        let mut admission = self.prepare_durable_at_deadline(
            wal_owner,
            storage,
            state,
            memory,
            &record,
            deadline.into(),
        )?;
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: deadline.into(),
        };
        Ok(PreparedKnowledgeCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            deadline,
            _contract: PhantomData,
            _planning: planning,
        })
    }

    pub(in crate::engine) fn commit_prepared_knowledge<D: Copy + Into<Option<Deadline>>>(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedKnowledgeCommit<D>,
        fault: CommitFault,
    ) -> Result<IngestResponse> {
        self.require_healthy()?;
        let persisted = matches!(prepared.admission.wal_append, WalAppend::Persisted(_));
        // A durable result must reach the original apply/fence boundary even
        // if the caller's original endpoint expired during physical I/O.
        if !persisted && let Some(deadline) = prepared.deadline.into() {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        }
        let expected = prepared.original_head();
        if state.commit_seq != expected
            || wal_owner.head()
                != if persisted {
                    prepared.admission.commit_seq
                } else {
                    expected
                }
            || storage.head().map_err(storage_error)?.0 != expected
        {
            if persisted {
                return Err(self.fence(
                    "ENCRYPTED_KNOWLEDGE_APPLY_PARENT",
                    "durable knowledge parent changed before logical publication",
                ));
            }
            return Err(Error::Backpressure {
                code: "ENCRYPTED_KNOWLEDGE_PLAN_STALE".into(),
                message: "encrypted knowledge original commit parent changed".into(),
            });
        }
        // Hold the original planning charge until all admission data is gone.
        let _planning = prepared._planning;
        let prepared::PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        let commit_seq = admission.commit_seq;
        self.commit_admission_with_context(
            wal_owner,
            storage,
            state,
            admission,
            CommitApplyContext {
                record,
                knowledge_predecessor: _planning.predecessor(),
                retention: None,
            },
            fault,
        )?;
        self.synchronize_active(state, active, commit_seq)?;
        state
            .knowledge
            .idempotency
            .get(&(tenant, idempotency_key))
            .cloned()
            .ok_or_else(|| {
                self.fence(
                    "ENCRYPTED_KNOWLEDGE_RESPONSE_MISSING",
                    "durable encrypted knowledge response is absent after apply",
                )
            })
    }
}

impl<D: Copy + Into<Option<Deadline>>> PreparedKnowledgeCommit<D> {
    /// Native knowledge retains its own typed persistence entry. Root first
    /// owns the final original parent and exclusive Storage permit.
    pub(in crate::engine) fn persist_original_wal(
        &mut self,
        wal: &mut EncryptedWalRuntime,
    ) -> Result<()> {
        self.persist_wal_admission(
            wal,
            "knowledge candidate is not admitted for original WAL I/O",
        )
    }
}
