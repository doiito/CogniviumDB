//! Native business contracts retain their original data, clock and owner.
use super::*;
use std::marker::PhantomData;

// The common final tail cannot accept Resource, Security or Knowledge tickets.
pub(in crate::engine) struct BusinessContract<K>(PhantomData<K>);
pub(in crate::engine) struct ManagedBusiness;
pub(in crate::engine) struct TtlBusiness;
pub(in crate::engine) type PreparedBusinessCommit<K, O = MemoryReservation> =
    prepared::PreparedCommit<BusinessContract<K>, Deadline, O>;
pub(in crate::engine) type PreparedManagedBusinessCommit<O = MemoryReservation> =
    PreparedBusinessCommit<ManagedBusiness, O>;
pub(in crate::engine) type PreparedTtlBusinessCommit = PreparedBusinessCommit<TtlBusiness>;

pub(in crate::engine) struct OwnedBusinessRecord<O = MemoryReservation> {
    record: IntegrationRecord,
    deadline: Deadline,
    // A rejected whole input destroys its data before refunding its owner.
    planning: Option<O>,
}

impl<O> OwnedBusinessRecord<O> {
    pub(in crate::engine) fn new(
        record: IntegrationRecord,
        planning: Option<O>,
        deadline: Deadline,
    ) -> Self {
        Self {
            record,
            deadline,
            planning,
        }
    }
}

impl EncryptedCommitCoordinator {
    pub(in crate::engine) fn prepare_memory_commit(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedBusinessRecord,
    ) -> Result<PreparedManagedBusinessCommit> {
        self.prepare_business_record(
            wal,
            storage,
            state,
            memory,
            owned,
            encrypted_memory::validate_envelope,
            |_, _| Ok(()),
            false,
            "encrypted Memory commit requires its planning memory owner",
        )
    }

    pub(in crate::engine) fn prepare_memory_feedback_commit(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedBusinessRecord,
    ) -> Result<PreparedManagedBusinessCommit> {
        self.prepare_business_record(
            wal,
            storage,
            state,
            memory,
            owned,
            memory_feedback::validate_feedback_envelope,
            |_, _| Ok(()),
            false,
            "encrypted Memory feedback commit requires its planning memory owner",
        )
    }

    pub(in crate::engine) fn prepare_adjudication_commit(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedBusinessRecord,
    ) -> Result<PreparedManagedBusinessCommit> {
        self.prepare_business_record(
            wal,
            storage,
            state,
            memory,
            owned,
            memory_feedback_adjudication::validate_envelope,
            |state, record| {
                let IntegrationOperation::AdjudicateMemoryFeedback { adjudication } =
                    &record.operation
                else {
                    unreachable!("validated adjudication envelope changed operation");
                };
                memory_feedback_adjudication::validate_transition(
                    state,
                    &record.tenant_id,
                    record.commit_seq,
                    adjudication,
                )
            },
            false,
            "encrypted feedback adjudication commit requires its planning memory owner",
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_consolidation_commit<'a>(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedBusinessRecord<memory_consolidation_memory::MemoryConsolidationAdmission<'a>>,
        expected_subject: &str,
    ) -> Result<
        PreparedManagedBusinessCommit<
            memory_consolidation_memory::MemoryConsolidationAdmission<'a>,
        >,
    > {
        self.prepare_business_record(
            wal,
            storage,
            state,
            memory,
            owned,
            |record| {
                memory_consolidation::validate_consolidation_envelope(record, expected_subject)
            },
            |state, record| {
                let IntegrationOperation::ConsolidateMemory {
                    consolidation,
                    memory: derived,
                } = &record.operation
                else {
                    unreachable!("validated consolidation envelope changed operation");
                };
                memory_consolidation::validate_consolidation_transition(
                    state,
                    &record.tenant_id,
                    record.commit_seq,
                    consolidation,
                    derived,
                )
            },
            true,
            "encrypted Memory consolidation commit requires its planning memory owner",
        )
    }

    pub(in crate::engine) fn prepare_ttl_commit(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        memory: &SharedMemoryBudget,
        owned: OwnedBusinessRecord,
    ) -> Result<PreparedTtlBusinessCommit> {
        self.validate_business_input(
            state,
            &owned,
            memory_ttl::validate_batch_envelope,
            "encrypted Memory TTL commit requires its planning memory owner",
        )?;
        // Preserve the original history capacity reservation before WAL work.
        memory_ttl::prevalidate_expiry_record(state, &owned.record)?;
        self.admit_business_record(wal, storage, state, memory, owned, false)
    }

    pub(in crate::engine) fn prepare_provenance_execution_commit(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedBusinessRecord,
    ) -> Result<PreparedManagedBusinessCommit> {
        self.prepare_business_record(
            wal,
            storage,
            state,
            memory,
            owned,
            provenance_execution::validate_envelope,
            provenance_execution::validate_transition,
            false,
            "encrypted provenance commit requires its planning memory owner",
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_business_record<K, O>(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedBusinessRecord<O>,
        envelope: impl FnOnce(&IntegrationRecord) -> Result<()>,
        transition: impl FnOnce(&State, &IntegrationRecord) -> Result<()>,
        consolidation_prevalidated: bool,
        missing_owner: &'static str,
    ) -> Result<PreparedBusinessCommit<K, O>> {
        self.validate_business_input(state, &owned, envelope, missing_owner)?;
        transition(state, &owned.record)?;
        self.admit_business_record(
            wal,
            storage,
            state,
            memory,
            owned,
            consolidation_prevalidated,
        )
    }

    fn validate_business_input<O>(
        &self,
        state: &State,
        owned: &OwnedBusinessRecord<O>,
        envelope: impl FnOnce(&IntegrationRecord) -> Result<()>,
        missing_owner: &'static str,
    ) -> Result<()> {
        self.require_healthy()?;
        owned
            .deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        // Native replay precedes planning under this same unreleased guard.
        envelope(&owned.record)?;
        hook_rules::validate_record_stamp(state, &owned.record)?;
        hook_rules::validate_business_outbox_route(state, &owned.record)?;
        hook_rules::validate_trigger_audit(state, &owned.record)?;
        if owned.planning.is_none() {
            return Err(Error::InvalidInput(missing_owner.into()));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn admit_business_record<K, O>(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedBusinessRecord<O>,
        consolidation_prevalidated: bool,
    ) -> Result<PreparedBusinessCommit<K, O>> {
        let planning = owned
            .planning
            .expect("original native business owner was checked");
        let admitted_record = owned.record;
        let deadline = owned.deadline;
        let tenant = admitted_record.tenant_id.clone();
        let idempotency_key = admitted_record.idempotency_key.clone();
        let record = DurableRecord::Integration(Box::new(admitted_record));
        let mut admission = self.prepare_durable(wal, storage, state, memory, &record)?;
        admission.consolidation_prevalidated = consolidation_prevalidated;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: Some(deadline),
        };
        Ok(prepared::PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            deadline,
            _contract: PhantomData,
            _planning: planning,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_prepared_business<O>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedManagedBusinessCommit<O>,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.commit_business_tail(
            wal,
            storage,
            state,
            active,
            prepared,
            fault,
            Self::integration_response,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_prepared_ttl(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedTtlBusinessCommit,
        fault: CommitFault,
    ) -> Result<MemoryTtlReapResponse> {
        self.commit_business_tail(
            wal,
            storage,
            state,
            active,
            prepared,
            fault,
            |this, state, tenant, key| {
                state
                    .resource
                    .memory_ttl_idempotency
                    .get(&(tenant, key))
                    .map(|receipt| receipt.response.clone())
                    .ok_or_else(|| {
                        this.fence(
                            "ENCRYPTED_MEMORY_TTL_RESPONSE_MISSING",
                            "durable encrypted Memory TTL receipt is absent after apply",
                        )
                    })
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_business_tail<K, O, R>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedBusinessCommit<K, O>,
        fault: CommitFault,
        response: impl FnOnce(&mut Self, &State, String, String) -> Result<R>,
    ) -> Result<R> {
        self.require_healthy()?;
        let persisted = matches!(prepared.admission.wal_append, WalAppend::Persisted(_));
        // Durable physical work must reach its original typed apply even if
        // the caller endpoint expired during the final WAL synchronization.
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
                    "ENCRYPTED_BUSINESS_APPLY_PARENT",
                    "durable business parent changed before logical publication",
                ));
            }
            return Err(Error::Backpressure {
                code: "ENCRYPTED_BUSINESS_PLAN_STALE".into(),
                message: "encrypted business original commit parent changed".into(),
            });
        }
        let _planning = prepared._planning;
        let prepared::PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        let commit_seq = admission.commit_seq;
        self.commit_admission(wal, storage, state, admission, record, fault)?;
        self.synchronize_active(state, active, commit_seq)?;
        response(self, state, tenant, idempotency_key)
    }
}

impl<K, O> PreparedBusinessCommit<K, O> {
    pub(in crate::engine) fn persist_original_wal(
        &mut self,
        wal: &mut EncryptedWalRuntime,
    ) -> Result<()> {
        self.persist_wal_admission(
            wal,
            "business candidate is not admitted for original WAL I/O",
        )
    }
}
