//! Lifecycle's move-only original record and its distinct final contract.
use super::index_plan::{IndexCommitOwner, OwnedIndexRecord};
use super::*;
use std::marker::PhantomData;

pub(in crate::engine) struct IndexTransitionContract;
pub(in crate::engine) struct TransitionPrepared<O> {
    swap: Option<PreparedActiveSwap>,
    // The original capture admission outlives its prepared consumer.
    original: O,
}
pub(in crate::engine) type PreparedIndexTransitionCommit<O> = PreparedCommit<
    IndexTransitionContract,
    Option<Deadline>,
    IndexCommitOwner<TransitionPrepared<O>>,
>;

impl<O> PreparedIndexTransitionCommit<O> {
    pub(in crate::engine) fn original_transition_plan(&self) -> &O {
        &self._planning.native.original
    }
}

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_index_transition_commit<O>(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        active: &EncryptedActiveIndexSet,
        record: DurableRecord,
        swap: PreparedActiveSwap,
        original: O,
        envelope: IndexCommitEnvelope,
    ) -> Result<PreparedIndexTransitionCommit<O>> {
        let owned = envelope.bind(
            record,
            TransitionPrepared {
                swap: Some(swap),
                original,
            },
        );
        owned.validate_envelope()?;
        let integration = integration_record(&owned.record)?;
        let (activation, lifecycle) = transition_payload(state, integration)?;
        active.validate_prepared_swap(
            state,
            &activation,
            lifecycle,
            owned
                .owner
                .native
                .swap
                .as_ref()
                .expect("owned active preparation"),
        )?;
        let mut admission = self.prepare_record(
            wal,
            storage,
            state,
            owned.account(),
            &owned.record,
            |integration| {
                let (current, current_lifecycle) = transition_payload(state, integration)?;
                if current != activation || current_lifecycle != lifecycle {
                    return Err(Error::Conflict(
                        "Index lifecycle changed during original admission".into(),
                    ));
                }
                Ok(())
            },
        )?;
        // This is paired with capture_append_rotation before the final entry,
        // never a substitute for preparing a required rotation.
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: None,
        };
        let tenant = integration.tenant_id.clone();
        let idempotency_key = integration.idempotency_key.clone();
        let OwnedIndexRecord { record, owner } = owned;
        Ok(PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            deadline: None,
            _contract: PhantomData,
            _planning: owner,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_index_transition_ticket<O>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &mut EncryptedActiveIndexSet,
        original_memory: &SharedMemoryBudget,
        prepared: PreparedIndexTransitionCommit<O>,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        let (tenant, key, digest) = prepared.index_request_identity()?;
        if let Some(response) = self.replay_for_request(state, tenant, key, digest)? {
            return Ok(response);
        }
        let expected = prepared.original_head();
        if !prepared
            .original_index_account()
            .shares_account(original_memory)
            || state.commit_seq != expected
            || wal.head() != expected
            || storage.head().map_err(storage_error)?.0 != expected
        {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_INDEX_COMMIT_STALE".into(),
                message: "Index lifecycle original account or commit parent changed".into(),
            });
        }
        let integration = integration_record(&prepared.record)?;
        let (activation, lifecycle) = transition_payload(state, integration)?;
        active.validate_prepared_swap(
            state,
            &activation,
            lifecycle,
            prepared
                ._planning
                .native
                .swap
                .as_ref()
                .expect("owned active preparation"),
        )?;
        // Declared before all moved consumers, retaining the original native
        // capture and envelope fees through commit, error and active install.
        let mut planning = prepared._planning;
        let PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        let commit_seq = admission.commit_seq;
        let swap = planning
            .native
            .swap
            .take()
            .expect("owned active preparation");
        self.commit_admission(wal, storage, state, admission, record, fault)?;
        active.install_swap(state, swap).map_err(|error| {
            self.fence(
                "ENCRYPTED_INDEX_ACTIVE_SWAP",
                format!("durable encrypted index transition awaits reopen: {error}"),
            )
        })?;
        self.synchronize_active(state, active, commit_seq)?;
        self.integration_response(state, tenant, idempotency_key)
    }
}
