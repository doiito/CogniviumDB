//! Move the original preflight envelope outside Engine before owning its slot.
use super::*;
use crate::engine::retention_runtime::{
    CertifiedExistingRetentionSwitch, DurableRetentionSwitch, OwnedRetentionSwitchAdmission,
    PreparedExistingSwitchCandidate, RetentionSwitchTicket, RetiredRetentionSwitch,
};

pub(in crate::engine::encrypted_index_commit) struct ExistingSwitchAdmission {
    pub(super) binding: RetentionBinding,
    pub(super) ticket: RetentionSwitchTicket,
}

enum Responsibility {
    Prepared(OwnedRetentionSwitchAdmission),
    Durable(DurableRetentionSwitch),
    Consumed,
}
#[must_use]
pub(in crate::engine) struct ExistingSwitchDuty {
    responsibility: Responsibility,
    // The actual original authority pin and status/fees outlive slot cleanup.
    _original: DeltaAdmission,
}

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine::encrypted_index_commit) fn specialize_existing_switch(
        &self,
        original: RetentionAdmission,
        state: &State,
        storage: &LocalStorage,
        memory: &SharedMemoryBudget,
        record: &DurableRecord,
        candidate: &PreparedExistingSwitchCandidate,
        deadline: Deadline,
        owner: &mut Option<ExistingSwitchDuty>,
    ) -> Result<RetentionAdmission> {
        self.require_healthy()?;
        candidate.require_record(record)?;
        let RetentionAdmission::Delta(original) = original else {
            return Err(stale());
        };
        let binding = self.retention.as_ref().ok_or_else(missing_owner)?;
        if owner.is_some()
            || original.prepared.is_some()
            || original.durable.is_some()
            || !binding.same(&original.binding)
            || !binding.transaction.shares_account(memory)
            || !std::ptr::eq(storage, binding.source.as_ref())
        {
            return Err(stale());
        }
        let visibility = self
            .retention_switch_visibility
            .as_ref()
            .ok_or_else(missing_owner)?;
        let (slot, ticket) = binding.runtime.prepare_owned_switch(
            &state.catalog.retention_catalog,
            record,
            visibility.clone(),
            memory,
            deadline,
        )?;
        let binding = original.binding.clone();
        *owner = Some(ExistingSwitchDuty {
            responsibility: Responsibility::Prepared(slot),
            _original: original,
        });
        Ok(RetentionAdmission::ExistingSwitch(
            ExistingSwitchAdmission { binding, ticket },
        ))
    }

    pub(in crate::engine) fn complete_existing_retention_switch(
        &self,
        visibility: RetentionSwitchVisibilityPermit,
        runtime: &Arc<ActiveRetentionRuntime>,
        source: &LocalStorage,
        transaction: &SharedMemoryBudget,
        state: &State,
    ) -> Result<()> {
        self.require_durable_retention_switch(&visibility)?;
        let binding = self.retention.as_ref().ok_or_else(missing_owner)?;
        if !Arc::ptr_eq(runtime, &binding.runtime)
            || !std::ptr::eq(source, binding.source.as_ref())
            || !transaction.shares_account(&binding.transaction)
            || source.head().map_err(storage_error)?.0 != state.commit_seq
        {
            return Err(stale());
        }
        runtime.require_installed_current(
            &state.catalog.retention_catalog,
            CommitSeq(state.commit_seq),
        )?;
        visibility.acknowledge(self)
    }
}

impl ExistingSwitchDuty {
    pub(in crate::engine::encrypted_index_commit) fn bind_original_epoch(
        &self,
        permit: &RetentionSwitchVisibilityPermit,
    ) -> Result<()> {
        let Responsibility::Prepared(slot) = &self.responsibility else {
            return Err(stale());
        };
        slot.bind_original_epoch(permit)
    }
    pub(in crate::engine::encrypted_index_commit) fn accept_actual_append(
        &mut self,
        receipt: OriginalRetentionSwitchAppend,
    ) -> Result<()> {
        let Responsibility::Prepared(slot) =
            std::mem::replace(&mut self.responsibility, Responsibility::Consumed)
        else {
            return Err(stale());
        };
        self.responsibility = Responsibility::Durable(slot.into_durable(receipt)?);
        Ok(())
    }
    pub(in crate::engine) fn install(
        &mut self,
        certified: &mut Option<CertifiedExistingRetentionSwitch>,
    ) -> Result<RetiredRetentionSwitch> {
        let Responsibility::Durable(slot) = &mut self.responsibility else {
            return Err(stale());
        };
        slot.install(certified)
    }
}
