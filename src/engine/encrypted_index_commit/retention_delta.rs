//! Original Active owner across typed preparation, physical WAL and unlocked tail.
use super::*;
use crate::engine::authority::AuthorityReadSnapshot;
use crate::engine::retention_runtime::{
    ActiveRetentionRuntime, CertifiedRetentionCommit, DurableRetentionCommit,
    OwnedRetentionCommitAdmission, RetentionCommitSync, runtime_error,
};
use cognivium_retention_catalog::RetentionCatalog;
use std::sync::atomic::{AtomicBool, Ordering};
mod switch;
use switch::ExistingSwitchAdmission;
pub(in crate::engine) use switch::ExistingSwitchDuty;

#[derive(Debug, Clone)]
pub(super) struct RetentionBinding {
    runtime: Arc<ActiveRetentionRuntime>,
    source: Arc<LocalStorage>,
    transaction: SharedMemoryBudget,
}

struct TailStatus {
    fenced: AtomicBool,
    // Last Arc sponsors all fixed responsibility metadata through final Drop.
    _memory: MemoryReservation,
}

pub(super) enum RetentionAdmission {
    Delta(DeltaAdmission),
    ExistingSwitch(ExistingSwitchAdmission),
}

pub(super) struct DeltaAdmission {
    binding: RetentionBinding,
    before: Option<Box<dyn AuthorityReadSnapshot>>,
    maximum_payload: usize,
    prepared: Option<OwnedRetentionCommitAdmission>,
    durable: Option<DurableRetentionCommit>,
    status: Arc<TailStatus>,
}

pub(super) struct PendingRetention {
    binding: RetentionBinding,
    seq: CommitSeq,
    certified: Option<CertifiedRetentionCommit>,
    status: Arc<TailStatus>,
}

impl std::fmt::Debug for PendingRetention {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingRetention")
            .field("seq", &self.seq)
            .finish_non_exhaustive()
    }
}

pub(in crate::engine) struct RetentionTail {
    binding: RetentionBinding,
    seq: CommitSeq,
    certified: Option<CertifiedRetentionCommit>,
    transferred: bool,
    status: Arc<TailStatus>,
}

pub(in crate::engine) struct VerifiedRetentionTail {
    binding: RetentionBinding,
    seq: CommitSeq,
    acknowledged: bool,
    status: Arc<TailStatus>,
}

impl EncryptedCommitCoordinator {
    pub(in crate::engine) fn complete_first_retention_binding(
        &mut self,
        visibility: RetentionSwitchVisibilityPermit,
        runtime: Arc<ActiveRetentionRuntime>,
        source: Arc<LocalStorage>,
        transaction: SharedMemoryBudget,
        state: &State,
    ) -> Result<()> {
        self.require_durable_retention_switch(&visibility)?;
        if self.retention.is_some() || source.head().map_err(storage_error)?.0 != state.commit_seq {
            return Err(stale());
        }
        runtime.require_installed_current(
            &state.catalog.retention_catalog,
            CommitSeq(state.commit_seq),
        )?;
        self.retention = Some(RetentionBinding {
            runtime,
            source,
            transaction,
        });
        visibility.acknowledge(self)
    }

    #[cfg(test)]
    pub(in crate::engine) fn clear_retention_for_test(&mut self) {
        self.retention.take();
    }

    pub(in crate::engine) fn with_retention(
        mut self,
        runtime: Option<Arc<ActiveRetentionRuntime>>,
        source: Arc<LocalStorage>,
        transaction: SharedMemoryBudget,
    ) -> Self {
        self.retention = runtime.map(|runtime| RetentionBinding {
            runtime,
            source,
            transaction,
        });
        self
    }

    pub(super) fn prepare_retention_admission(
        &self,
        storage: &LocalStorage,
        state: &State,
        record: &DurableRecord,
        before: Box<dyn AuthorityReadSnapshot>,
        memory: &SharedMemoryBudget,
        maximum_payload: usize,
    ) -> Result<Option<RetentionAdmission>> {
        if state
            .catalog
            .retention_catalog
            .read_status()
            .map_err(runtime_error)?
            .active_generation
            .is_none()
        {
            return Ok(None);
        }
        let binding = self.retention.as_ref().ok_or_else(missing_owner)?;
        if !binding.transaction.shares_account(memory)
            || !std::ptr::eq(storage, binding.source.as_ref())
        {
            return Err(stale());
        }
        binding.runtime.require_installed_current(
            &state.catalog.retention_catalog,
            CommitSeq(record.commit_seq() - 1),
        )?;
        // Include every fixed owner/envelope and Arc header before construction.
        let bytes = size_of::<RetentionAdmission>()
            + size_of::<PendingRetention>()
            + size_of::<RetentionTail>()
            + size_of::<VerifiedRetentionTail>()
            + size_of::<TailStatus>()
            + 16 * size_of::<usize>()
            + 1024;
        let memory = memory.reserve(bytes).map_err(storage_error)?;
        Ok(Some(RetentionAdmission::Delta(DeltaAdmission {
            binding: binding.clone(),
            before: Some(before),
            maximum_payload,
            prepared: None,
            durable: None,
            status: Arc::new(TailStatus {
                fenced: AtomicBool::new(false),
                _memory: memory,
            }),
        })))
    }

    pub(in crate::engine) fn validate_retention_before_wal<C, D, O>(
        &self,
        prepared: &PreparedCommit<C, D, O>,
        storage: &LocalStorage,
        state: &State,
    ) -> Result<()> {
        self.require_healthy()?;
        self.validate_retention_admission(&prepared.admission, &prepared.record, storage, state)
    }

    pub(in crate::engine) fn require_retention_current(
        &self,
        state: &State,
        storage: &LocalStorage,
    ) -> Result<()> {
        if state
            .catalog
            .retention_catalog
            .read_status()
            .map_err(runtime_error)?
            .active_generation
            .is_none()
        {
            return Ok(());
        }
        let binding = self.retention.as_ref().ok_or_else(missing_owner)?;
        if !std::ptr::eq(storage, binding.source.as_ref()) {
            return Err(stale());
        }
        binding.runtime.require_installed_current(
            &state.catalog.retention_catalog,
            CommitSeq(state.commit_seq),
        )
    }

    pub(super) fn validate_retention_admission(
        &self,
        admission: &Admission,
        record: &DurableRecord,
        storage: &LocalStorage,
        state: &State,
    ) -> Result<()> {
        let active = state
            .catalog
            .retention_catalog
            .read_status()
            .map_err(runtime_error)?
            .active_generation
            .is_some();
        match (&admission.retention_delta, &self.retention) {
            (None, _) if !active => Ok(()),
            (Some(RetentionAdmission::Delta(delta)), Some(binding)) if active => {
                if !delta.binding.same(binding) || !std::ptr::eq(storage, binding.source.as_ref()) {
                    return Err(stale());
                }
                if let Some(prepared) = &delta.prepared {
                    prepared.require_current(
                        &binding.runtime,
                        &state.catalog.retention_catalog,
                        CommitSeq(state.commit_seq),
                        record,
                    )
                } else if delta.durable.is_some()
                    && matches!(admission.wal_append, WalAppend::Persisted(_))
                {
                    binding.runtime.require_installed_current(
                        &state.catalog.retention_catalog,
                        CommitSeq(state.commit_seq),
                    )
                } else {
                    Err(missing_owner())
                }
            }
            (Some(RetentionAdmission::ExistingSwitch(switch)), Some(binding)) if active => {
                if !switch.binding.same(binding) || !std::ptr::eq(storage, binding.source.as_ref())
                {
                    return Err(stale());
                }
                switch.ticket.require_current(
                    &binding.runtime,
                    &state.catalog.retention_catalog,
                    CommitSeq(state.commit_seq),
                    record,
                )
            }
            _ => Err(missing_owner()),
        }
    }

    pub(super) fn require_retention_tail_idle(&self) -> Result<()> {
        match &self.retention_pending {
            Some(pending) if pending.status.fenced.load(Ordering::Acquire) => Err(tail_fenced()),
            Some(_) => Err(Error::Backpressure {
                code: "ENCRYPTED_RETENTION_COMMIT_PENDING".into(),
                message: "original durable commit is verifying its Active Retention projection"
                    .into(),
            }),
            None => Ok(()),
        }
    }

    pub(super) fn retention_tail_fenced(&self) -> bool {
        self.retention_pending
            .as_ref()
            .is_some_and(|p| p.status.fenced.load(Ordering::Acquire))
    }

    /// Leave the same pending identity installed until the verified tail rejoins.
    pub(in crate::engine) fn take_retention_tail(&mut self) -> Result<Option<RetentionTail>> {
        let Some(pending) = &mut self.retention_pending else {
            return Ok(None);
        };
        let certified = pending.certified.take().ok_or_else(tail_fenced)?;
        Ok(Some(RetentionTail {
            binding: pending.binding.clone(),
            seq: pending.seq,
            certified: Some(certified),
            transferred: false,
            status: pending.status.clone(),
        }))
    }

    pub(in crate::engine) fn finish_retention_tail(
        &mut self,
        mut verified: VerifiedRetentionTail,
        storage: &LocalStorage,
        state: &State,
        wal_head: u64,
    ) -> Result<()> {
        let pending = self.retention_pending.as_ref().ok_or_else(tail_fenced)?;
        let binding = self.retention.as_ref().ok_or_else(missing_owner)?;
        if self.fenced
            || verified.status.fenced.load(Ordering::Acquire)
            || !Arc::ptr_eq(&pending.status, &verified.status)
            || !pending.binding.same(&verified.binding)
            || !binding.same(&verified.binding)
            || !std::ptr::eq(storage, binding.source.as_ref())
            || pending.seq != verified.seq
            || state.commit_seq != verified.seq.0
            || wal_head != verified.seq.0
            || storage.head().map_err(storage_error)? != verified.seq
        {
            return Err(tail_fenced());
        }
        binding
            .runtime
            .require_installed_current(&state.catalog.retention_catalog, verified.seq)?;
        verified.acknowledged = true;
        self.retention_pending.take();
        Ok(())
    }
}

impl RetentionBinding {
    fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.runtime, &other.runtime)
            && Arc::ptr_eq(&self.source, &other.source)
            && self.transaction.shares_account(&other.transaction)
    }
    fn fence(&self, status: &TailStatus) {
        status.fenced.store(true, Ordering::Release);
        let _ = self.runtime.fence(&tail_fenced());
    }
}

impl<C, D: Copy + Into<Option<Deadline>>, O> PreparedCommit<C, D, O> {
    pub(in crate::engine) fn needs_retention_prepare(&self) -> bool {
        self.admission
            .retention_delta
            .as_ref()
            .and_then(RetentionAdmission::as_delta)
            .is_some_and(|d| d.prepared.is_none() && d.durable.is_none())
    }

    /// No Engine guard. Release the actual Storage permit before any point/KMS
    /// callback and reattach that same paid candidate without altering WAL mode.
    pub(in crate::engine) fn prepare_retention_delta(
        &mut self,
        storage: &LocalStorage,
    ) -> Result<()> {
        if !self.needs_retention_prepare() {
            return Ok(());
        }
        let current = std::mem::replace(&mut self.admission.storage, PreparedStorage::Refused);
        self.admission.storage = current.detach(storage, self.deadline.into())?;
        let delta = self
            .admission
            .retention_delta
            .as_mut()
            .and_then(RetentionAdmission::as_delta_mut)
            .expect("checked Active duty");
        if !std::ptr::eq(storage, delta.binding.source.as_ref()) {
            return Err(stale());
        }
        let before = delta.before.take().ok_or_else(missing_owner)?;
        delta.prepared = Some(
            delta
                .binding
                .runtime
                .prepare_owned_commit(
                    &self.record,
                    before,
                    || delta.maximum_payload,
                    self.deadline.into(),
                )?
                .ok_or_else(missing_owner)?,
        );
        let current = std::mem::replace(&mut self.admission.storage, PreparedStorage::Refused);
        self.admission.storage = current.reattach(storage, self.deadline.into())?;
        Ok(())
    }
}

impl RetentionAdmission {
    fn as_delta(&self) -> Option<&DeltaAdmission> {
        match self {
            Self::Delta(value) => Some(value),
            Self::ExistingSwitch(_) => None,
        }
    }
    fn as_delta_mut(&mut self) -> Option<&mut DeltaAdmission> {
        match self {
            Self::Delta(value) => Some(value),
            Self::ExistingSwitch(_) => None,
        }
    }
    pub(super) fn require_prepared(&self) -> Result<()> {
        match self {
            Self::Delta(value) => value.require_prepared(),
            Self::ExistingSwitch(_) => Err(missing_owner()),
        }
    }
    pub(super) fn mark_durable(&mut self, record: &DurableRecord) -> Result<()> {
        match self {
            Self::Delta(value) => value.mark_durable(record),
            Self::ExistingSwitch(value) => value.ticket.require_durable_record(record),
        }
    }
    pub(super) fn certify(
        self,
        catalog: &RetentionCatalog,
        seq: CommitSeq,
    ) -> Result<Option<PendingRetention>> {
        match self {
            Self::Delta(value) => value.certify(catalog, seq).map(Some),
            Self::ExistingSwitch(value) => {
                value.ticket.require_applied(catalog, seq)?;
                Ok(None)
            }
        }
    }
}

impl DeltaAdmission {
    pub(super) fn require_prepared(&self) -> Result<()> {
        if self.prepared.is_some() && self.durable.is_none() {
            Ok(())
        } else {
            Err(missing_owner())
        }
    }
    pub(super) fn mark_durable(&mut self, record: &DurableRecord) -> Result<()> {
        if self.durable.is_some() {
            return Ok(());
        }
        let prepared = self.prepared.take().ok_or_else(missing_owner)?;
        match prepared.into_durable(record) {
            Ok(durable) => {
                self.durable = Some(durable);
                Ok(())
            }
            Err(error) => {
                self.binding.fence(&self.status);
                Err(error)
            }
        }
    }
    pub(super) fn certify(
        mut self,
        catalog: &RetentionCatalog,
        seq: CommitSeq,
    ) -> Result<PendingRetention> {
        let durable = self.durable.take().ok_or_else(missing_owner)?;
        let certified = durable.certify(catalog, seq)?;
        Ok(PendingRetention {
            binding: self.binding,
            seq,
            certified: Some(certified),
            status: self.status,
        })
    }
}

impl RetentionTail {
    pub(in crate::engine) fn finish(mut self) -> Result<VerifiedRetentionTail> {
        let certified = self.certified.take().ok_or_else(tail_fenced)?;
        if !matches!(
            certified.finish(self.binding.source.as_ref())?,
            RetentionCommitSync::Applied
        ) {
            return Err(tail_fenced());
        }
        self.transferred = true;
        Ok(VerifiedRetentionTail {
            binding: self.binding.clone(),
            seq: self.seq,
            acknowledged: false,
            status: self.status.clone(),
        })
    }
}
impl Drop for RetentionTail {
    fn drop(&mut self) {
        if !self.transferred {
            self.binding.fence(&self.status);
        }
    }
}
impl Drop for VerifiedRetentionTail {
    fn drop(&mut self) {
        if !self.acknowledged {
            self.binding.fence(&self.status);
        }
    }
}

fn missing_owner() -> Error {
    Error::RecoveryRequired {
        code: "ENCRYPTED_RETENTION_RUNTIME_UNAVAILABLE".into(),
        message: "encrypted Active commit requires its original prepared Retention owner".into(),
    }
}
fn stale() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_RETENTION_COMMIT_STALE".into(),
        message: "original encrypted Active Retention source or account changed".into(),
    }
}
fn tail_fenced() -> Error {
    Error::RecoveryRequired {
        code: "ENCRYPTED_RETENTION_COMMIT_FENCED".into(),
        message: "durable Active Retention projection requires authenticated reopen".into(),
    }
}
