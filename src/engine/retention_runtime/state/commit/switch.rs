//! The original Active slot survives until its exact certified replacement.
use super::*;
use crate::engine::encrypted_index_commit::{
    OriginalRetentionSwitchAppend, RetentionSwitchEpoch, RetentionSwitchVisibility,
    RetentionSwitchVisibilityPermit,
};
use crate::engine::retention_runtime::CertifiedExistingRetentionSwitch;
use std::sync::OnceLock;

struct Identity {
    visibility: Arc<RetentionSwitchVisibility>,
    epoch: OnceLock<RetentionSwitchEpoch>,
    receipt: OnceLock<OriginalRetentionSwitchAppend>,
    head: CommitSeq,
    previous: Generation,
    target: Generation,
    digest: [u8; 32],
    deadline: Deadline,
    _memory: MemoryReservation,
}
impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OriginalRetentionSwitchIdentity { authority: opaque }")
    }
}

#[derive(Debug)]
pub(super) struct PreparedSwitchSlot {
    provider: Arc<dyn RetentionMutableProvider>,
    identity: Arc<Identity>,
}

#[must_use]
pub(in crate::engine) struct OwnedRetentionSwitchAdmission {
    runtime: Arc<ActiveRetentionRuntime>,
    identity: Arc<Identity>,
    nonce: u64,
    transferred: bool,
}
#[must_use]
pub(in crate::engine) struct DurableRetentionSwitch {
    runtime: Arc<ActiveRetentionRuntime>,
    identity: Arc<Identity>,
    nonce: u64,
    completed: bool,
}
/// Read qualification only; removing the actual slot invalidates this ticket.
pub(in crate::engine) struct RetentionSwitchTicket {
    runtime: Arc<ActiveRetentionRuntime>,
    identity: Arc<Identity>,
    nonce: u64,
}
#[must_use]
pub(in crate::engine) struct RetiredRetentionSwitch {
    _installed: Option<InstalledRetention>,
    _slot: Option<CommitSlot>,
}

impl ActiveRetentionRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn test_switch_slot(&self) -> Option<(u64, bool)> {
        let state = self.state.read().unwrap();
        state.commit.as_ref().and_then(|slot| match slot.prepared {
            CommitPreparation::Switch(_) => Some((slot.nonce, slot.durable)),
            CommitPreparation::Delta(_) => None,
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_owned_switch(
        self: &Arc<Self>,
        catalog: &RetentionCatalog,
        record: &DurableRecord,
        visibility: Arc<RetentionSwitchVisibility>,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<(OwnedRetentionSwitchAdmission, RetentionSwitchTicket)> {
        deadline.check().map_err(runtime_error)?;
        let DurableRecord::Integration(input) = record else {
            return Err(stale());
        };
        let activation = match &input.operation {
            IntegrationOperation::ActivateRetentionGeneration { activation }
            | IntegrationOperation::RollbackRetentionGeneration { activation } => activation,
            _ => return Err(stale()),
        };
        let previous = activation.previous.ok_or_else(stale)?;
        let head = CommitSeq(input.commit_seq.checked_sub(1).ok_or_else(stale)?);
        if previous == activation.current
            || activation.commit_seq.0 != input.commit_seq
            || activation.verified_through != activation.commit_seq
        {
            return Err(stale());
        }
        self.require_installed_current(catalog, head)?;
        let bytes = size_of::<Identity>()
            + size_of::<CommitSlot>()
            + size_of::<OwnedRetentionSwitchAdmission>()
            + size_of::<DurableRetentionSwitch>()
            + size_of::<RetentionSwitchTicket>()
            + size_of::<RetiredRetentionSwitch>()
            + 128;
        let fee = memory.reserve(bytes).map_err(runtime_error)?;
        let identity = Arc::new(Identity {
            visibility,
            epoch: OnceLock::new(),
            receipt: OnceLock::new(),
            head,
            previous,
            target: activation.current,
            digest: record_digest(record)?,
            deadline,
            _memory: fee,
        });
        let mut state = self.write()?;
        if state.commit.is_some() || state.opening.is_some() {
            return Err(commit_busy());
        }
        let installed = state.installed.as_ref().ok_or_else(stale)?;
        if state.fenced_code.is_some()
            || installed.durable_head != head
            || installed.catalog_record.descriptor.generation != previous
            || installed.provider.watermark().delta_seq != head
            || !catalog
                .matches_active(&installed.catalog_record)
                .map_err(runtime_error)?
        {
            return Err(stale());
        }
        let provider = installed.provider.clone();
        let nonce = state.next_commit.checked_add(1).ok_or_else(stale)?;
        state.next_commit = nonce;
        state.commit = Some(CommitSlot {
            nonce,
            durable: false,
            prepared: CommitPreparation::Switch(PreparedSwitchSlot {
                provider,
                identity: identity.clone(),
            }),
        });
        drop(state);
        Ok((
            OwnedRetentionSwitchAdmission {
                runtime: self.clone(),
                identity: identity.clone(),
                nonce,
                transferred: false,
            },
            RetentionSwitchTicket {
                runtime: self.clone(),
                identity,
                nonce,
            },
        ))
    }
}

impl OwnedRetentionSwitchAdmission {
    pub(in crate::engine) fn bind_original_epoch(
        &self,
        permit: &RetentionSwitchVisibilityPermit,
    ) -> Result<()> {
        let state = self.runtime.read()?;
        require_slot(&state, &self.identity, self.nonce, false)?;
        self.identity.deadline.check().map_err(runtime_error)?;
        let epoch = permit.capture_slot_epoch(&self.identity.visibility)?;
        self.identity.epoch.set(epoch).map_err(|_| stale())
    }

    pub(in crate::engine) fn into_durable(
        mut self,
        receipt: OriginalRetentionSwitchAppend,
    ) -> Result<DurableRetentionSwitch> {
        let mut state = self.runtime.write()?;
        require_slot(&state, &self.identity, self.nonce, false)?;
        let epoch = self.identity.epoch.get().ok_or_else(stale)?;
        receipt.require_original(
            &self.identity.visibility,
            epoch,
            self.identity.next()?,
            self.identity.digest,
        )?;
        self.identity.receipt.set(receipt).map_err(|_| stale())?;
        state.commit.as_mut().ok_or_else(stale)?.durable = true;
        self.transferred = true;
        Ok(DurableRetentionSwitch {
            runtime: self.runtime.clone(),
            identity: self.identity.clone(),
            nonce: self.nonce,
            completed: false,
        })
    }
}

impl RetentionSwitchTicket {
    pub(in crate::engine) fn require_current(
        &self,
        runtime: &Arc<ActiveRetentionRuntime>,
        catalog: &RetentionCatalog,
        head: CommitSeq,
        record: &DurableRecord,
    ) -> Result<()> {
        if !Arc::ptr_eq(runtime, &self.runtime)
            || head != self.identity.head
            || record.commit_seq() != self.identity.next()?.0
            || record_digest(record)? != self.identity.digest
        {
            return Err(stale());
        }
        let state = self.runtime.read()?;
        let slot = state.commit.as_ref().ok_or_else(stale)?;
        require_slot(&state, &self.identity, self.nonce, slot.durable)?;
        let installed = state.installed.as_ref().ok_or_else(stale)?;
        if !catalog
            .matches_active(&installed.catalog_record)
            .map_err(runtime_error)?
        {
            return Err(stale());
        }
        if slot.durable {
            self.identity.require_durable()
        } else {
            self.identity.deadline.check().map_err(runtime_error)?;
            if let Some(epoch) = self.identity.epoch.get() {
                epoch.require_unwritten()?;
            }
            Ok(())
        }
    }

    pub(in crate::engine) fn require_durable_record(&self, record: &DurableRecord) -> Result<()> {
        if record_digest(record)? != self.identity.digest
            || record.commit_seq() != self.identity.next()?.0
        {
            return Err(stale());
        }
        let state = self.runtime.read()?;
        require_slot(&state, &self.identity, self.nonce, true)?;
        self.identity.require_durable()
    }

    pub(in crate::engine) fn require_applied(
        &self,
        catalog: &RetentionCatalog,
        seq: CommitSeq,
    ) -> Result<()> {
        if seq != self.identity.next()?
            || catalog
                .read_status()
                .map_err(runtime_error)?
                .active_generation
                != Some(self.identity.target)
        {
            return Err(stale());
        }
        let state = self.runtime.read()?;
        require_slot(&state, &self.identity, self.nonce, true)?;
        self.identity.require_durable()
    }
}

impl DurableRetentionSwitch {
    /// The caller is off Engine. Only this exact durable slot may be replaced.
    pub(in crate::engine) fn install(
        &mut self,
        certified: &mut Option<CertifiedExistingRetentionSwitch>,
    ) -> Result<RetiredRetentionSwitch> {
        if self.completed {
            return Err(stale());
        }
        let qualification = certified.as_ref().ok_or_else(stale)?;
        let candidate = &qualification.certified.candidate;
        self.identity.require_durable()?;
        let next = self.identity.next()?;
        candidate
            .catalog_record
            .validate_for_open(
                cognivium_retention_catalog::RetentionOpenState::Active,
                next,
            )
            .map_err(runtime_error)?;
        if qualification.digest != self.identity.digest
            || candidate.durable_head != next
            || candidate.catalog_record.descriptor.generation != self.identity.target
            || candidate.provider.watermark().delta_seq != next
        {
            return Err(stale());
        }
        let mut state = self.runtime.write()?;
        require_slot(&state, &self.identity, self.nonce, true)?;
        let candidate = certified
            .take()
            .expect("checked certified switch owner")
            .certified
            .candidate;
        let old = state
            .installed
            .replace(InstalledRetention::from_candidate(candidate));
        let slot = state.commit.take();
        state.last_error_code = None;
        state.abandoned_open = false;
        self.completed = true;
        drop(state);
        Ok(RetiredRetentionSwitch {
            _installed: old,
            _slot: slot,
        })
    }
}

impl Identity {
    fn next(&self) -> Result<CommitSeq> {
        self.head.0.checked_add(1).map(CommitSeq).ok_or_else(stale)
    }
    fn require_durable(&self) -> Result<()> {
        self.receipt.get().ok_or_else(stale)?.require_original(
            &self.visibility,
            self.epoch.get().ok_or_else(stale)?,
            self.next()?,
            self.digest,
        )
    }
}

fn require_slot(
    state: &RuntimeState,
    identity: &Arc<Identity>,
    nonce: u64,
    durable: bool,
) -> Result<()> {
    let slot = state
        .commit
        .as_ref()
        .filter(|s| s.nonce == nonce && s.durable == durable)
        .ok_or_else(stale)?;
    let CommitPreparation::Switch(prepared) = &slot.prepared else {
        return Err(stale());
    };
    let installed = state.installed.as_ref().ok_or_else(stale)?;
    if state.fenced_code.is_some()
        || state.opening.is_some()
        || !Arc::ptr_eq(&prepared.identity, identity)
        || !Arc::ptr_eq(&prepared.provider, &installed.provider)
        || installed.durable_head != identity.head
        || installed.provider.watermark().delta_seq != identity.head
        || installed.catalog_record.descriptor.generation != identity.previous
    {
        return Err(stale());
    }
    Ok(())
}

fn abandon(runtime: &ActiveRetentionRuntime, identity: &Arc<Identity>, nonce: u64) {
    let retired = {
        let mut state = runtime
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(slot) = state.commit.as_ref().filter(|s| s.nonce == nonce) else {
            return;
        };
        let CommitPreparation::Switch(prepared) = &slot.prepared else {
            return;
        };
        if !Arc::ptr_eq(&prepared.identity, identity) {
            return;
        }
        if slot.durable
            || identity
                .epoch
                .get()
                .is_some_and(|e| e.require_unwritten().is_err())
        {
            state.fenced_code = Some("RETENTION_SWITCH_ABANDONED".into());
            state.opening = None;
        }
        state.commit.take()
    };
    drop(retired);
}
impl Drop for OwnedRetentionSwitchAdmission {
    fn drop(&mut self) {
        if !self.transferred {
            abandon(&self.runtime, &self.identity, self.nonce);
        }
    }
}
impl Drop for DurableRetentionSwitch {
    fn drop(&mut self) {
        if !self.completed {
            abandon(&self.runtime, &self.identity, self.nonce);
        }
    }
}
fn stale() -> Error {
    Error::CodedConflict {
        code: "RETENTION_SWITCH_SLOT".into(),
        message: "Retention switch lost its original Active slot, record or Root epoch".into(),
    }
}

#[cfg(test)]
mod tests;
