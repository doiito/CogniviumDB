//! Background-only neutral ancestry cache. Requests only perform bounded,
//! nonblocking rechecks of a proof prepared from actual canonical history.
use super::*;
use cognivium_policy_floor::directory::CachedAnchorState;

#[cfg(test)]
mod diagnostics;

pub(super) type SharedNeutralProof = Arc<Retained<NeutralPrefixProof>>;

#[derive(Default)]
pub(super) struct NeutralProofSlot {
    pub(super) current: Option<SharedNeutralProof>,
    pub(super) pending: Option<SharedNeutralProof>,
}

pub(super) struct NeutralPrefixProof {
    index: usize,
    binding: binding::Binding,
    lifecycle_epoch: u64,
    source_receipt: CachedAnchorState,
    guard_receipt: Option<CachedAnchorState>,
    inspection: succession::NeutralHistoryInspection,
    authority_digest: [u8; 32],
}

pub(in crate::engine) struct PreparedNeutralExtension {
    control: Arc<ObjectSecurityAnchorControl>,
    tenant: String,
    index: usize,
    proof: SharedNeutralProof,
    armed: bool,
}

pub(super) struct NeutralUpdateLease<'a> {
    active: &'a AtomicBool,
    armed: bool,
}

impl NeutralUpdateLease<'_> {
    fn transfer(&mut self) {
        self.armed = false;
    }
}

impl Drop for NeutralUpdateLease<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.active.store(false, Ordering::Release);
        }
    }
}

impl PreparedNeutralExtension {
    pub(in crate::engine) fn confirm(mut self, db: &impl host::SecurityAnchorHost) -> Result<()> {
        // The caller deadline was the last cancellation fence before WAL.
        // Confirmation is local and nonblocking, but must still have its own
        // bounded clock so a durable commit is never reclassified as an
        // ordinary request timeout.
        let deadline = Deadline::after(Duration::from_secs(1));
        self.proof.verify(
            &self.control,
            db,
            &self.tenant,
            &self.proof.binding,
            deadline,
        )?;
        if let Ok(mut slots) = self.control.neutral_proofs.try_write() {
            let slot = &mut slots[self.index];
            if slot
                .pending
                .as_ref()
                .is_some_and(|pending| Arc::ptr_eq(pending, &self.proof))
            {
                slot.current = Some(self.proof.clone());
                slot.pending = None;
            }
        }
        self.armed = false;
        Ok(())
    }
}

impl Drop for PreparedNeutralExtension {
    fn drop(&mut self) {
        if self.armed {
            self.control
                .clear_pending_neutral_proof(self.index, &self.proof);
        }
        self.control.neutral_updates[self.index].store(false, Ordering::Release);
    }
}

impl NeutralPrefixProof {
    pub(super) fn verify(
        &self,
        control: &ObjectSecurityAnchorControl,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        binding: &binding::Binding,
        deadline: Deadline,
    ) -> Result<()> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        db.anchor_head(tenant, deadline)?;
        if control.config.index(tenant)? != self.index
            || control.lifecycle_epoch()? != self.lifecycle_epoch
            || !binding.same(&self.binding)
            || !Arc::ptr_eq(&self.binding.instance, db.anchor_resources().instance)
            || !binding.same(&control.current_binding()?)
            || !binding
                .source
                .shares_memory_account(db.anchor_resources().governor.retained_memory())
            || self.source_receipt.state.security != self.inspection.source
        {
            return Err(unavailable());
        }
        let until = Instant::now() + deadline.remaining();
        let check = self
            .source_receipt
            .verify_current(&binding.source, tenant, until);
        #[cfg(test)]
        if let Err(error) = check {
            diagnostics::floor_failure(
                "source-first",
                self.source_receipt,
                &binding.source,
                tenant,
                deadline,
                error,
            );
        }
        check.map_err(active::floor_error)?;
        if let Some(guard) = self.guard_receipt {
            let check = guard.verify_current(&binding.guard, tenant, until);
            #[cfg(test)]
            if let Err(error) = check {
                diagnostics::floor_failure(
                    "guard-first",
                    guard,
                    &binding.guard,
                    tenant,
                    deadline,
                    error,
                );
            }
            check.map_err(active::floor_error)?;
        }
        let native = db.anchor_head(tenant, deadline)?;
        if native.authority != Some(self.authority_digest)
            || native.security.map(ObjectSecurityState::chain_state) != Some(self.inspection.native)
            || native.epoch.map(ObjectSecurityState::chain_state)
                != Some(self.inspection.decision_epoch)
            || native.mark.map(|mark| (mark.generation, mark.digest))
                != Some((
                    self.source_receipt.state.policy_generation,
                    self.source_receipt.state.policy_digest,
                ))
        {
            return Err(unavailable());
        }
        let check = self
            .source_receipt
            .verify_current(&binding.source, tenant, until);
        #[cfg(test)]
        if let Err(error) = check {
            diagnostics::floor_failure(
                "source-final",
                self.source_receipt,
                &binding.source,
                tenant,
                deadline,
                error,
            );
        }
        check.map_err(active::floor_error)?;
        if let Some(guard) = self.guard_receipt {
            let check = guard.verify_current(&binding.guard, tenant, until);
            #[cfg(test)]
            if let Err(error) = check {
                diagnostics::floor_failure(
                    "guard-final",
                    guard,
                    &binding.guard,
                    tenant,
                    deadline,
                    error,
                );
            }
            check.map_err(active::floor_error)?;
        }
        if control.lifecycle_epoch()? != self.lifecycle_epoch
            || !binding.same(&control.current_binding()?)
            || db.anchor_head(tenant, deadline)? != native
        {
            return Err(unavailable());
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
}

impl ObjectSecurityAnchorControl {
    pub(super) fn begin_neutral_update(&self, tenant: &str) -> Result<NeutralUpdateLease<'_>> {
        let index = self.config.index(tenant)?;
        self.neutral_updates[index]
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| unavailable())?;
        Ok(NeutralUpdateLease {
            active: &self.neutral_updates[index],
            armed: true,
        })
    }

    pub(super) fn clear_neutral_proof(&self, tenant: &str) {
        if let Ok(index) = self.config.index(tenant)
            && let Ok(mut slots) = self.neutral_proofs.try_write()
        {
            slots[index] = NeutralProofSlot::default();
        }
    }

    pub(super) fn clear_current_neutral_proof(
        &self,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        deadline: Deadline,
    ) {
        let current = db
            .anchor_head(tenant, deadline)
            .ok()
            .and_then(|head| head.security)
            .map(ObjectSecurityState::chain_state);
        if let (Ok(index), Some(current), Ok(mut slots)) = (
            self.config.index(tenant),
            current,
            self.neutral_proofs.try_write(),
        ) {
            let slot = &mut slots[index];
            if slot
                .current
                .as_ref()
                .is_some_and(|proof| proof.inspection.native == current)
            {
                slot.current = None;
            }
            if slot
                .pending
                .as_ref()
                .is_some_and(|proof| proof.inspection.native == current)
            {
                slot.pending = None;
            }
        }
    }

    fn clear_pending_neutral_proof(&self, index: usize, expected: &SharedNeutralProof) {
        if let Ok(mut slots) = self.neutral_proofs.write()
            && slots[index]
                .pending
                .as_ref()
                .is_some_and(|proof| Arc::ptr_eq(proof, expected))
        {
            slots[index].pending = None;
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_neutral_extension(
        self: &Arc<Self>,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        binding: &binding::Binding,
        source_receipt: CachedAnchorState,
        guard_receipt: Option<CachedAnchorState>,
        lifecycle_epoch: u64,
        previous: ObjectSecurityState,
        next: ObjectSecurityState,
        deadline: Deadline,
    ) -> Result<PreparedNeutralExtension> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let index = self.config.index(tenant)?;
        let mut update = self.begin_neutral_update(tenant)?;
        db.anchor_head(tenant, deadline)?;
        if self.lifecycle_epoch()? != lifecycle_epoch
            || !Arc::ptr_eq(&binding.instance, db.anchor_resources().instance)
            || !binding.same(&self.current_binding()?)
            || !binding
                .source
                .shares_memory_account(db.anchor_resources().governor.retained_memory())
            || next.generation() != previous.generation().checked_add(1).unwrap_or(0)
            || next.commit_seq() <= previous.commit_seq()
        {
            return Err(unavailable());
        }
        let inspection = self.verify_neutral_extension_base(
            db,
            tenant,
            binding,
            source_receipt,
            guard_receipt,
            previous,
            next,
            deadline,
        )?;
        let proof = Arc::new(
            Retained::new(db.anchor_resources().governor.retained_memory(), 0, || {
                NeutralPrefixProof {
                    index,
                    binding: binding.clone(),
                    lifecycle_epoch,
                    source_receipt,
                    guard_receipt,
                    inspection,
                    authority_digest: anchor::authority_digest(&self.authority.name),
                }
            })
            .map_err(resource_error)?,
        );
        {
            let mut slots = self.neutral_proofs.try_write().map_err(|_| unavailable())?;
            slots[index].pending = Some(proof.clone());
        }
        let prepared = PreparedNeutralExtension {
            control: self.clone(),
            tenant: tenant.to_owned(),
            index,
            proof,
            armed: true,
        };
        self.verify_neutral_extension_base(
            db,
            tenant,
            binding,
            source_receipt,
            guard_receipt,
            previous,
            next,
            deadline,
        )?;
        if self.lifecycle_epoch()? != lifecycle_epoch || !binding.same(&self.current_binding()?) {
            return Err(unavailable());
        }
        update.transfer();
        Ok(prepared)
    }

    #[allow(clippy::too_many_arguments)]
    fn verify_neutral_extension_base(
        &self,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        binding: &binding::Binding,
        source_receipt: CachedAnchorState,
        guard_receipt: Option<CachedAnchorState>,
        previous: ObjectSecurityState,
        next: ObjectSecurityState,
        deadline: Deadline,
    ) -> Result<succession::NeutralHistoryInspection> {
        let until = Instant::now() + deadline.remaining();
        source_receipt
            .verify_current(&binding.source, tenant, until)
            .map_err(active::floor_error)?;
        if binding.separate() != guard_receipt.is_some() {
            return Err(unavailable());
        }
        if let Some(guard) = guard_receipt {
            guard
                .verify_current(&binding.guard, tenant, until)
                .map_err(active::floor_error)?;
            if guard.state != source_receipt.state {
                return Err(unavailable());
            }
        }
        let native = db.anchor_head(tenant, deadline)?;
        let decision_epoch = native.epoch.ok_or_else(unavailable)?;
        if native.authority != Some(anchor::authority_digest(&self.authority.name))
            || native.security != Some(previous)
            || native.mark.map(|mark| (mark.generation, mark.digest))
                != Some((
                    source_receipt.state.policy_generation,
                    source_receipt.state.policy_digest,
                ))
            || decision_epoch.generation() > source_receipt.state.security.generation
            || decision_epoch.generation() == source_receipt.state.security.generation
                && decision_epoch.chain_state() != source_receipt.state.security
        {
            return Err(unavailable());
        }
        Ok(succession::NeutralHistoryInspection {
            source: source_receipt.state.security,
            native: next.chain_state(),
            decision_epoch: decision_epoch.chain_state(),
        })
    }

    pub(super) fn prepare_neutral_proof(
        &self,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        binding: &binding::Binding,
        work: &mut ResourceBudget,
    ) -> Result<succession::NeutralHistoryInspection> {
        let index = self.config.index(tenant)?;
        let lifecycle_epoch = self.lifecycle_epoch()?;
        if !Arc::ptr_eq(&binding.instance, db.anchor_resources().instance)
            || !binding.same(&self.current_binding()?)
        {
            return Err(unavailable());
        }
        activation::verify_source(db, &self.authority, &binding.source)?;
        // Refresh already observed the independent directory. Reuse a proof
        // only after the same complete receipts and native head pass their
        // original checks; an idle tenant then does no canonical history I/O.
        let previous = {
            let slots = self.neutral_proofs.try_read().map_err(|_| unavailable())?;
            [slots[index].current.clone(), slots[index].pending.clone()]
        };
        for proof in previous.into_iter().flatten() {
            if proof
                .verify(self, db, tenant, binding, work.deadline())
                .is_ok()
            {
                return Ok(proof.inspection);
            }
        }
        let until = Instant::now() + work.deadline().remaining();
        let source_receipt = binding
            .source
            .cached_anchor_state(tenant, until)
            .map_err(active::floor_error)?;
        let guard_receipt = if binding.separate() {
            let guard = binding
                .guard
                .cached_anchor_state(tenant, until)
                .map_err(active::floor_error)?;
            if guard.state != source_receipt.state {
                return Err(unavailable());
            }
            Some(guard)
        } else {
            None
        };
        let inspection = succession::inspect_neutral_for_host(db, tenant, source_receipt, work)?;
        if inspection.native == inspection.source {
            return Err(unavailable());
        }
        let proof = Arc::new(
            Retained::new(db.anchor_resources().governor.retained_memory(), 0, || {
                NeutralPrefixProof {
                    index,
                    binding: binding.clone(),
                    lifecycle_epoch,
                    source_receipt,
                    guard_receipt,
                    inspection,
                    authority_digest: anchor::authority_digest(&self.authority.name),
                }
            })
            .map_err(resource_error)?,
        );
        proof.verify(self, db, tenant, binding, work.deadline())?;
        let mut slots = self.neutral_proofs.try_write().map_err(|_| unavailable())?;
        slots[index].current = Some(proof.clone());
        if slots[index]
            .pending
            .as_ref()
            .is_some_and(|pending| pending.inspection.native == inspection.native)
        {
            slots[index].pending = None;
        }
        drop(slots);
        if let Err(error) = proof.verify(self, db, tenant, binding, work.deadline()) {
            self.clear_neutral_proof(tenant);
            return Err(error);
        }
        Ok(inspection)
    }

    pub(super) fn data_proof(
        &self,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        binding: &binding::Binding,
        deadline: Deadline,
    ) -> Result<Option<SharedNeutralProof>> {
        let strict_error = match self.check_binding(db, tenant, binding, deadline) {
            Ok(()) => return Ok(None),
            Err(error) => error,
        };
        let index = self.config.index(tenant)?;
        let proofs = {
            let slots = self.neutral_proofs.try_read().map_err(|_| unavailable())?;
            [slots[index].current.clone(), slots[index].pending.clone()]
        };
        let mut proof_error = None;
        for proof in proofs.into_iter().flatten() {
            match proof.verify(self, db, tenant, binding, deadline) {
                Ok(()) => return Ok(Some(proof)),
                Err(error) => {
                    proof_error.get_or_insert(error);
                }
            }
        }
        Err(proof_error.unwrap_or(strict_error))
    }
}
