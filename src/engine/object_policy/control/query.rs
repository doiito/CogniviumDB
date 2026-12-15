//! Original/current source receipts retained by actual data results.
use super::*;
use cognivium_policy_floor::directory::CachedAnchorState;

pub(in crate::engine) struct ControlQueryBinding {
    control: Arc<ObjectSecurityAnchorControl>,
    binding: binding::Binding,
    tenant: String,
    source_receipt: CachedAnchorState,
    guard_receipt: Option<CachedAnchorState>,
    proof: Option<neutral::SharedNeutralProof>,
    epoch: u64,
    _owner: MemoryReservation,
}

impl ControlQueryBinding {
    pub(in crate::engine) fn source(&self) -> Arc<DirectorySecurityAnchors> {
        self.binding.source.clone()
    }
    pub(in crate::engine) fn authority(&self) -> Result<ObjectSecurityAnchorAuthority> {
        ObjectSecurityAnchorAuthority::trusted_host(&self.control.authority.name)
    }
    pub(in crate::engine) fn verify(
        &self,
        db: &impl host::SecurityAnchorHost,
        deadline: Deadline,
    ) -> Result<()> {
        self.verify_native(db, deadline, false)
    }
    /// Same operation's durable receipt: keep the original independent origins,
    /// but allow a confirmed canonical neutral extension of its native head.
    pub(in crate::engine) fn verify_after_write(
        &self,
        db: &impl host::SecurityAnchorHost,
        deadline: Deadline,
    ) -> Result<()> {
        self.verify_native(db, deadline, true)
    }
    fn verify_native(
        &self,
        db: &impl host::SecurityAnchorHost,
        deadline: Deadline,
        after_write: bool,
    ) -> Result<()> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.check_binding_identity(db)?;
        let until = Instant::now() + deadline.remaining();
        self.source_receipt
            .verify_current(&self.binding.source, &self.tenant, until)
            .map_err(active::floor_error)?;
        if let Some(guard) = self.guard_receipt {
            guard
                .verify_current(&self.binding.guard, &self.tenant, until)
                .map_err(active::floor_error)?;
        }
        if after_write {
            self.control
                .data_proof(db, &self.tenant, &self.binding, deadline)?;
            // Never substitute the newer proof's origins for this operation's
            // receipts, including a failure/recovery at the same source head.
            self.source_receipt
                .verify_current(&self.binding.source, &self.tenant, until)
                .map_err(active::floor_error)?;
            if let Some(guard) = self.guard_receipt {
                guard
                    .verify_current(&self.binding.guard, &self.tenant, until)
                    .map_err(active::floor_error)?;
            }
        } else if let Some(proof) = &self.proof {
            proof.verify(&self.control, db, &self.tenant, &self.binding, deadline)?;
        } else {
            self.control
                .check_binding(db, &self.tenant, &self.binding, deadline)?;
        }
        self.check_binding_identity(db)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
    pub(in crate::engine) fn prepare_neutral_extension(
        &self,
        db: &impl host::SecurityAnchorHost,
        previous: ObjectSecurityState,
        next: ObjectSecurityState,
        deadline: Deadline,
    ) -> Result<neutral::PreparedNeutralExtension> {
        self.verify(db, deadline)?;
        self.control.prepare_neutral_extension(
            db,
            &self.tenant,
            &self.binding,
            self.source_receipt,
            self.guard_receipt,
            self.epoch,
            previous,
            next,
            deadline,
        )
    }
    fn check_binding_identity(&self, db: &impl host::SecurityAnchorHost) -> Result<()> {
        if self.control.lifecycle_epoch()? != self.epoch
            || !Arc::ptr_eq(&self.binding.instance, db.anchor_resources().instance)
            || !self.binding.same(&self.control.current_binding()?)
            || !self
                .binding
                .source
                .shares_memory_account(db.anchor_resources().governor.retained_memory())
        {
            return Err(unavailable());
        }
        Ok(())
    }
}

impl ObjectSecurityAnchorControl {
    pub(in crate::engine) fn query_binding(
        self: &Arc<Self>,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<ControlQueryBinding> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.config.entry(tenant)?;
        let owner = db.anchor_query_metadata(16 * 1024)?;
        let epoch = self.lifecycle_epoch()?;
        let binding = self.current_binding()?;
        if !binding
            .source
            .shares_memory_account(db.anchor_resources().governor.retained_memory())
        {
            return Err(unavailable());
        }
        let proof = self.data_proof(db, tenant, &binding, deadline)?;
        let until = Instant::now() + deadline.remaining();
        let observed = binding
            .source
            .cached_anchor_state(tenant, until)
            .map_err(active::floor_error)?;
        let guard_receipt = if binding.separate() {
            Some(
                binding
                    .guard
                    .cached_anchor_state(tenant, until)
                    .map_err(active::floor_error)?,
            )
        } else {
            None
        };
        let receipt = ControlQueryBinding {
            control: self.clone(),
            binding,
            tenant: tenant.to_owned(),
            source_receipt: observed,
            guard_receipt,
            proof,
            epoch,
            _owner: owner,
        };
        receipt.verify(db, deadline)?;
        Ok(receipt)
    }
}
