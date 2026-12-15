//! One operation's immutable source receipts; no new request window or ledger.
use super::*;
use crate::engine::object_policy::host::{
    CapturedSecurityHead, NativeSecurityHead, SecurityAnchorHost, SecurityAnchorResources,
};
use crate::engine::{
    ObjectSecurityState, State,
    object_policy::{ControlQueryBinding, PreparedNeutralExtension},
};

pub(in crate::engine) struct EncryptedResourceWriteContext<'a> {
    tenant: &'a str,
    resources: SecurityAnchorResources<'a>,
    binding: Option<ControlQueryBinding>,
}
impl EncryptedResourceWriteCapability {
    pub(in crate::engine) fn context<'a>(
        &'a self,
        db: &'a EncryptedDatabase,
    ) -> Result<EncryptedResourceWriteContext<'a>> {
        let resources = db.anchor_resources();
        self.verify_owner(resources.instance, resources.governor.retained_memory())?;
        // A durable-write fence belongs to the native owner. Report it before
        // an invalidated control can mask it as ordinary source unavailability.
        db.anchor_head(self.tenant(), self.deadline)?;
        let binding = self
            .control
            .as_ref()
            .map(|control| control.query_binding(db, self.tenant(), self.deadline))
            .transpose()?;
        Ok(EncryptedResourceWriteContext {
            tenant: self.tenant(),
            resources,
            binding,
        })
    }
}
impl EncryptedResourceWriteContext<'_> {
    fn view<'a>(&'a self, state: &'a State) -> NativeControlView<'a> {
        NativeControlView {
            state,
            tenant: self.tenant,
            resources: self.resources,
        }
    }
    fn require_source(&self, state: &State) -> Result<()> {
        if self.binding.is_none()
            && state
                .object_policies
                .anchor_authority(self.tenant)?
                .is_some()
        {
            return Err(Error::CodedConflict {
                code: "OBJECT_SECURITY_CURRENT_SOURCE_REQUIRED".into(),
                message: "registered encrypted tenant requires its trusted security control".into(),
            });
        }
        Ok(())
    }
    pub(in crate::engine) fn verify(&self, state: &State, deadline: Deadline) -> Result<()> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.require_source(state)?;
        if let Some(binding) = &self.binding {
            binding.verify(&self.view(state), deadline)?;
        }
        Ok(())
    }
    pub(in crate::engine) fn verify_receipt(
        &self,
        state: &State,
        deadline: Deadline,
    ) -> Result<()> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.require_source(state)?;
        if let Some(binding) = &self.binding {
            binding.verify_after_write(&self.view(state), deadline)?;
        }
        Ok(())
    }
    pub(in crate::engine) fn prepare_extension(
        &self,
        state: &State,
        transition: Option<(ObjectSecurityState, ObjectSecurityState)>,
        deadline: Deadline,
    ) -> Result<Option<PreparedNeutralExtension>> {
        self.verify(state, deadline)?;
        match (&self.binding, transition) {
            (Some(binding), Some((previous, next))) => binding
                .prepare_neutral_extension(&self.view(state), previous, next, deadline)
                .map(Some),
            _ => Ok(None),
        }
    }
    pub(in crate::engine) fn confirm(
        &self,
        state: &State,
        extension: PreparedNeutralExtension,
    ) -> Result<()> {
        extension.confirm(&self.view(state))
    }
}

/// Borrowed from the already-locked native State, never a clone or an active
/// database handle. Only concrete nonblocking Directory cache checks use it.
struct NativeControlView<'a> {
    state: &'a State,
    tenant: &'a str,
    resources: SecurityAnchorResources<'a>,
}
impl SecurityAnchorHost for NativeControlView<'_> {
    fn anchor_resources(&self) -> SecurityAnchorResources<'_> {
        self.resources
    }
    fn anchor_head(&self, tenant: &str, deadline: Deadline) -> Result<NativeSecurityHead> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if tenant != self.tenant {
            return Err(Error::Forbidden);
        }
        NativeSecurityHead::from_state(self.state, tenant)
    }
    fn anchor_writable(&self) -> Result<()> {
        Err(Error::Forbidden)
    }
    fn capture_anchor(&self, _tenant: &str, _deadline: Deadline) -> Result<CapturedSecurityHead> {
        Err(Error::Forbidden)
    }
    fn anchor_query_metadata(&self, _bytes: usize) -> Result<MemoryReservation> {
        Err(Error::Forbidden)
    }
    fn anchor_published(&self) {}
}

#[cfg(test)]
type PhaseHook = Box<dyn FnOnce()>;
#[cfg(test)]
thread_local! {
    static PRE_WAL:std::cell::RefCell<Option<PhaseHook>>=std::cell::RefCell::new(None);
    static PENDING:std::cell::RefCell<Option<PhaseHook>>=std::cell::RefCell::new(None);
    static POST_COMMIT:std::cell::RefCell<Option<PhaseHook>>=std::cell::RefCell::new(None);
}
#[cfg(test)]
pub(in crate::engine) fn set_pre_wal(hook: PhaseHook) {
    PRE_WAL.with(|s| *s.borrow_mut() = Some(hook));
}
#[cfg(test)]
pub(in crate::engine) fn set_pending(hook: PhaseHook) {
    PENDING.with(|s| *s.borrow_mut() = Some(hook));
}
#[cfg(test)]
pub(in crate::engine) fn set_post_commit(hook: PhaseHook) {
    POST_COMMIT.with(|s| *s.borrow_mut() = Some(hook));
}
#[cfg(test)]
pub(in crate::engine) fn pre_wal() {
    let hook = PRE_WAL.with(|s| s.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}
#[cfg(test)]
pub(in crate::engine) fn post_commit() {
    let hook = POST_COMMIT.with(|s| s.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}
#[cfg(test)]
pub(in crate::engine) fn pending() {
    let hook = PENDING.with(|s| s.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}
