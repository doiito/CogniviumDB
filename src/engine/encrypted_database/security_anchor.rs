//! Host-selected anchor registration; independent publication is a later step.
use super::*;
use cognivium_policy_floor::{PolicyFloorProvider, directory::DirectorySecurityAnchors};
use object_policy::host::{
    CapturedSecurityHead, NativeSecurityHead, SecurityAnchorHost, SecurityAnchorResources,
};

impl EncryptedDatabase {
    /// Only a trusted local host chooses this private configuration file.
    pub fn prepare_object_security_anchor_control(
        &self,
        path: &Path,
        work: &mut ResourceBudget,
    ) -> Result<Arc<EncryptedObjectSecurityAnchorControl>> {
        object_policy::prepare_control_for_encrypted(self, path, work)
    }
    /// Durably registers the trusted host authority in the authenticated
    /// security history. This does not activate an independent source or grant
    /// data access. Replay still requires current management authorization.
    pub fn bind_object_security_anchor(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        idempotency_key: &str,
        deadline_ms: u64,
    ) -> Result<ObjectSecurityAnchorRegistration> {
        let memory = self.resources.resource_governor.retained_memory();
        let prepared = object_policy::prepare_anchor_binding(
            memory,
            principal,
            authority,
            idempotency_key,
            deadline_ms,
        )?;
        self.runtime
            .bind_object_security_anchor(principal, prepared, &self.instance, memory)
    }

    /// Explicit trusted-host privilege, bound to this encrypted owner/parent.
    pub fn trusted_host_security_anchor_bootstrap(&self) -> ObjectSecurityAnchorBootstrapAuthority {
        ObjectSecurityAnchorBootstrapAuthority::for_host(self)
    }
    pub fn open_object_security_anchor_source(
        &self,
        path: &Path,
        authority: &ObjectSecurityAnchorAuthority,
        freshness: Duration,
        work: &mut ResourceBudget,
    ) -> Result<Arc<DirectorySecurityAnchors>> {
        object_policy::open_anchor_source(self, path, authority, freshness, work, false)
    }
    pub fn initialize_object_security_anchor_source(
        &self,
        bootstrap: &ObjectSecurityAnchorBootstrapAuthority,
        path: &Path,
        authority: &ObjectSecurityAnchorAuthority,
        freshness: Duration,
        work: &mut ResourceBudget,
    ) -> Result<Arc<DirectorySecurityAnchors>> {
        bootstrap.verify(self)?;
        self.anchor_writable()?;
        object_policy::open_anchor_source(self, path, authority, freshness, work, true)
    }
    /// Publish only the original bootstrap seed. Existing authority is never
    /// overwritten with this owner's newer head during interrupted recovery.
    pub fn bootstrap_object_security_anchor(
        &self,
        bootstrap: &ObjectSecurityAnchorBootstrapAuthority,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        source: Arc<DirectorySecurityAnchors>,
        work: &mut ResourceBudget,
        deadline_ms: u64,
    ) -> Result<EncryptedActiveObjectSecurityLease> {
        object_policy::bootstrap_anchor(
            self,
            bootstrap,
            principal,
            authority,
            source,
            work,
            deadline_ms,
        )
        .map(EncryptedActiveObjectSecurityLease::new)
    }
    pub fn prepare_object_security_succession(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        provider: Arc<dyn PolicyFloorProvider>,
        work: &mut ResourceBudget,
        deadline_ms: u64,
    ) -> Result<EncryptedPreparedObjectSecuritySuccession> {
        object_policy::prepare_anchor_succession(
            self,
            principal,
            authority,
            provider,
            work,
            deadline_ms,
        )
        .map(EncryptedPreparedObjectSecuritySuccession::new)
    }
    /// Publishes a native-authenticated successor of at most 256 steps. Longer
    /// histories require the separately governed encrypted maintenance owner.
    pub fn activate_object_security_anchor(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        source: Arc<DirectorySecurityAnchors>,
        work: &mut ResourceBudget,
        deadline_ms: u64,
    ) -> Result<EncryptedActiveObjectSecurityLease> {
        object_policy::activate_anchor(self, principal, authority, source, work, deadline_ms)
            .map(EncryptedActiveObjectSecurityLease::new)
    }
    pub fn current_active_object_security(
        &self,
        principal: &ObjectPolicyPrincipal,
        provider: Arc<dyn PolicyFloorProvider>,
        deadline_ms: u64,
    ) -> Result<EncryptedActiveObjectSecurityLease> {
        object_policy::current_active_anchor_for_host(
            self,
            principal,
            provider,
            object_policy::deadline(deadline_ms)?,
        )
        .map(EncryptedActiveObjectSecurityLease::new)
    }
    /// Immediate native/cache observation only; grants no data capability.
    /// No policy decoding, storage payload read or source refresh is performed.
    pub fn check_current_object_security_anchor(
        &self,
        tenant: &str,
        authority: &ObjectSecurityAnchorAuthority,
        source: &DirectorySecurityAnchors,
        deadline: Deadline,
    ) -> Result<()> {
        object_policy::check_anchor_host(self, tenant, authority, source, deadline)
    }
}

impl SecurityAnchorHost for EncryptedDatabase {
    fn anchor_resources(&self) -> SecurityAnchorResources<'_> {
        SecurityAnchorResources {
            instance: &self.instance,
            governor: &self.resources.resource_governor,
            config: &self.config,
            runtime: &self.device_runtime,
        }
    }
    fn anchor_writable(&self) -> Result<()> {
        if self.config.access_mode.writable() {
            Ok(())
        } else {
            Err(Error::CodedConflict {
                code: "READ_ONLY_REPLICA".into(),
                message: "database is opened as a read-only replica".into(),
            })
        }
    }
    fn anchor_head(&self, tenant: &str, deadline: Deadline) -> Result<NativeSecurityHead> {
        self.runtime.security_anchor_head(tenant, deadline)
    }
    fn capture_anchor(&self, tenant: &str, deadline: Deadline) -> Result<CapturedSecurityHead> {
        self.runtime.capture_security_anchor(
            tenant,
            deadline,
            self.resources.resource_governor.retained_memory(),
        )
    }
    fn anchor_published(&self) {
        #[cfg(test)]
        after_publish(self);
    }
    fn anchor_query_metadata(&self, bytes: usize) -> Result<cognivium_common::MemoryReservation> {
        self.resources
            .query_memory
            .reserve(bytes)
            .map_err(|_| Error::Backpressure {
                code: "SECURITY_QUERY_BUDGET".into(),
                message: "security query budget unavailable".into(),
            })
    }
    fn anchor_health_observed(&self) {
        #[cfg(test)]
        after_health(self);
    }
}

#[cfg(test)]
type PublishHook = Box<dyn FnOnce(&EncryptedDatabase)>;
#[cfg(test)]
thread_local! {static PUBLISHED:std::cell::RefCell<Option<PublishHook>>=std::cell::RefCell::new(None);}
#[cfg(test)]
thread_local! {static HEALTH:std::cell::RefCell<Option<PublishHook>>=std::cell::RefCell::new(None);}
#[cfg(test)]
pub(super) fn set_publish_hook(hook: PublishHook) {
    PUBLISHED.with(|slot| *slot.borrow_mut() = Some(hook));
}
#[cfg(test)]
fn after_publish(db: &EncryptedDatabase) {
    let hook = PUBLISHED.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook(db);
    }
}
#[cfg(test)]
pub(super) fn set_health_hook(hook: PublishHook) {
    HEALTH.with(|slot| *slot.borrow_mut() = Some(hook));
}
#[cfg(test)]
fn after_health(db: &EncryptedDatabase) {
    let hook = HEALTH.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook(db);
    }
}
