use super::*;
use cognivium_policy_floor::{
    FloorError, PolicyFloor, PolicyFloorProvider, PrivateFilePolicyFloors,
};

/// Management lease bound to the independent current floor and this database
/// instance. This does not yet install mandatory authorization on data APIs.
pub struct ActiveObjectPolicyLease {
    policy: ObjectPolicyLease,
    provider: Arc<dyn PolicyFloorProvider>,
    floor: PolicyFloor,
    deadline: Instant,
    operation_deadline: Deadline,
}

/// Distinct from the legacy policy-only repair lease. Construction requires
/// the independent source to bind the complete current security history.
pub struct ActiveObjectSecurityLease {
    inner: ActiveObjectPolicyLease,
}

impl std::fmt::Debug for ActiveObjectSecurityLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActiveObjectSecurityLease")
            .field("policy_generation", &self.inner.generation())
            .finish_non_exhaustive()
    }
}

impl ActiveObjectSecurityLease {
    pub fn policy_generation(&self) -> u64 {
        self.inner.generation()
    }

    pub fn verify_current(&self, database: &Database) -> Result<()> {
        self.verify_host(database)
    }

    pub(super) fn verify_host(&self, database: &impl host::SecurityAnchorHost) -> Result<()> {
        self.inner
            .operation_deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        self.inner.verify_host(database)?;
        let current =
            host::verify_policy(database, &self.inner.policy, self.inner.operation_deadline)?;
        let floor = self
            .inner
            .floor
            .security
            .ok_or_else(security_floor_required)?;
        if current.generation() != floor.generation || current.digest() != floor.digest {
            return Err(security_floor_mismatch());
        }
        self.inner
            .operation_deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        if Instant::now() >= self.inner.deadline {
            return Err(Error::DeadlineExceeded);
        }
        Ok(())
    }

    pub fn security_state(&self, database: &Database) -> Result<ObjectSecurityState> {
        self.verify_current(database)?;
        #[cfg(test)]
        checked_return_hook(database);
        self.inner.policy.security_state(database)
    }

    pub fn document<'a>(&'a self, database: &Database) -> Result<&'a str> {
        self.verify_current(database)?;
        Ok(self.inner.policy.document())
    }
}
#[cfg(test)]
type CheckedReturnHook = Box<dyn FnOnce(&Database)>;
#[cfg(test)]
thread_local! {static CHECKED_RETURN_HOOK:std::cell::RefCell<Option<CheckedReturnHook>>=std::cell::RefCell::new(None);}
#[cfg(test)]
pub(super) fn set_checked_return_hook(hook: CheckedReturnHook) {
    CHECKED_RETURN_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
}
#[cfg(test)]
fn checked_return_hook(db: &Database) {
    let callback = CHECKED_RETURN_HOOK.with(|slot| slot.borrow_mut().take());
    if let Some(callback) = callback {
        callback(db);
    }
}

impl std::fmt::Debug for ActiveObjectPolicyLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActiveObjectPolicyLease")
            .field("generation", &self.policy.generation())
            .field("commit_seq", &self.policy.commit_seq())
            .finish_non_exhaustive()
    }
}

impl ActiveObjectPolicyLease {
    pub fn generation(&self) -> u64 {
        self.policy.generation()
    }

    pub fn verify_current(&self, database: &Database) -> Result<()> {
        self.verify_host(database)
    }

    fn verify_host(&self, database: &impl host::SecurityAnchorHost) -> Result<()> {
        self.operation_deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        if Instant::now() >= self.deadline {
            return Err(Error::DeadlineExceeded);
        }
        host::verify_policy(database, &self.policy, self.operation_deadline)?;
        self.operation_deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        self.provider
            .verify_current(self.policy.tenant(), &self.floor, self.deadline)
            .map_err(floor_error)?;
        // No database lock is held while invoking an extensible provider.
        host::verify_policy(database, &self.policy, self.operation_deadline)?;
        self.operation_deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        if Instant::now() >= self.deadline {
            return Err(Error::DeadlineExceeded);
        }
        Ok(())
    }

    pub fn document<'a>(&'a self, database: &Database) -> Result<&'a str> {
        self.verify_current(database)?;
        Ok(self.policy.document())
    }
}

impl Database {
    /// Host-only source configuration. The provider shares the database's
    /// actual retained-memory parent and rejects a source inside its data root.
    pub fn private_file_object_policy_floors(
        &self,
        source: &Path,
        authority: &str,
        freshness: Duration,
        deadline_ms: u64,
    ) -> Result<Arc<PrivateFilePolicyFloors>> {
        let deadline = deadline(deadline_ms)?;
        let provider = PrivateFilePolicyFloors::open(
            source,
            &self.config.data_dir,
            authority,
            self.resource_governor.retained_memory().clone(),
            freshness,
            Instant::now() + deadline.remaining(),
        )
        .map_err(floor_error)?;
        Ok(Arc::new(provider))
    }

    /// Trusted embeddings choose the independent provider. It must never be
    /// selected from an untrusted request body or derived from a DB backup.
    pub fn current_active_object_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        provider: Arc<dyn PolicyFloorProvider>,
        deadline_ms: u64,
    ) -> Result<ActiveObjectPolicyLease> {
        let deadline = deadline(deadline_ms)?;
        self.load_active_object_policy(principal, provider, deadline, false)
    }

    pub fn current_active_object_security(
        &self,
        principal: &ObjectPolicyPrincipal,
        provider: Arc<dyn PolicyFloorProvider>,
        deadline_ms: u64,
    ) -> Result<ActiveObjectSecurityLease> {
        let deadline = deadline(deadline_ms)?;
        let inner = self.load_active_object_policy(principal, provider, deadline, true)?;
        let lease = ActiveObjectSecurityLease { inner };
        lease.verify_current(self)?;
        Ok(lease)
    }

    fn load_active_object_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        provider: Arc<dyn PolicyFloorProvider>,
        deadline: Deadline,
        require_security: bool,
    ) -> Result<ActiveObjectPolicyLease> {
        let absolute = Instant::now() + deadline.remaining();
        let floor = provider
            .current_floor(&principal.tenant, absolute)
            .map_err(floor_error)?;
        floor.validate().map_err(floor_error)?;
        if require_security && floor.security.is_none() {
            return Err(security_floor_required());
        }
        let policy = self
            .load_current_object_policy(&principal.tenant, deadline)?
            .ok_or(Error::Forbidden)?;
        policy.authorize_management(principal, deadline)?;
        self.bind_active_policy(policy, provider, floor, deadline, require_security)
    }

    fn bind_active_policy(
        &self,
        policy: ObjectPolicyLease,
        provider: Arc<dyn PolicyFloorProvider>,
        floor: PolicyFloor,
        deadline: Deadline,
        require_security: bool,
    ) -> Result<ActiveObjectPolicyLease> {
        bind_active_policy_host(self, policy, provider, floor, deadline, require_security)
    }
}

fn bind_active_policy_host(
    host: &impl host::SecurityAnchorHost,
    policy: ObjectPolicyLease,
    provider: Arc<dyn PolicyFloorProvider>,
    floor: PolicyFloor,
    deadline: Deadline,
    require_security: bool,
) -> Result<ActiveObjectPolicyLease> {
    if floor.policy_generation != policy.generation() || floor.policy_digest != policy.digest() {
        return Err(Error::Backpressure {
            code: "OBJECT_POLICY_FLOOR_MISMATCH".into(),
            message: "database policy does not match the independent current floor".into(),
        });
    }
    if require_security {
        let current = host::verify_policy(host, &policy, deadline)?;
        if floor
            .security
            .is_none_or(|s| s.generation != current.generation() || s.digest != current.digest())
        {
            return Err(security_floor_mismatch());
        }
    }
    let lease = ActiveObjectPolicyLease {
        policy,
        provider,
        floor,
        deadline: Instant::now() + deadline.remaining(),
        operation_deadline: deadline,
    };
    lease.verify_host(host)?;
    Ok(lease)
}

pub(in crate::engine) fn bind_security_host(
    host: &impl host::SecurityAnchorHost,
    principal: &ObjectPolicyPrincipal,
    policy: ObjectPolicyLease,
    provider: Arc<dyn PolicyFloorProvider>,
    deadline: Deadline,
) -> Result<ActiveObjectSecurityLease> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    policy.authorize_management(principal, deadline)?;
    let floor = provider
        .current_floor(policy.tenant(), Instant::now() + deadline.remaining())
        .map_err(floor_error)?;
    floor.validate().map_err(floor_error)?;
    if floor.security.is_none() {
        return Err(security_floor_required());
    }
    let inner = bind_active_policy_host(host, policy, provider, floor, deadline, true)?;
    let lease = ActiveObjectSecurityLease { inner };
    lease.verify_host(host)?;
    Ok(lease)
}

pub(in crate::engine) fn current_active_anchor_for_host(
    host: &impl host::SecurityAnchorHost,
    principal: &ObjectPolicyPrincipal,
    provider: Arc<dyn PolicyFloorProvider>,
    deadline: Deadline,
) -> Result<ActiveObjectSecurityLease> {
    if principal.workspace.is_some() {
        return Err(Error::Forbidden);
    }
    let captured = host.capture_anchor(&principal.tenant, deadline)?;
    let policy = captured.policy(host, principal, deadline, None)?;
    bind_security_host(host, principal, policy, provider, deadline)
}

/// Complete-security management receipt for one authenticated encrypted owner.
/// It grants no query capability and cannot validate another database/reopen.
pub struct EncryptedActiveObjectSecurityLease {
    inner: ActiveObjectSecurityLease,
}
impl std::fmt::Debug for EncryptedActiveObjectSecurityLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedActiveObjectSecurityLease")
            .finish_non_exhaustive()
    }
}
impl EncryptedActiveObjectSecurityLease {
    pub(in crate::engine) fn new(inner: ActiveObjectSecurityLease) -> Self {
        Self { inner }
    }
    pub fn policy_generation(&self) -> u64 {
        self.inner.policy_generation()
    }
    pub fn verify_current(&self, db: &EncryptedDatabase) -> Result<()> {
        self.inner.verify_host(db)
    }
    pub fn security_state(&self, db: &EncryptedDatabase) -> Result<ObjectSecurityState> {
        self.verify_current(db)?;
        host::verify_policy(
            db,
            &self.inner.inner.policy,
            self.inner.inner.operation_deadline,
        )
    }
    pub fn document<'a>(&'a self, db: &EncryptedDatabase) -> Result<&'a str> {
        self.verify_current(db)?;
        Ok(self.inner.inner.policy.document())
    }
}

fn security_floor_required() -> Error {
    Error::Backpressure {
        code: "OBJECT_SECURITY_FLOOR_REQUIRED".into(),
        message: "complete independent object-security floor is required".into(),
    }
}

fn security_floor_mismatch() -> Error {
    Error::Backpressure {
        code: "OBJECT_SECURITY_FLOOR_MISMATCH".into(),
        message: "database security state does not match the independent current floor".into(),
    }
}

pub(in crate::engine) fn floor_error(error: FloorError) -> Error {
    match error {
        FloorError::DeadlineExceeded => Error::DeadlineExceeded,
        FloorError::InvalidConfiguration | FloorError::InsideDatabase => {
            Error::InvalidInput("object-policy floor configuration is invalid".into())
        }
        FloorError::Changed => Error::CodedConflict {
            code: "OBJECT_POLICY_FLOOR_CHANGED".into(),
            message: "independent object-policy floor changed before result publication".into(),
        },
        _ => Error::Backpressure {
            code: "OBJECT_POLICY_FLOOR_UNAVAILABLE".into(),
            message: "independent object-policy floor is unavailable".into(),
        },
    }
}
