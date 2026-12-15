//! Trusted-host encrypted control. Readiness never grants data permission.
use super::*;

pub struct EncryptedObjectSecurityAnchorControl {
    inner: Arc<ObjectSecurityAnchorControl>,
}
impl std::fmt::Debug for EncryptedObjectSecurityAnchorControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedObjectSecurityAnchorControl")
            .field("control", &self.inner)
            .finish_non_exhaustive()
    }
}
pub(in crate::engine) fn prepare_control_for_encrypted(
    db: &EncryptedDatabase,
    path: &Path,
    work: &mut ResourceBudget,
) -> Result<Arc<EncryptedObjectSecurityAnchorControl>> {
    prepare_control(db, path, work)
        .map(|inner| Arc::new(EncryptedObjectSecurityAnchorControl { inner }))
}
impl EncryptedObjectSecurityAnchorControl {
    pub(in crate::engine) fn query_binding(
        &self,
        db: &EncryptedDatabase,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<ControlQueryBinding> {
        self.inner.query_binding(db, tenant, deadline)
    }
    #[cfg(test)]
    pub(in crate::engine) fn inner_for_test(&self) -> &Arc<ObjectSecurityAnchorControl> {
        &self.inner
    }
    pub fn startup_budget() -> ResourceBudget {
        ObjectSecurityAnchorControl::startup_budget()
    }
    pub fn operation_budget(&self) -> ResourceBudget {
        self.inner.operation_budget()
    }
    pub fn refresh_interval(&self) -> Duration {
        self.inner.refresh_interval()
    }
    pub fn invalidate(&self) {
        self.inner.invalidate();
    }
    pub fn validate_lifecycle_root(
        &self,
        db: &EncryptedDatabase,
        root: &Path,
        work: &mut ResourceBudget,
    ) -> Result<()> {
        self.inner.validate_root_for_host(db, root, work)
    }
    pub fn initialize_source(
        &self,
        db: &EncryptedDatabase,
        work: &mut ResourceBudget,
    ) -> Result<()> {
        self.inner.initialize_for_host(db, work)
    }
    pub fn bind_tenant(
        &self,
        db: &EncryptedDatabase,
        tenant: &str,
        idempotency: &str,
    ) -> Result<ObjectSecurityAnchorRegistration> {
        self.inner.bind_for_host(db, tenant, idempotency)
    }
    pub fn bootstrap_tenant(
        &self,
        db: &EncryptedDatabase,
        tenant: &str,
        work: &mut ResourceBudget,
    ) -> Result<()> {
        self.inner.bootstrap_for_host(db, tenant, work)
    }
    pub fn publish_policy_file(
        &self,
        db: &EncryptedDatabase,
        tenant: &str,
        path: &Path,
        options: ObjectPolicyFilePublishOptions<'_>,
        work: &mut ResourceBudget,
    ) -> Result<ManagedWriteResponse> {
        self.inner
            .publish_file_for_host(db, tenant, path, options, work)
    }
    pub fn refresh(
        &self,
        db: &EncryptedDatabase,
        cancel: &AtomicBool,
    ) -> Result<ObjectSecurityAnchorControlReport> {
        self.inner.refresh_for_host(db, cancel)
    }
    pub fn check_tenant(
        &self,
        db: &EncryptedDatabase,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<()> {
        self.inner.check_tenant_for_host(db, tenant, deadline)
    }
    /// Immediate observation of a canonical neutral prefix; not a data grant.
    pub fn check_data_tenant(
        &self,
        db: &EncryptedDatabase,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<()> {
        self.inner.check_data_tenant_for_host(db, tenant, deadline)
    }
    pub fn check_all(&self, db: &EncryptedDatabase, deadline: Deadline) -> Result<()> {
        self.inner.check_all_for_host(db, deadline)
    }
}
