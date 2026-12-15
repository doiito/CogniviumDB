//! Host-only activation against the actual independent durable source.
use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_policy_floor::directory::{AnchorError, DirectorySecurityAnchors};
mod host;
pub(in crate::engine) use host::{activate_anchor, bootstrap_anchor, open_anchor_source};
#[cfg(test)]
mod tests;

/// Explicit bootstrap privilege, never decoded from tenant requests or inferred
/// from an ordinary management principal. Bound to this database instance.
pub struct ObjectSecurityAnchorBootstrapAuthority {
    parent: SharedMemoryBudget,
    instance: Arc<instance::DatabaseInstance>,
}
impl std::fmt::Debug for ObjectSecurityAnchorBootstrapAuthority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectSecurityAnchorBootstrapAuthority")
            .finish_non_exhaustive()
    }
}
impl ObjectSecurityAnchorBootstrapAuthority {
    pub(in crate::engine) fn for_host(db: &impl super::host::SecurityAnchorHost) -> Self {
        let resources = db.anchor_resources();
        Self {
            parent: resources.governor.retained_memory().clone(),
            instance: resources.instance.clone(),
        }
    }
    pub(in crate::engine) fn verify(
        &self,
        db: &impl super::host::SecurityAnchorHost,
    ) -> Result<()> {
        let resources = db.anchor_resources();
        if !Arc::ptr_eq(&self.instance, resources.instance)
            || !self
                .parent
                .shares_account(resources.governor.retained_memory())
        {
            return Err(rejected("bootstrap authority belongs to another database"));
        }
        Ok(())
    }
}
impl Database {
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
        self.anchor_source(path, authority, freshness, work, false)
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
        self.ensure_writable()?;
        self.anchor_source(path, authority, freshness, work, true)
    }
    fn anchor_source(
        &self,
        path: &Path,
        authority: &ObjectSecurityAnchorAuthority,
        freshness: Duration,
        work: &mut ResourceBudget,
        initialize: bool,
    ) -> Result<Arc<DirectorySecurityAnchors>> {
        open_anchor_source(self, path, authority, freshness, work, initialize)
    }

    pub fn bootstrap_object_security_anchor(
        &self,
        bootstrap: &ObjectSecurityAnchorBootstrapAuthority,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        source: Arc<DirectorySecurityAnchors>,
        work: &mut ResourceBudget,
        deadline_ms: u64,
    ) -> Result<ActiveObjectSecurityLease> {
        bootstrap_anchor(
            self,
            bootstrap,
            principal,
            authority,
            source,
            work,
            deadline_ms,
        )
    }

    pub fn activate_object_security_anchor(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        source: Arc<DirectorySecurityAnchors>,
        work: &mut ResourceBudget,
        deadline_ms: u64,
    ) -> Result<ActiveObjectSecurityLease> {
        activate_anchor(self, principal, authority, source, work, deadline_ms)
    }

    pub(super) fn activation_published_test_hook(&self) {
        #[cfg(test)]
        tests::after_publish(self);
    }
}
pub(super) fn verify_source(
    db: &impl super::host::SecurityAnchorHost,
    authority: &ObjectSecurityAnchorAuthority,
    source: &DirectorySecurityAnchors,
) -> Result<()> {
    if source.authority() != authority.name
        || !source.shares_memory_account(db.anchor_resources().governor.retained_memory())
    {
        return Err(rejected(
            "publisher source authority or database parent differs",
        ));
    }
    Ok(())
}
fn rejected(message: &str) -> Error {
    Error::CodedConflict {
        code: "OBJECT_SECURITY_ANCHOR_REJECTED".into(),
        message: message.into(),
    }
}
pub(super) fn staged() -> Error {
    Error::CodedConflict {
        code: "OBJECT_SECURITY_ANCHOR_STAGED".into(),
        message: "independent prefix may be durable; current native head remains staged".into(),
    }
}
pub(super) fn after_publication_error(error: Error) -> Error {
    match error {
        Error::DeadlineExceeded | Error::RecoveryRequired { .. } => error,
        _ => staged(),
    }
}
pub(super) fn source_error(e: AnchorError) -> Error {
    match e {
        AnchorError::DeadlineExceeded=>Error::DeadlineExceeded,
        AnchorError::Changed|AnchorError::SuccessionRejected=>rejected("independent source rejected the exact successor"),
        AnchorError::PublicationUncertain=>Error::CodedConflict {code:"OBJECT_SECURITY_ANCHOR_PUBLICATION_UNCERTAIN".into(),message:"independent publication is uncertain; refresh actual source before preparing a new activation".into()},
        AnchorError::InvalidConfiguration=>Error::InvalidInput("private anchor source configuration is invalid".into()),
        _=>Error::Backpressure {code:"OBJECT_SECURITY_ANCHOR_SOURCE_UNAVAILABLE".into(),message:"independent anchor source unavailable or over its original resource budget".into()},
    }
}
