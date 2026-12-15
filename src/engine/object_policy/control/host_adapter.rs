//! Typed mutation adapters; read-only control logic uses SecurityAnchorHost.
use super::*;
use crate::engine::object_policy::host::SecurityAnchorHost;

pub(in crate::engine) trait SecurityControlHost: SecurityAnchorHost {
    fn control_bind(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        idempotency: &str,
        deadline_ms: u64,
    ) -> Result<ObjectSecurityAnchorRegistration>;
    fn control_publish_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        idempotency: &str,
        request: &ObjectPolicyPublishRequest,
    ) -> Result<ManagedWriteResponse>;
    fn control_history(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        source: Arc<DirectorySecurityAnchors>,
        work: ResourceBudget,
    ) -> Result<PreparedObjectSecurityHistory>;
}

impl SecurityControlHost for Database {
    fn control_bind(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        idempotency: &str,
        deadline_ms: u64,
    ) -> Result<ObjectSecurityAnchorRegistration> {
        self.bind_object_security_anchor(principal, authority, idempotency, deadline_ms)
    }
    fn control_publish_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        idempotency: &str,
        request: &ObjectPolicyPublishRequest,
    ) -> Result<ManagedWriteResponse> {
        self.publish_object_policy(principal, idempotency, request)
    }
    fn control_history(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        source: Arc<DirectorySecurityAnchors>,
        work: ResourceBudget,
    ) -> Result<PreparedObjectSecurityHistory> {
        self.prepare_object_security_history(
            &self.trusted_host_security_history_maintenance(),
            principal,
            authority,
            source,
            work,
        )
    }
}
impl SecurityControlHost for EncryptedDatabase {
    fn control_bind(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        idempotency: &str,
        deadline_ms: u64,
    ) -> Result<ObjectSecurityAnchorRegistration> {
        self.bind_object_security_anchor(principal, authority, idempotency, deadline_ms)
    }
    fn control_publish_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        idempotency: &str,
        request: &ObjectPolicyPublishRequest,
    ) -> Result<ManagedWriteResponse> {
        self.publish_object_policy(principal, idempotency, request)
    }
    fn control_history(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        source: Arc<DirectorySecurityAnchors>,
        work: ResourceBudget,
    ) -> Result<PreparedObjectSecurityHistory> {
        self.prepare_object_security_history(
            &self.trusted_host_security_history_maintenance(),
            principal,
            authority,
            source,
            work,
        )
        .map(EncryptedPreparedObjectSecurityHistory::into_inner)
    }
}
