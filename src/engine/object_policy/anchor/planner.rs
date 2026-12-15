//! One typed staged-binding plan for plaintext and authenticated encrypted hosts.
use super::*;
#[cfg(test)]
mod tests;

pub(in crate::engine) struct PreparedAnchorBinding {
    tenant: String,
    subject: String,
    idempotency_key: String,
    authority: String,
    identity_generation: u64,
    context_digest: Digest,
    agent: Option<String>,
    purpose: Option<String>,
    deadline_ms: u64,
    deadline: Deadline,
    ownership: MemoryReservation,
}

pub(in crate::engine) fn prepare_anchor_binding(
    memory: &SharedMemoryBudget,
    principal: &ObjectPolicyPrincipal,
    authority: &ObjectSecurityAnchorAuthority,
    idempotency_key: &str,
    deadline_ms: u64,
) -> Result<PreparedAnchorBinding> {
    let deadline = deadline(deadline_ms)?;
    validate_integration_identity(&principal.tenant, idempotency_key)?;
    if !validation::valid_auxiliary(idempotency_key) || principal.workspace.is_some() {
        return Err(Error::Forbidden);
    }
    let ownership = reserve_owned(memory)?;
    Ok(PreparedAnchorBinding {
        tenant: principal.tenant.clone(),
        subject: principal.subject.clone(),
        idempotency_key: idempotency_key.into(),
        authority: authority.name.clone(),
        identity_generation: principal.identity_generation,
        context_digest: principal.context_digest.clone(),
        agent: principal.agent.clone(),
        purpose: principal.purpose.clone(),
        deadline_ms,
        deadline,
        ownership,
    })
}

impl PreparedAnchorBinding {
    pub(in crate::engine) fn tenant(&self) -> &str {
        &self.tenant
    }
    pub(in crate::engine) fn deadline(&self) -> Deadline {
        self.deadline
    }

    /// Authorization precedes replay; native authority immutability is checked
    /// after replay by the host while it still owns its transaction gate.
    pub(in crate::engine) fn authorize_and_plan(
        self,
        principal: &ObjectPolicyPrincipal,
        current: &ObjectPolicyLease,
    ) -> Result<PlannedPolicyIntegration> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if self.tenant != principal.tenant
            || self.subject != principal.subject
            || self.identity_generation != principal.identity_generation
            || self.context_digest != principal.context_digest
            || self.agent != principal.agent
            || self.purpose != principal.purpose
            || principal.workspace.is_some()
            || current.tenant() != self.tenant
        {
            return Err(Error::Forbidden);
        }
        current.authorize_management(principal, self.deadline)?;
        let binding = ObjectSecurityAnchorBinding {
            decode_owner: None,
            authority: self.authority,
            predecessor: current.security_receipt().predecessor(),
            policy_generation: current.generation(),
            policy_digest: current.digest(),
            identity_generation: self.identity_generation,
            context_digest: self.context_digest,
            request_agent: self.agent,
            request_purpose: self.purpose,
            request_workspace: None,
            deadline_ms: self.deadline_ms,
        };
        let digest = request_digest(&self.tenant, &self.subject, &binding)?;
        Ok(PlannedPolicyIntegration {
            aggregate_id: identity(&self.tenant, &binding.authority),
            tenant: self.tenant,
            idempotency_key: self.idempotency_key,
            operation: IntegrationOperation::BindObjectSecurityAnchor {
                binding: Box::new(binding),
            },
            action: "security.anchor.bind",
            event_type: "security.anchor.bound",
            version: 1,
            audit_subject: self.subject,
            request_digest: digest,
            deadline: self.deadline,
            _ownership: self.ownership,
        })
    }
}

pub(in crate::engine) fn require_unbound_anchor(
    catalog: &PolicyCatalog,
    tenant: &str,
) -> Result<()> {
    if catalog.anchor_authority(tenant)?.is_some() {
        return Err(Error::Conflict("security anchor is already bound".into()));
    }
    Ok(())
}
