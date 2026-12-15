//! Trusted host configuration and staged native registration. This WAL fence
//! does not create/update an independent source or grant active data access.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
mod planner;
pub(in crate::engine) use planner::{
    PreparedAnchorBinding, prepare_anchor_binding, require_unbound_anchor,
};

pub(super) const OWNED_BYTES: usize = 8 * 1024 * 1024;
pub(super) const MAXIMUM_RECORD_BYTES: usize = 16 * 1024;

/// A host-selected authority identifier, never Deserialize from a request.
pub struct ObjectSecurityAnchorAuthority {
    pub(super) name: String,
}
impl std::fmt::Debug for ObjectSecurityAnchorAuthority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectSecurityAnchorAuthority")
            .finish_non_exhaustive()
    }
}
impl ObjectSecurityAnchorAuthority {
    /// Only trusted host configuration may choose the independent authority.
    /// A network adapter must obtain this from its configured publisher, not body.
    pub fn trusted_host(name: &str) -> Result<Self> {
        if !validation::valid_identity(name) {
            return Err(Error::InvalidInput("anchor authority is invalid".into()));
        }
        Ok(Self { name: name.into() })
    }
}
pub(super) fn authority_digest(authority: &str) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.security-anchor.authority.v1\0");
    hash.update(&(authority.len() as u64).to_le_bytes());
    hash.update(authority.as_bytes());
    *hash.finalize().as_bytes()
}
pub(super) fn identity(tenant: &str, authority: &str) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.security-anchor.identity.v1\0");
    for value in [tenant, authority] {
        hash.update(&(value.len() as u64).to_le_bytes());
        hash.update(value.as_bytes());
    }
    format!("security-anchor:{}", hash.finalize().to_hex())
}
pub(in crate::engine) fn reserve_owned(memory: &SharedMemoryBudget) -> Result<MemoryReservation> {
    memory
        .reserve(OWNED_BYTES)
        .map_err(|_| Error::Backpressure {
            code: "OBJECT_SECURITY_ANCHOR_MEMORY".into(),
            message: "security anchor shared memory exhausted".into(),
        })
}
pub(super) fn request_digest(
    tenant: &str,
    subject: &str,
    b: &ObjectSecurityAnchorBinding,
) -> Result<String> {
    let mut sink = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(
        &mut sink,
        &(
            "cognivium.security-anchor.bind.request.v1",
            tenant,
            subject,
            &b.authority,
            b.identity_generation,
            &b.context_digest,
            &b.request_agent,
            &b.request_purpose,
            &b.request_workspace,
            b.deadline_ms,
        ),
    )?;
    Ok(blake3::Hash::from_bytes(sink.finish().0)
        .to_hex()
        .to_string())
}
pub(super) fn fingerprint(record: &IntegrationRecord) -> Result<[u8; 32]> {
    let mut sink = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut sink, record)?;
    let (digest, bytes) = sink.finish();
    if bytes > MAXIMUM_RECORD_BYTES as u64 {
        return Err(corrupt_message("anchor record exceeds its bound"));
    }
    Ok(digest)
}
pub(super) fn validate_record(
    record: &IntegrationRecord,
    memory: &SharedMemoryBudget,
) -> Result<MemoryReservation> {
    let owner = reserve_owned(memory)?;
    let IntegrationOperation::BindObjectSecurityAnchor { binding: b } = &record.operation else {
        return Err(corrupt_message("unexpected anchor operation"));
    };
    let id = identity(&record.tenant_id, &b.authority);
    if !validation::valid_identity(&b.authority)
        || !validation::valid_identity(&record.tenant_id)
        || !validation::valid_identity(&record.audit.subject)
        || !validation::valid_auxiliary(&record.idempotency_key)
        || !validation::valid_auxiliary(&record.audit.id)
        || b.identity_generation == 0
        || !validation::valid_digest(&b.context_digest)
        || [&b.request_agent, &b.request_purpose, &b.request_workspace]
            .into_iter()
            .flatten()
            .any(|s| !validation::valid_identity(s))
        || b.request_workspace.is_some()
        || !(1..=30_000).contains(&b.deadline_ms)
        || record.format_version != 1
        || record.commit_seq == 0
        || b.policy_generation == 0
        || b.policy_digest == [0; 32]
        || b.predecessor.generation == 0
        || b.predecessor.digest == [0; 32]
        || b.predecessor.labels_root == [0; 32]
        || b.predecessor.commit_seq == 0
        || b.predecessor.commit_seq >= record.commit_seq
        || record.request_digest.as_deref()
            != Some(request_digest(&record.tenant_id, &record.audit.subject, b)?.as_str())
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.action != "security.anchor.bind"
        || record.audit.outcome != "committed"
        || record.audit.object_ids != [id.clone()]
        || record.audit.timestamp != record.committed_at
        || record.outbox.as_ref().is_none_or(|o| {
            !validation::valid_auxiliary(&o.id)
                || o.tenant_id != record.tenant_id
                || o.commit_seq != record.commit_seq
                || o.aggregate_id != id
                || o.event_type != "security.anchor.bound"
                || o.created_at != record.committed_at
        })
    {
        return Err(corrupt_message("anchor durable envelope is invalid"));
    }
    fingerprint(record)?;
    Ok(owner)
}
impl Database {
    pub fn bind_object_security_anchor(
        &self,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        idempotency_key: &str,
        deadline_ms: u64,
    ) -> Result<ObjectSecurityAnchorRegistration> {
        let prepared = prepare_anchor_binding(
            self.resource_governor.retained_memory(),
            principal,
            authority,
            idempotency_key,
            deadline_ms,
        )?;
        let _guard = self.try_lock_commit()?;
        let policy = self
            .load_current_object_policy(prepared.tenant(), prepared.deadline())?
            .ok_or(Error::Forbidden)?;
        policy.verify_current(self)?;
        let plan = prepared.authorize_and_plan(principal, &policy)?;
        if let Some(replay) = self.integration_replay_for_request(
            &plan.tenant,
            &plan.idempotency_key,
            &plan.request_digest,
        )? {
            return Ok(ObjectSecurityAnchorRegistration {
                result: replay,
                activation: ObjectSecurityAnchorActivation::DurableStaged,
            });
        }
        {
            let state = self.object_policy_state()?;
            require_unbound_anchor(&state.object_policies, &plan.tenant)?;
        }
        policy.verify_current(self)?;
        plan.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let PlannedPolicyIntegration {
            tenant,
            idempotency_key,
            operation,
            action,
            event_type,
            aggregate_id,
            version,
            audit_subject,
            request_digest,
            deadline,
            _ownership,
        } = plan;
        let result = self
            .commit_integration_with_resources(
                &tenant,
                &idempotency_key,
                operation,
                action,
                event_type,
                &aggregate_id,
                version,
                &audit_subject,
                Some(request_digest),
                Some(deadline),
                None,
                None,
                None,
                None,
            )?
            .0;
        drop(_ownership);
        Ok(ObjectSecurityAnchorRegistration {
            result,
            activation: ObjectSecurityAnchorActivation::DurableStaged,
        })
    }
}
