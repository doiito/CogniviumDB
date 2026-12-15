//! Current trusted labels for authenticated updates, deletes and exact replays.
use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

#[allow(clippy::too_many_arguments)]
pub(in crate::engine) fn authorization(
    tenant: &str,
    current: &ResourceObject,
    policy: &ObjectPolicyLease,
    identity: AuthenticatedWriteIdentity<'_>,
    request_reason: Option<&str>,
    target: ObjectLabelTarget,
    security: ObjectSecurityState,
    proof: &AuthenticatedProof,
    labels: &StoredObjectLabels,
) -> Result<ResourceWriteAuthorization> {
    check_deadline(identity.deadline)?;
    if !matches!(
        target.kind,
        ObjectKind::Resource | ObjectKind::Entity | ObjectKind::Artifact | ObjectKind::Chunk
    ) {
        return Err(Error::Forbidden);
    }
    policy.authorize_resource_write(
        tenant,
        identity.subject,
        identity.purpose,
        identity.workspace,
        &target,
        &labels.metadata,
        identity.deadline,
    )?;
    check_deadline(identity.deadline)?;
    Ok(ResourceWriteAuthorization {
        decode_owner: None,
        target,
        expected_object_version: current.version,
        expected_object_commit: current.system_from,
        expected_label_revision: labels.revision,
        expected_label_commit: labels.commit_seq,
        predecessor: security.predecessor(),
        proof: proof
            .nodes()
            .iter()
            .map(|node| URL_SAFE_NO_PAD.encode(node))
            .collect(),
        policy_generation: policy.generation(),
        policy_digest: policy.digest(),
        identity_generation: identity.policy_generation,
        context_digest: *identity.context_digest,
        request_subject: identity.subject.to_owned(),
        request_purpose: identity.purpose.map(str::to_owned),
        request_workspace: identity.workspace.map(str::to_owned),
        request_reason: request_reason.map(str::to_owned),
        resource_list_transformation: None,
    })
}

impl Database {
    pub(in crate::engine) fn authorize_existing_resource_write(
        &self,
        tenant: &str,
        current: &ResourceObject,
        policy: &ObjectPolicyLease,
        identity: AuthenticatedWriteIdentity<'_>,
        request_reason: Option<&str>,
    ) -> Result<ResourceWriteAuthorization> {
        let deadline = identity.deadline;
        check_deadline(deadline)?;
        let target = ObjectLabelTarget::for_resource(&current.id, &current.payload);
        if !matches!(
            target.kind,
            ObjectKind::Resource | ObjectKind::Entity | ObjectKind::Artifact | ObjectKind::Chunk
        ) {
            return Err(Error::Forbidden);
        }
        let policy_security = policy.security_state(self)?;
        let state = self.object_policy_state()?;
        let head = state.commit_seq;
        let security = state
            .object_policies
            .security_state(tenant)?
            .ok_or(Error::Forbidden)?;
        drop(state);
        if policy_security != security {
            return Err(Error::Forbidden);
        }
        let (proof, labels) = runtime::load(self, tenant, &target, head, security, deadline)?;
        let labels = labels.ok_or(Error::Forbidden)?;
        let authorization = authorization(
            tenant,
            current,
            policy,
            identity,
            request_reason,
            target,
            security,
            &proof,
            &labels,
        )?;
        policy.verify_current(self)?;
        check_deadline(deadline)?;
        Ok(authorization)
    }
}
