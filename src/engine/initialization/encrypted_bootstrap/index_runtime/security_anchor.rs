//! Typed staged binding under the original authenticated transaction owner.
use super::security_commit::SecurityWriteKind;
use super::{EncryptedDatabaseRuntime, common_ready_head_locked, require_commit_owners};
use crate::engine::{
    Error, ObjectPolicyPrincipal, Result, instance::DatabaseInstance, object_policy,
};
use crate::model::{ObjectSecurityAnchorActivation, ObjectSecurityAnchorRegistration};
use cognivium_common::SharedMemoryBudget;
use std::sync::Arc;
mod read;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn bind_object_security_anchor(
        &self,
        principal: &ObjectPolicyPrincipal,
        prepared: object_policy::PreparedAnchorBinding,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<ObjectSecurityAnchorRegistration> {
        prepared
            .deadline()
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        let inner = self.lock_security_plan(SecurityWriteKind::AnchorBinding)?;
        common_ready_head_locked(&inner)?;
        let policy = object_policy::load_encrypted_object_policy(
            &inner.replayed.storage,
            &inner.replayed.state,
            instance.clone(),
            memory,
            prepared.tenant(),
            prepared.deadline(),
        )?
        .ok_or(Error::Forbidden)?;
        policy.verify_owner(instance, memory)?;
        policy.verify_current_state(&inner.replayed.state)?;
        let plan = prepared.authorize_and_plan(principal, &policy)?;
        // A revoked administrator cannot replay a previously committed request.
        if let Some(result) = inner.coordinator.replay_for_request(
            &inner.replayed.state,
            &plan.tenant,
            &plan.idempotency_key,
            &plan.request_digest,
        )? {
            return Ok(ObjectSecurityAnchorRegistration {
                result,
                activation: ObjectSecurityAnchorActivation::DurableStaged,
            });
        }
        object_policy::require_unbound_anchor(&inner.replayed.state.object_policies, &plan.tenant)?;
        require_commit_owners(&inner)?;
        let owned = plan.into_record(&inner.replayed.state)?;
        let result = self.commit_security_plan(inner, owned, Some(policy), instance, memory)?;
        Ok(ObjectSecurityAnchorRegistration {
            result,
            activation: ObjectSecurityAnchorActivation::DurableStaged,
        })
    }

    fn lock_security_anchor(&self) -> Result<std::sync::MutexGuard<'_, super::Inner>> {
        self.lock_security_plan(SecurityWriteKind::AnchorBinding)
    }
}
