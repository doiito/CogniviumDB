//! Typed policy and signed Hook Rule operations for the encrypted owner.

use std::sync::Arc;

use cognivium_common::{Deadline, SharedMemoryBudget};

use super::security_commit::SecurityWriteKind;
use super::{EncryptedDatabaseRuntime, common_ready_head_locked, require_commit_owners};
use crate::engine::{
    EncryptedObjectPolicyLease, Error, ObjectPolicyLease, ObjectPolicyPrincipal, Result,
    instance::DatabaseInstance, object_policy,
};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn current_object_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        deadline: Deadline,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<EncryptedObjectPolicyLease> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        let lease = object_policy::load_encrypted_object_policy(
            &inner.replayed.storage,
            &inner.replayed.state,
            instance.clone(),
            memory,
            principal.tenant(),
            deadline,
        )?
        .ok_or_else(|| {
            if principal.bootstrap_unscoped() {
                Error::NotFound
            } else {
                Error::Forbidden
            }
        })?;
        lease.authorize_management(principal, deadline)?;
        lease.verify_owner(instance, memory)?;
        lease.verify_current_state(&inner.replayed.state)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(EncryptedObjectPolicyLease::new(lease))
    }

    pub(in crate::engine) fn verify_object_policy_lease(
        &self,
        lease: &ObjectPolicyLease,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<()> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        lease.verify_owner(instance, memory)?;
        lease.verify_current_state(&inner.replayed.state)
    }

    pub(in crate::engine) fn publish_object_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        prepared: object_policy::PreparedPolicyPublication,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let inner = self.lock_security_plan(SecurityWriteKind::Management)?;
        common_ready_head_locked(&inner)?;
        let current = object_policy::load_encrypted_object_policy(
            &inner.replayed.storage,
            &inner.replayed.state,
            instance.clone(),
            memory,
            prepared.tenant(),
            prepared.deadline(),
        )?;
        prepared.authorize(principal, current.as_ref())?;
        if let Some(response) = inner.coordinator.replay_for_request(
            &inner.replayed.state,
            prepared.tenant(),
            prepared.idempotency_key(),
            prepared.request_digest(),
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let plan = prepared.finish(current.as_ref(), &inner.replayed.state.object_policies)?;
        let owned = plan.into_record(&inner.replayed.state)?;
        self.commit_security_plan(inner, owned, current, instance, memory)
    }

    pub(in crate::engine) fn publish_hook_rule(
        &self,
        principal: &ObjectPolicyPrincipal,
        prepared: object_policy::PreparedHookRulePublication,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let inner = self.lock_security_plan(SecurityWriteKind::Management)?;
        common_ready_head_locked(&inner)?;
        let current = object_policy::load_encrypted_object_policy(
            &inner.replayed.storage,
            &inner.replayed.state,
            instance.clone(),
            memory,
            prepared.tenant(),
            prepared.deadline(),
        )?;
        prepared.authorize(principal, current.as_ref())?;
        if let Some(response) = inner.coordinator.replay_for_request(
            &inner.replayed.state,
            prepared.tenant(),
            prepared.idempotency_key(),
            prepared.request_digest(),
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let plan = prepared.finish()?;
        let owned = plan.into_record(&inner.replayed.state)?;
        self.commit_security_plan(inner, owned, current, instance, memory)
    }

    pub(in crate::engine) fn hook_rule_commit_receipt(
        &self,
        principal: &ObjectPolicyPrincipal,
        prepared: object_policy::PreparedHookRulePublication,
        response: cognivium_resource_api::ManagedWriteResponse,
        instance: &Arc<DatabaseInstance>,
        memory: &SharedMemoryBudget,
    ) -> Result<crate::engine::EncryptedHookRuleCommitReceipt> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        let current = object_policy::load_encrypted_object_policy(
            &inner.replayed.storage,
            &inner.replayed.state,
            instance.clone(),
            memory,
            prepared.tenant(),
            prepared.deadline(),
        )?;
        prepared.authorize(principal, current.as_ref())?;
        let replay = inner
            .coordinator
            .replay_for_request(
                &inner.replayed.state,
                prepared.tenant(),
                prepared.idempotency_key(),
                prepared.request_digest(),
            )?
            .ok_or_else(|| {
                crate::engine::corrupt_message(
                    "encrypted Hook Rule receipt lacks its idempotency response",
                )
            })?;
        if replay.id != response.id
            || replay.version != response.version
            || replay.commit_seq != response.commit_seq
        {
            return Err(crate::engine::corrupt_message(
                "encrypted Hook Rule receipt response changed",
            ));
        }
        let record = crate::engine::encrypted_commit_receipt::load_integration_record(
            &inner.replayed.storage,
            &inner.replayed.state,
            response.commit_seq,
            prepared.deadline(),
        )?;
        let stamp = inner
            .replayed
            .state
            .hooks
            .stamp(prepared.tenant(), prepared.stage());
        crate::engine::encrypted_commit_receipt::hook_rule_receipt(
            record,
            response,
            prepared.tenant(),
            prepared.idempotency_key(),
            prepared.request_digest(),
            prepared.stage(),
            prepared.generation(),
            stamp,
            memory,
        )
    }
}
