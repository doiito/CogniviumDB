use super::*;

impl Database {
    /// Publish a signed rule through the ordinary integration WAL. The caller
    /// must hold a trusted principal authorized by the current object policy.
    pub fn publish_hook_rule(
        &self,
        principal: &ObjectPolicyPrincipal,
        idempotency_key: &str,
        request: &HookRulePublishRequest,
    ) -> Result<ManagedWriteResponse> {
        let prepared = prepare_hook_rule_publication(
            self.resource_governor.retained_memory(),
            principal,
            idempotency_key,
            request,
        )?;
        let _commit_guard = self.lock_commit()?;
        let current = self.load_current_object_policy(prepared.tenant(), prepared.deadline())?;
        prepared.authorize(principal, current.as_ref())?;
        if let Some(replay) = self.integration_replay_for_request(
            prepared.tenant(),
            prepared.idempotency_key(),
            prepared.request_digest(),
        )? {
            return Ok(replay);
        }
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
        } = prepared.finish()?;
        Ok(self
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
            .0)
    }
}
