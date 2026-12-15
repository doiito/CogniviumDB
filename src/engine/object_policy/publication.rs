use super::*;

impl Database {
    pub fn publish_object_policy(
        &self,
        principal: &ObjectPolicyPrincipal,
        idempotency_key: &str,
        request: &ObjectPolicyPublishRequest,
    ) -> Result<ManagedWriteResponse> {
        let prepared = prepare_policy_publication(
            self.resource_governor.retained_memory(),
            principal,
            idempotency_key,
            request,
        )?;
        let _commit_guard = self.try_lock_commit().map_err(|e| match e {
            Error::Backpressure { code, .. } if code == "RETENTION_WRITE_BUSY" => {
                Error::Backpressure {
                    code: "OBJECT_POLICY_WRITE_BUSY".into(),
                    message: "database commit gate is busy".into(),
                }
            }
            e => e,
        })?;
        let current = self.load_current_object_policy(prepared.tenant(), prepared.deadline())?;
        prepared.authorize(principal, current.as_ref())?;
        // Authorization is deliberately before replay: a revoked subject may
        // not use an old idempotency key as an authorization bypass.
        if let Some(replay) = self.integration_replay_for_request(
            prepared.tenant(),
            prepared.idempotency_key(),
            prepared.request_digest(),
        )? {
            return Ok(replay);
        }
        let plan = {
            let state = self.object_policy_state()?;
            prepared.finish(current.as_ref(), &state.object_policies)?
        };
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
        let response = self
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
        Ok(response)
    }
}
