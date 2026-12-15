use super::*;

impl Database {
    /// Durably advances one tenant's Hook signing authority. The caller must
    /// separately install an operator v2 snapshot containing the exact planned
    /// current/next head pair before opening the database.
    pub fn rotate_hook_trust(
        &self,
        principal: &ObjectPolicyPrincipal,
        idempotency_key: &str,
        request: &HookTrustTransitionRequest,
    ) -> Result<ManagedWriteResponse> {
        let deadline = deadline(request.deadline_ms)?;
        validate_integration_identity(&principal.tenant, idempotency_key)?;
        let document = crate::engine::hook_trust::validate_change(&request.change)?;
        if document.tenant != principal.tenant {
            return Err(Error::InvalidInput(
                "Hook trust transition tenant differs from the principal".into(),
            ));
        }
        let _ownership = validation::reserve(
            self.resource_governor.retained_memory(),
            crate::engine::hook_trust::change_bytes(&request.change)?,
        )?;
        let _commit_guard = self.lock_commit()?;
        self.load_current_object_policy(&principal.tenant, deadline)?
            .ok_or(Error::Forbidden)?
            .authorize_management(principal, deadline)?;
        let mut writer = cognivium_common::stream_io::DigestWriter::default();
        serde_json::to_writer(
            &mut writer,
            &(
                "cognivium.hook-trust.rotate.v1",
                &principal.tenant,
                &principal.subject,
                principal.identity_generation,
                &principal.context_digest,
                &request.change,
            ),
        )?;
        let digest = Digest::from_blake3_bytes(writer.finish().0).value;
        if let Some(replay) =
            self.integration_replay_for_request(&principal.tenant, idempotency_key, &digest)?
        {
            return Ok(replay);
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let aggregate_id = crate::engine::hook_trust::identity(&principal.tenant);
        Ok(self
            .commit_integration_with_resources(
                &principal.tenant,
                idempotency_key,
                IntegrationOperation::RotateHookTrust {
                    change: Box::new(request.change.clone()),
                },
                "security.hook.trust.rotate",
                "security.hook.trust.rotated",
                &aggregate_id,
                document.generation,
                &principal.subject,
                Some(digest),
                Some(deadline),
                None,
                None,
                None,
                None,
            )?
            .0)
    }
}
