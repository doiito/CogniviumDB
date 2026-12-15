//! Public control delegates to the original typed durable switch owners.
use super::*;
use cognivium_retention_control_api::RetentionSwitchRequest;

impl EncryptedDatabase {
    pub fn activate_retention_generation(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionSwitchRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<RetentionWriteReceipt> {
        self.switch_retention_generation_verified(
            tenant,
            key,
            request,
            scope,
            caller_deadline,
            false,
            None,
        )
    }

    pub fn rollback_retention_generation(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionSwitchRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<RetentionWriteReceipt> {
        self.switch_retention_generation_verified(
            tenant,
            key,
            request,
            scope,
            caller_deadline,
            true,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn switch_retention_generation_verified(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionSwitchRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
        rollback: bool,
        authorization: Option<&dyn crate::QueryIdentityVerifier>,
    ) -> Result<RetentionWriteReceipt> {
        write::validate_identity(tenant, key)?;
        request.validate(rollback).map_err(write::invalid)?;
        write::validate_switch_limits(self.config.retention_runtime, request.limits)?;
        // The original initial verifier runs before this reservation. The same
        // verifier still guards the final commit; no extra verification phase.
        let reserve_response = || {
            self.resources
                .retention_control_memory
                .reserve(1024)
                .map_err(crate::engine::retention_control::read_error)
        };
        if rollback || request.expected_active.is_some() {
            self.runtime
                .switch_existing_retention_generation_with_response(
                    key,
                    *request,
                    rollback,
                    scope,
                    caller_deadline,
                    reserve_response,
                    authorization,
                )
        } else {
            self.runtime
                .activate_first_retention_generation_with_response(
                    key,
                    *request,
                    scope,
                    caller_deadline,
                    reserve_response,
                    authorization,
                )
        }
    }
}
