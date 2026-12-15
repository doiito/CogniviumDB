use super::*;
use crate::engine::initialization::EncryptedRetentionCandidate;
use crate::engine::retention_control::RetentionCatchUpReceipt;
use cognivium_retention_control_api::{
    MAX_RETENTION_CATCH_UP_RESPONSE_BYTES, RetentionCatchUpRequest, RetentionCatchUpResponse,
};

/// A real encrypted candidate, physical lease, exclusive preparation permit,
/// and cumulative accounts. Drop releases all ownership; no durable mutation.
///
/// ```compile_fail
/// fn require_clone<T: Clone>() {}
/// require_clone::<cogniviumdb::EncryptedRetentionCaughtUpGeneration<'static>>();
/// ```
/// ```compile_fail
/// fn require_wire<T: serde::Serialize>() {}
/// require_wire::<cogniviumdb::EncryptedRetentionCaughtUpGeneration<'static>>();
/// ```
/// ```compile_fail
/// fn require_wire<T: serde::de::DeserializeOwned>() {}
/// require_wire::<cogniviumdb::EncryptedRetentionCaughtUpGeneration<'static>>();
/// ```
#[must_use = "advance, refresh Active, or drop to release the candidate and permit"]
pub struct EncryptedRetentionCaughtUpGeneration<'a> {
    candidate: EncryptedRetentionCandidate<'a>,
    // Retained for consuming lifecycle commands, never serialized as authority.
    _identity: [u8; 32],
}

impl std::fmt::Debug for EncryptedRetentionCaughtUpGeneration<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EncryptedRetentionCaughtUpGeneration { capability: opaque }")
    }
}

impl EncryptedDatabase {
    pub fn catch_up_retention_generation<'a>(
        &'a self,
        tenant: &str,
        request: &RetentionCatchUpRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<EncryptedRetentionCaughtUpGeneration<'a>> {
        self.catch_up_retention_generation_verified(tenant, request, scope, caller_deadline, None)
    }

    pub(crate) fn catch_up_retention_generation_verified<'a>(
        &'a self,
        tenant: &str,
        request: &RetentionCatchUpRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
        authorization: Option<&dyn crate::QueryIdentityVerifier>,
    ) -> Result<EncryptedRetentionCaughtUpGeneration<'a>> {
        crate::engine::retention_control::ensure_system(tenant)?;
        request.validate().map_err(write::invalid)?;
        write::validate_switch_limits(self.config.retention_runtime, request.limits)?;
        let deadline = write::deadline(caller_deadline, request.limits.deadline_ms)?;
        if let Some(authorization) = authorization {
            authorization.verify(deadline)?;
        }
        let response = self
            .resources
            .retention_control_memory
            .reserve(MAX_RETENTION_CATCH_UP_RESPONSE_BYTES)
            .map_err(crate::engine::retention_control::read_error)?;
        let candidate = self
            .runtime
            .catch_up_retention_generation(request, deadline, response)?;
        Ok(EncryptedRetentionCaughtUpGeneration {
            candidate,
            _identity: scope.fingerprint(),
        })
    }
}

impl EncryptedRetentionCaughtUpGeneration<'_> {
    #[cfg(test)]
    pub(in crate::engine) fn replace_origin_for_test(&mut self, foreign: &Self, field: usize) {
        self.candidate
            .replace_origin_for_test(&foreign.candidate, field);
    }

    /// Uses the same absolute endpoint and cumulative logical/device accounts.
    pub fn advance(mut self) -> Result<Self> {
        self.candidate = self.candidate.advance()?;
        Ok(self)
    }

    pub fn response(&self) -> Result<RetentionCatchUpResponse> {
        self.candidate.response()
    }

    /// Replaces the volatile Active provider in its original runtime, without WAL.
    pub fn refresh_active(self) -> Result<RetentionCatchUpReceipt> {
        self.candidate.refresh_active()
    }
}
