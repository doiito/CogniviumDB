//! Shared server admission; physical planning still uses its actual accounts.
use super::*;
use cognivium_retention_control_api::RetentionBuildRequest;

impl RetentionRuntimeConfig {
    pub(in crate::engine) fn validate_build_request(
        self,
        request: RetentionBuildRequest,
        server_memory_bytes: usize,
    ) -> Result<usize> {
        request
            .validate()
            .map_err(|e| Error::InvalidInput(format!("{}: {}", e.code, e.message)))?;
        let invalid =
            || Error::InvalidInput("retention build exceeds configured resource limits".into());
        let candidates = usize::try_from(request.maximum_candidates).map_err(|_| invalid())?;
        let memory =
            usize::try_from(request.maximum_operation_memory_bytes).map_err(|_| invalid())?;
        if request.deadline_ms > self.open_timeout_millis
            || candidates > self.open_candidate_budget
            || memory > server_memory_bytes
            || request.maximum_metadata_operations > self.open_candidate_budget as u64
            || [
                request.maximum_workspace_bytes,
                request.maximum_external_scratch_bytes,
                request.maximum_combined_device_bytes,
                request.maximum_logical_io_bytes,
                request.maximum_device_io_bytes,
            ]
            .into_iter()
            .any(|n| n > self.open_io_budget_bytes)
        {
            return Err(invalid());
        }
        Ok(candidates)
    }
}
