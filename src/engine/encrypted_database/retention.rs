//! Trusted embedded control shares the ordinary semantic/owned-response contract.
use super::*;
mod catch_up;
mod switch;
use crate::engine::initialization::{
    EncryptedRetentionBuildFault as BuildFault, EncryptedRetentionBuildRequest as BuildRequest,
};
use crate::engine::retention_control::{
    RetentionBuildFailure, RetentionBuildProgress, RetentionBuildReceipt, RetentionManageScope,
    RetentionWriteReceipt, write,
};
pub use catch_up::EncryptedRetentionCaughtUpGeneration;
use cognivium_retention_control_api::{
    RetentionBuildRequest, RetentionLifecycleState, RetentionRegisterRequest,
};

#[cfg(test)]
mod active_commit_probe;

impl EncryptedDatabase {
    pub fn register_retention_generation(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionRegisterRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<RetentionWriteReceipt> {
        self.register_retention_generation_verified(
            tenant,
            key,
            request,
            scope,
            caller_deadline,
            None,
        )
    }

    pub(crate) fn register_retention_generation_verified(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionRegisterRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
        authorization: Option<&dyn crate::QueryIdentityVerifier>,
    ) -> Result<RetentionWriteReceipt> {
        write::validate_identity(tenant, key)?;
        request.validate().map_err(write::invalid)?;
        let deadline = write::deadline(caller_deadline, request.deadline_ms)?;
        if let Some(authorization) = authorization {
            authorization.verify(deadline)?;
        }
        let _input = self
            .resources
            .retention_control_memory
            .reserve(2 * 64 * 1024 + 16 * 1024)
            .map_err(crate::engine::retention_control::read_error)?;
        let response = self
            .resources
            .retention_control_memory
            .reserve(1024)
            .map_err(crate::engine::retention_control::read_error)?;
        let transaction = self.runtime.register_retention_generation_control(
            key,
            request,
            scope,
            deadline,
            authorization,
        )?;
        write::receipt(transaction, RetentionLifecycleState::Building, response)
    }

    pub fn build_retention_generation(
        &self,
        tenant: &str,
        generation: u64,
        key: &str,
        request: &RetentionBuildRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> std::result::Result<RetentionBuildReceipt, RetentionBuildFailure> {
        self.build_retention_generation_verified(
            tenant,
            generation,
            key,
            request,
            scope,
            caller_deadline,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_retention_generation_verified(
        &self,
        tenant: &str,
        generation: u64,
        key: &str,
        request: &RetentionBuildRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
        authorization: Option<&dyn crate::QueryIdentityVerifier>,
    ) -> std::result::Result<RetentionBuildReceipt, RetentionBuildFailure> {
        write::validate_identity(tenant, key).map_err(RetentionBuildFailure::unstarted)?;
        request
            .validate()
            .map_err(write::invalid)
            .map_err(RetentionBuildFailure::unstarted)?;
        if generation == 0 {
            return Err(RetentionBuildFailure::unstarted(Error::InvalidInput(
                "generation must be nonzero".into(),
            )));
        }
        let deadline = caller_deadline.min(Deadline::after(std::time::Duration::from_millis(
            request.deadline_ms,
        )));
        let input = self
            .resources
            .retention_control_memory
            .reserve(2 * 64 * 1024 + 16 * 1024)
            .map_err(crate::engine::retention_control::read_error)
            .map_err(RetentionBuildFailure::unstarted)?;
        let response = self
            .resources
            .retention_control_memory
            .reserve(1024)
            .map_err(crate::engine::retention_control::read_error)
            .map_err(RetentionBuildFailure::unstarted)?;
        let digest = write::build_digest(scope, generation, *request);
        let mut progress = RetentionBuildProgress::default();
        let result = self.runtime.build_ready_retention_generation_observed(
            BuildRequest {
                authorization,
                generation,
                key,
                subject: scope.subject(),
                digest: &digest,
                limits: *request,
                deadline,
            },
            BuildFault::None,
            &mut progress,
        );
        drop(input);
        match result {
            Ok(built) => write::receipt(built.response, RetentionLifecycleState::Ready, response)
                .map(|logical| RetentionBuildReceipt::new(logical, built.progress))
                .map_err(RetentionBuildFailure::unstarted),
            Err(error) => Err(RetentionBuildFailure::new(error, progress, Some(response))),
        }
    }

    pub(crate) fn reserve_retention_http(
        &self,
        bytes: usize,
    ) -> Result<cognivium_common::MemoryReservation> {
        self.resources
            .retention_control_memory
            .reserve(bytes)
            .map_err(crate::engine::retention_control::read_error)
    }
    pub(crate) fn encode_retention_http(
        &self,
        value: &impl serde::Serialize,
        maximum: usize,
        deadline: Deadline,
    ) -> Result<bytes::Bytes> {
        crate::wire_json::encode_governed(
            value,
            &self.resources.retention_control_memory,
            maximum,
            deadline,
        )
    }
    pub(crate) fn retention_database_id(&self) -> [u8; 16] {
        self.config
            .encryption
            .as_ref()
            .expect("encrypted admission profile")
            .database_id()
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(in crate::engine) use tests::switch_visibility::probe_public_visibility as retention_visibility_public_probe_for_test;
