//! Explicit CAS: never infer the active generation or retry an uncertain switch.
use super::*;

impl Client {
    pub async fn activate_retention_generation(
        &self,
        generation: u64,
        key: impl Into<String>,
        request: &RetentionSwitchBody,
    ) -> Result<RetentionWriteResponse, ClientError> {
        self.activate_retention_generation_with_options(generation, request, keyed(key))
            .await
    }

    pub async fn activate_retention_generation_with_options(
        &self,
        generation: u64,
        request: &RetentionSwitchBody,
        options: RequestOptions,
    ) -> Result<RetentionWriteResponse, ClientError> {
        request
            .into_request(generation)
            .validate(false)
            .map_err(|_| invalid())?;
        self.retention_write(
            Endpoint::activate_retention_generation(generation)?,
            request,
            options,
            Some(generation),
            RetentionLifecycleState::Active,
        )
        .await
    }

    pub async fn rollback_retention_generation(
        &self,
        generation: u64,
        key: impl Into<String>,
        request: &RetentionSwitchBody,
    ) -> Result<RetentionWriteResponse, ClientError> {
        self.rollback_retention_generation_with_options(generation, request, keyed(key))
            .await
    }

    pub async fn rollback_retention_generation_with_options(
        &self,
        generation: u64,
        request: &RetentionSwitchBody,
        options: RequestOptions,
    ) -> Result<RetentionWriteResponse, ClientError> {
        request
            .into_request(generation)
            .validate(true)
            .map_err(|_| invalid())?;
        self.retention_write(
            Endpoint::rollback_retention_generation(generation)?,
            request,
            options,
            Some(generation),
            RetentionLifecycleState::Active,
        )
        .await
    }
}
