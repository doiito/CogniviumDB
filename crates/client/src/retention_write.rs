//! Explicit one-attempt commands. Preserve the key/request after uncertainty.
use cognivium_retention_control_api::RetentionLifecycleState;
pub use cognivium_retention_control_api::{
    RetentionBuildIoProgress, RetentionBuildProgressResponse, RetentionBuildRequest,
    RetentionFailRequest, RetentionRegisterRequest, RetentionSwitchBody, RetentionSwitchLimits,
    RetentionWriteResponse,
};
use serde::Serialize;

use crate::operations::keyed;
use crate::{Client, ClientError, Endpoint, RequestOptions};

mod endpoint;
mod progress;
mod switch;

impl Client {
    pub async fn register_retention_generation(
        &self,
        key: impl Into<String>,
        request: &RetentionRegisterRequest,
    ) -> Result<RetentionWriteResponse, ClientError> {
        self.register_retention_generation_with_options(request, keyed(key))
            .await
    }

    pub async fn register_retention_generation_with_options(
        &self,
        request: &RetentionRegisterRequest,
        options: RequestOptions,
    ) -> Result<RetentionWriteResponse, ClientError> {
        request.validate().map_err(|_| invalid())?;
        self.retention_write(
            Endpoint::register_retention_generation(),
            request,
            options,
            None,
            RetentionLifecycleState::Building,
        )
        .await
    }

    pub async fn build_retention_generation(
        &self,
        generation: u64,
        key: impl Into<String>,
        request: &RetentionBuildRequest,
    ) -> Result<RetentionWriteResponse, ClientError> {
        self.build_retention_generation_with_options(generation, request, keyed(key))
            .await
    }

    pub async fn build_retention_generation_with_options(
        &self,
        generation: u64,
        request: &RetentionBuildRequest,
        options: RequestOptions,
    ) -> Result<RetentionWriteResponse, ClientError> {
        request.validate().map_err(|_| invalid())?;
        self.retention_write(
            Endpoint::build_retention_generation(generation)?,
            request,
            options,
            Some(generation),
            RetentionLifecycleState::Ready,
        )
        .await
    }

    pub async fn fail_retention_generation(
        &self,
        generation: u64,
        key: impl Into<String>,
        request: &RetentionFailRequest,
    ) -> Result<RetentionWriteResponse, ClientError> {
        self.fail_retention_generation_with_options(generation, request, keyed(key))
            .await
    }

    pub async fn fail_retention_generation_with_options(
        &self,
        generation: u64,
        request: &RetentionFailRequest,
        options: RequestOptions,
    ) -> Result<RetentionWriteResponse, ClientError> {
        request.validate().map_err(|_| invalid())?;
        self.retention_write(
            Endpoint::fail_retention_generation(generation)?,
            request,
            options,
            Some(generation),
            RetentionLifecycleState::Failed,
        )
        .await
    }

    async fn retention_write(
        &self,
        endpoint: Endpoint,
        request: &impl Serialize,
        options: RequestOptions,
        generation: Option<u64>,
        state: RetentionLifecycleState,
    ) -> Result<RetentionWriteResponse, ClientError> {
        let key = options.idempotency_key.as_deref().ok_or_else(invalid)?;
        if key.is_empty()
            || key.len() > 512
            || key.trim() != key
            || key.bytes().any(|b| b.is_ascii_control())
        {
            return Err(invalid());
        }
        // Includes bounded errors/progress. The configured smaller client cap
        // remains authoritative; success has its own stricter wire contract.
        let response = self
            .execute_bounded(&endpoint, Some(request), options, 4096)
            .await?;
        if response.body().len() > 2048 {
            return Err(protocol());
        }
        let receipt: RetentionWriteResponse = response.json().map_err(|_| protocol())?;
        if receipt.generation == 0
            || generation.is_some_and(|g| g != receipt.generation)
            || receipt.commit_seq == 0
            || receipt.state != state
            || receipt.trace_id.is_empty()
            || receipt.trace_id.len() > 128
            || receipt.trace_id.trim() != receipt.trace_id
            || receipt.trace_id.bytes().any(|b| b.is_ascii_control())
        {
            return Err(protocol());
        }
        Ok(receipt)
    }
}

fn invalid() -> ClientError {
    ClientError::request("invalid retention write request or key")
}
fn protocol() -> ClientError {
    ClientError::Protocol("invalid retention write response contract".into())
}
