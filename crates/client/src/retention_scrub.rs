//! Fresh physical inspection: no write key, cache, retry or inferred proof.
use crate::endpoint::BodyPolicy;
use crate::{Client, ClientError, Endpoint, HttpMethod, RequestOptions, RetentionLifecycleState};
pub use cognivium_retention_control_api::{
    RetentionInspectionLimits, RetentionScrubRequest, RetentionScrubResponse, RetentionScrubScope,
};

impl Endpoint {
    pub fn scrub_retention_generation(generation: u64) -> Result<Self, ClientError> {
        if generation == 0 {
            return Err(ClientError::request("retention generation must be nonzero"));
        }
        Ok(Self::fixed(
            HttpMethod::Post,
            format!("/v1/retention/generations/{generation}/scrub"),
            false,
            BodyPolicy::Required,
        ))
    }
}

impl Client {
    pub async fn scrub_retention_generation(
        &self,
        generation: u64,
        request: &RetentionScrubRequest,
    ) -> Result<RetentionScrubResponse, ClientError> {
        self.scrub_retention_generation_with_options(generation, request, RequestOptions::default())
            .await
    }

    pub async fn scrub_retention_generation_with_options(
        &self,
        generation: u64,
        request: &RetentionScrubRequest,
        options: RequestOptions,
    ) -> Result<RetentionScrubResponse, ClientError> {
        request
            .limits
            .validate()
            .map_err(|_| ClientError::request("invalid retention inspection limits"))?;
        let endpoint = Endpoint::scrub_retention_generation(generation)?;
        let response = self
            .execute_bounded(&endpoint, Some(request), options, 4096)
            .await?;
        if response.body().len() > 2048 {
            return Err(protocol());
        }
        let receipt: RetentionScrubResponse = response.json().map_err(|_| protocol())?;
        let limits = request.limits;
        if receipt.generation != generation
            || !matches!(
                receipt.state,
                RetentionLifecycleState::Ready
                    | RetentionLifecycleState::Active
                    | RetentionLifecycleState::Retired
            )
            || !receipt.full_artifact
            || receipt.checked_artifacts == 0
            || receipt.device_write_bytes != 0
            || receipt.examined_candidates > limits.maximum_candidates
            || receipt.logical_io_bytes > limits.maximum_logical_io_bytes
            || receipt.device_read_bytes > limits.maximum_device_io_bytes
            || receipt.device_metadata_operations > limits.maximum_metadata_operations
        {
            return Err(protocol());
        }
        Ok(receipt)
    }
}

fn protocol() -> ClientError {
    ClientError::Protocol("invalid retention scrub response contract".into())
}
