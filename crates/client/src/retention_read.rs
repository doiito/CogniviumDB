//! Typed bounded reads. No implicit paging, retries or cursor authentication.
use cognivium_retention_control_api::{
    MAX_RETENTION_CONTINUATION_JSON_BYTES, RETENTION_CONTINUATION_VERSION,
};
pub use cognivium_retention_control_api::{
    RetentionCatalogContinuation, RetentionGenerationMetadata, RetentionGenerationsRequest,
    RetentionGenerationsResponse, RetentionHealthResponse, RetentionLifecycleState,
    RetentionReadRequest, RetentionReadRuntimePhase,
};
use serde::de::DeserializeOwned;

use crate::{Client, ClientError, Endpoint, RequestOptions};

/// Keep the returned fixed DTO intact; this is encoding, not MAC validation.
pub fn encode_retention_continuation(
    token: &RetentionCatalogContinuation,
) -> Result<String, ClientError> {
    if token.version != RETENTION_CONTINUATION_VERSION || token.after_generation == 0 {
        return Err(ClientError::request("invalid retention continuation shape"));
    }
    let encoded = serde_json::to_string(token)?;
    if encoded.len() > MAX_RETENTION_CONTINUATION_JSON_BYTES {
        return Err(ClientError::request(
            "retention continuation exceeds its byte limit",
        ));
    }
    Ok(encoded)
}

pub(crate) fn decode_continuation(
    request: &RetentionGenerationsRequest,
) -> Result<Option<RetentionCatalogContinuation>, ClientError> {
    request
        .continuation
        .as_ref()
        .map(|encoded| {
            if encoded.is_empty() || encoded.len() > MAX_RETENTION_CONTINUATION_JSON_BYTES {
                return Err(ClientError::request(
                    "invalid retention continuation length",
                ));
            }
            let token: RetentionCatalogContinuation = serde_json::from_str(encoded)
                .map_err(|_| ClientError::request("invalid retention continuation shape"))?;
            if token.version != RETENTION_CONTINUATION_VERSION
                || token.after_generation == 0
                || token.state != request.state
            {
                return Err(ClientError::request(
                    "invalid retention continuation shape or filter",
                ));
            }
            Ok(token)
        })
        .transpose()
}

impl Client {
    pub async fn retention_generations(
        &self,
        request: &RetentionGenerationsRequest,
    ) -> Result<RetentionGenerationsResponse, ClientError> {
        self.retention_generations_with_options(request, RequestOptions::default())
            .await
    }

    pub async fn retention_generations_with_options(
        &self,
        request: &RetentionGenerationsRequest,
        options: RequestOptions,
    ) -> Result<RetentionGenerationsResponse, ClientError> {
        let endpoint = Endpoint::retention_generations(request)?;
        let input = decode_continuation(request)?;
        let page: RetentionGenerationsResponse = self
            .retention_read(&endpoint, options, request.maximum_output_bytes)
            .await?;
        let after = input.as_ref().map_or(0, |token| token.after_generation);
        if page.rows.len() > request.limit
            || page.examined > request.maximum_examined
            || page.examined < page.rows.len()
            || input
                .as_ref()
                .is_some_and(|token| token.revision != page.revision)
        {
            return Err(protocol());
        }
        let mut previous = after;
        for row in &page.rows {
            if row.generation <= previous || request.state.is_some_and(|state| row.state != state) {
                return Err(protocol());
            }
            previous = row.generation;
        }
        if let Some(token) = page.continuation {
            if token.version != RETENTION_CONTINUATION_VERSION
                || token.after_generation <= after
                || token.after_generation < previous
                || token.revision != page.revision
                || token.state != request.state
                || page.examined == 0
                || input
                    .as_ref()
                    .is_some_and(|old| old.catalog_epoch != token.catalog_epoch)
            {
                return Err(protocol());
            }
        }
        Ok(page)
    }

    pub async fn retention_generation(
        &self,
        generation: u64,
        request: RetentionReadRequest,
    ) -> Result<RetentionGenerationMetadata, ClientError> {
        self.retention_generation_with_options(generation, request, RequestOptions::default())
            .await
    }

    pub async fn retention_generation_with_options(
        &self,
        generation: u64,
        request: RetentionReadRequest,
        options: RequestOptions,
    ) -> Result<RetentionGenerationMetadata, ClientError> {
        let endpoint = Endpoint::retention_generation(generation, request)?;
        let metadata: RetentionGenerationMetadata =
            self.retention_read(&endpoint, options, 2048).await?;
        if metadata.generation != generation {
            return Err(protocol());
        }
        Ok(metadata)
    }

    pub async fn retention_health(
        &self,
        request: RetentionReadRequest,
    ) -> Result<RetentionHealthResponse, ClientError> {
        self.retention_health_with_options(request, RequestOptions::default())
            .await
    }

    pub async fn retention_health_with_options(
        &self,
        request: RetentionReadRequest,
        options: RequestOptions,
    ) -> Result<RetentionHealthResponse, ClientError> {
        self.retention_read(&Endpoint::retention_health(request)?, options, 2048)
            .await
    }

    async fn retention_read<T: DeserializeOwned>(
        &self,
        endpoint: &Endpoint,
        options: RequestOptions,
        maximum_bytes: usize,
    ) -> Result<T, ClientError> {
        let response = self
            .execute_bounded::<()>(endpoint, None, options, maximum_bytes)
            .await?;
        response.json().map_err(|_| protocol())
    }
}

fn protocol() -> ClientError {
    ClientError::Protocol("invalid retention read response contract".to_owned())
}
