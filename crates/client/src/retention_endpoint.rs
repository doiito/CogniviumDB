//! Provider-neutral administrative GET construction. No caller-supplied path.
use cognivium_retention_control_api::{
    MAX_RETENTION_QUERY_BYTES, RetentionGenerationsRequest, RetentionReadRequest,
};

use crate::endpoint::{BodyPolicy, encode_query_value};
use crate::{ClientError, Endpoint, HttpMethod};

impl Endpoint {
    pub fn retention_generations(
        request: &RetentionGenerationsRequest,
    ) -> Result<Self, ClientError> {
        request
            .validate()
            .map_err(|_| ClientError::request("invalid retention read limits"))?;
        super::retention_read::decode_continuation(request)?;
        let mut path = format!(
            "/v1/retention/generations?limit={}&maximum_examined={}&maximum_output_bytes={}&deadline_ms={}",
            request.limit,
            request.maximum_examined,
            request.maximum_output_bytes,
            request.deadline_ms
        );
        if let Some(state) = request.state {
            let state = serde_json::to_value(state)?;
            path.push_str("&state=");
            path.push_str(
                state
                    .as_str()
                    .expect("lifecycle serializes as a fixed enum"),
            );
        }
        if let Some(continuation) = &request.continuation {
            path.push_str("&continuation=");
            path.push_str(&encode_query_value(continuation)?);
        }
        if path
            .split_once('?')
            .is_some_and(|(_, query)| query.len() > MAX_RETENTION_QUERY_BYTES)
        {
            return Err(ClientError::request(
                "retention query exceeds its byte limit",
            ));
        }
        Ok(Self::fixed(
            HttpMethod::Get,
            path,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn retention_generation(
        generation: u64,
        request: RetentionReadRequest,
    ) -> Result<Self, ClientError> {
        if generation == 0 {
            return Err(ClientError::request("retention generation must be nonzero"));
        }
        read_endpoint(format!("/v1/retention/generations/{generation}"), request)
    }

    pub fn retention_health(request: RetentionReadRequest) -> Result<Self, ClientError> {
        read_endpoint("/v1/retention/health".to_owned(), request)
    }
}

fn read_endpoint(path: String, request: RetentionReadRequest) -> Result<Endpoint, ClientError> {
    request
        .validate()
        .map_err(|_| ClientError::request("invalid retention deadline"))?;
    Ok(Endpoint::fixed(
        HttpMethod::Get,
        format!("{path}?deadline_ms={}", request.deadline_ms),
        false,
        BodyPolicy::Forbidden,
    ))
}
