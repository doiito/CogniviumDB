use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::endpoint::BodyPolicy;
use crate::error::ErrorEnvelope;
use crate::request_context::RequestContext;
use crate::transport::ReqwestTransport;
use crate::{
    ClientConfig, ClientError, Endpoint, PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER, ServerError,
    Transport, TransportHeader, TransportRequest,
};

const MAX_IDEMPOTENCY_KEY_BYTES: usize = 512;

#[derive(Clone)]
pub struct Client {
    config: ClientConfig,
    transport: Arc<dyn Transport>,
}

impl fmt::Debug for Client {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Client")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Default)]
pub struct RequestOptions {
    pub idempotency_key: Option<String>,
    pub timeout: Option<Duration>,
    pub approval_bearer_token: Option<String>,
}

impl fmt::Debug for RequestOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RequestOptions")
            .field("idempotency_key", &self.idempotency_key)
            .field("timeout", &self.timeout)
            .field(
                "approval_bearer_token",
                &self.approval_bearer_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct ApiResponse {
    pub status: u16,
    pub protocol_version: String,
    pub trace_id: Option<String>,
    body: Vec<u8>,
}

impl ApiResponse {
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    pub fn into_body(self) -> Vec<u8> {
        self.body
    }

    pub fn json<T: DeserializeOwned>(&self) -> Result<T, ClientError> {
        Ok(serde_json::from_slice(&self.body)?)
    }
}

impl Client {
    pub fn new(config: ClientConfig) -> Result<Self, ClientError> {
        let transport = Arc::new(ReqwestTransport::new(&config)?);
        Ok(Self { config, transport })
    }

    pub fn with_transport(
        config: ClientConfig,
        transport: Arc<dyn Transport>,
    ) -> Result<Self, ClientError> {
        if config.tls.is_configured() {
            return Err(ClientError::configuration(
                "built-in TLS material cannot be combined with a custom transport",
            ));
        }
        Ok(Self { config, transport })
    }

    pub async fn execute<T: Serialize + ?Sized>(
        &self,
        endpoint: &Endpoint,
        body: Option<&T>,
        options: RequestOptions,
    ) -> Result<ApiResponse, ClientError> {
        self.execute_bounded(endpoint, body, options, self.config.max_response_bytes)
            .await
    }

    pub async fn execute_with_context<T: Serialize + ?Sized>(
        &self,
        endpoint: &Endpoint,
        body: Option<&T>,
        options: RequestOptions,
        context: RequestContext,
    ) -> Result<ApiResponse, ClientError> {
        self.execute_bounded_with_context(
            endpoint,
            body,
            options,
            self.config.max_response_bytes,
            &context,
        )
        .await
    }

    pub(crate) async fn execute_bounded<T: Serialize + ?Sized>(
        &self,
        endpoint: &Endpoint,
        body: Option<&T>,
        options: RequestOptions,
        maximum_response_bytes: usize,
    ) -> Result<ApiResponse, ClientError> {
        self.execute_bounded_with_context(
            endpoint,
            body,
            options,
            maximum_response_bytes,
            &RequestContext::default(),
        )
        .await
    }

    async fn execute_bounded_with_context<T: Serialize + ?Sized>(
        &self,
        endpoint: &Endpoint,
        body: Option<&T>,
        options: RequestOptions,
        maximum_response_bytes: usize,
        context: &RequestContext,
    ) -> Result<ApiResponse, ClientError> {
        if maximum_response_bytes == 0 {
            return Err(ClientError::request("response limit must be positive"));
        }
        let maximum_response_bytes = maximum_response_bytes.min(self.config.max_response_bytes);
        validate_options(
            endpoint,
            &options,
            body.is_some(),
            self.config.request_timeout,
        )?;
        context.validate("HTTP")?;
        let encoded_body = body.map(serde_json::to_vec).transpose()?;
        if encoded_body
            .as_ref()
            .is_some_and(|body| body.len() > self.config.max_request_bytes)
        {
            return Err(ClientError::RequestTooLarge {
                limit: self.config.max_request_bytes,
            });
        }
        let url = self
            .config
            .base_url
            .join(endpoint.path_and_query())
            .map_err(|error| ClientError::request(format!("invalid endpoint URL: {error}")))?;
        if url.origin() != self.config.base_url.origin() {
            return Err(ClientError::request(
                "endpoint changed the configured origin",
            ));
        }
        let mut headers = vec![
            TransportHeader::sensitive(
                "authorization",
                format!("Bearer {}", self.config.bearer_token.expose()),
            ),
            TransportHeader::public("accept", "application/json"),
            TransportHeader::public(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION),
            TransportHeader::public("user-agent", self.config.user_agent.clone()),
        ];
        if let Some(key) = &options.idempotency_key {
            headers.push(TransportHeader::public("idempotency-key", key.clone()));
        }
        if encoded_body.is_some() {
            headers.push(TransportHeader::public("content-type", "application/json"));
        }
        if let Some(token) = &options.approval_bearer_token {
            headers.push(TransportHeader::sensitive(
                "x-cognivium-approval-authorization",
                format!("Bearer {token}"),
            ));
        }
        append_context_headers(&mut headers, context);
        let response = self
            .transport
            .execute(TransportRequest {
                method: endpoint.method(),
                url: url.to_string(),
                headers,
                body: encoded_body,
                timeout: options.timeout.unwrap_or(self.config.request_timeout),
                max_response_bytes: maximum_response_bytes,
            })
            .await?;
        // Custom Transport implementations are injectable. Still enforce the
        // byte contract before parsing either success or error JSON.
        if response.body.len() > maximum_response_bytes {
            return Err(ClientError::ResponseTooLarge {
                limit: maximum_response_bytes,
            });
        }
        let (version, trace_id) = validate_response_envelope(endpoint, &response)?;
        let status = response.status;
        let is_json = response.header("content-type").is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|media_type| media_type.trim() == "application/json")
        });
        let bytes = response.body;
        if !bytes.is_empty() && !is_json {
            return Err(ClientError::Protocol(
                "non-empty response is not application/json".into(),
            ));
        }
        Ok(ApiResponse {
            status,
            protocol_version: version,
            trace_id,
            body: bytes,
        })
    }

    pub(crate) async fn execute_binary(
        &self,
        endpoint: &Endpoint,
        options: RequestOptions,
    ) -> Result<crate::TransportResponse, ClientError> {
        validate_options(endpoint, &options, false, self.config.request_timeout)?;
        let url = self
            .config
            .base_url
            .join(endpoint.path_and_query())
            .map_err(|error| ClientError::request(format!("invalid endpoint URL: {error}")))?;
        if url.origin() != self.config.base_url.origin() {
            return Err(ClientError::request(
                "endpoint changed the configured origin",
            ));
        }
        let response = self
            .transport
            .execute(TransportRequest {
                method: endpoint.method(),
                url: url.to_string(),
                headers: vec![
                    TransportHeader::sensitive(
                        "authorization",
                        format!("Bearer {}", self.config.bearer_token.expose()),
                    ),
                    TransportHeader::public("accept", "application/ld+json, application/n-quads"),
                    TransportHeader::public(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION),
                    TransportHeader::public("user-agent", self.config.user_agent.clone()),
                ],
                body: None,
                timeout: options.timeout.unwrap_or(self.config.request_timeout),
                max_response_bytes: self.config.max_response_bytes,
            })
            .await?;
        validate_response_envelope(endpoint, &response)?;
        Ok(response)
    }
}

fn append_context_headers(headers: &mut Vec<TransportHeader>, context: &RequestContext) {
    if let Some(purpose) = context.purpose_value() {
        headers.push(TransportHeader::public(
            "x-cognivium-purpose",
            purpose.to_owned(),
        ));
    }
    if let Some(workspace) = context.workspace_value() {
        headers.push(TransportHeader::public(
            "x-cognivium-workspace",
            workspace.to_owned(),
        ));
    }
}

fn validate_response_envelope(
    endpoint: &Endpoint,
    response: &crate::TransportResponse,
) -> Result<(String, Option<String>), ClientError> {
    let version = response
        .header(PROTOCOL_VERSION_HEADER)
        .ok_or_else(|| ClientError::Protocol("response omitted protocol version".into()))?
        .to_owned();
    if version != PROTOCOL_VERSION {
        return Err(ClientError::Protocol(format!(
            "server selected unsupported protocol version {version:?}"
        )));
    }
    let trace_id = response.header("x-request-id").map(ToOwned::to_owned);
    if !endpoint.accepts_status(response.status) {
        let is_json = response.header("content-type").is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|media_type| media_type.trim() == "application/json")
        });
        if !is_json {
            return Err(ClientError::Protocol(format!(
                "HTTP {} error response is not application/json",
                response.status
            )));
        }
        let envelope: ErrorEnvelope = serde_json::from_slice(&response.body).map_err(|error| {
            ClientError::Protocol(format!(
                "HTTP {} response is not a valid error envelope: {error}",
                response.status
            ))
        })?;
        return Err(ClientError::Server(Box::new(ServerError {
            status: response.status,
            code: envelope.code,
            retryable: envelope.retryable,
            message: envelope.message,
            trace_id: envelope.trace_id,
            details: envelope.details,
            raw_body: response.body.clone(),
        })));
    }
    Ok((version, trace_id))
}

fn validate_options(
    endpoint: &Endpoint,
    options: &RequestOptions,
    has_body: bool,
    configured_timeout: Duration,
) -> Result<(), ClientError> {
    match (endpoint.body_policy(), has_body) {
        (BodyPolicy::Required, false) => {
            return Err(ClientError::request("this endpoint requires a JSON body"));
        }
        (BodyPolicy::Forbidden, true) => {
            return Err(ClientError::request("this endpoint does not accept a body"));
        }
        _ => {}
    }
    match &options.idempotency_key {
        Some(key)
            if key.is_empty()
                || key.len() > MAX_IDEMPOTENCY_KEY_BYTES
                || key.bytes().any(|byte| byte.is_ascii_control()) =>
        {
            return Err(ClientError::request(
                "idempotency key must be 1..=512 bytes without control characters",
            ));
        }
        None if endpoint.requires_idempotency() => {
            return Err(ClientError::request(
                "this endpoint requires an idempotency key",
            ));
        }
        _ => {}
    }
    if !endpoint.requires_idempotency() && options.idempotency_key.is_some() {
        return Err(ClientError::request(
            "idempotency key is not accepted by this endpoint",
        ));
    }
    match &options.approval_bearer_token {
        Some(token) if cognivium_credentials::validate_bearer(token.as_bytes()).is_err() => {
            return Err(ClientError::request(
                "approval bearer token must contain 8..=16384 token-safe ASCII bytes",
            ));
        }
        None if endpoint.requires_approval() => {
            return Err(ClientError::request(
                "this endpoint requires an approval bearer token",
            ));
        }
        Some(_) if !endpoint.requires_approval() => {
            return Err(ClientError::request(
                "approval bearer token is not accepted by this endpoint",
            ));
        }
        _ => {}
    }
    if let Some(timeout) = options.timeout {
        if timeout.is_zero() {
            return Err(ClientError::request("request timeout must be non-zero"));
        }
        if timeout > configured_timeout {
            return Err(ClientError::request(
                "request timeout must not exceed the configured client timeout",
            ));
        }
    }
    Ok(())
}
