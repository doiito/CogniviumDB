use std::time::Duration;

use cognivium_credentials::BearerCredential;
use reqwest::{Client, Method, StatusCode};
use serde_json::Value;

const MAXIMUM_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct HttpResponse {
    pub(crate) status: StatusCode,
    pub(crate) value: Value,
}

#[derive(Debug, Clone)]
pub(crate) struct Http {
    client: Client,
    base_url: String,
}

impl Http {
    pub(crate) fn new(base_url: String) -> Self {
        Self {
            client: Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("bounded E2E HTTP client"),
            base_url,
        }
    }

    pub(crate) fn base_url(&self) -> &str {
        &self.base_url
    }

    pub(crate) async fn health_status(&self) -> Option<StatusCode> {
        self.client
            .get(format!("{}/health/ready", self.base_url))
            .send()
            .await
            .ok()
            .map(|response| response.status())
    }

    pub(crate) async fn get(&self, path: &str, token: &BearerCredential) -> HttpResponse {
        self.request(Method::GET, path, token, None, None).await
    }

    pub(crate) async fn post(
        &self,
        path: &str,
        token: &BearerCredential,
        idempotency_key: Option<&str>,
        body: &Value,
    ) -> HttpResponse {
        self.request(Method::POST, path, token, idempotency_key, Some(body))
            .await
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        token: &BearerCredential,
        idempotency_key: Option<&str>,
        body: Option<&Value>,
    ) -> HttpResponse {
        assert!(path.starts_with('/') && !path.starts_with("//"));
        let mut request = self
            .client
            .request(method, format!("{}{}", self.base_url, path))
            .bearer_auth(token.expose());
        if let Some(key) = idempotency_key {
            request = request.header("idempotency-key", key);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let mut response = request.send().await.expect("E2E HTTP response");
        if path != "/health/ready" {
            assert_eq!(
                response
                    .headers()
                    .get("x-cognivium-protocol-version")
                    .and_then(|value| value.to_str().ok()),
                Some("1")
            );
        }
        let status = response.status();
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.expect("bounded response chunk") {
            assert!(
                bytes.len().saturating_add(chunk.len()) <= MAXIMUM_RESPONSE_BYTES,
                "E2E HTTP response exceeded its byte boundary"
            );
            bytes.extend_from_slice(&chunk);
        }
        let value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|error| panic!("E2E HTTP response was not JSON ({status}): {error}"));
        HttpResponse { status, value }
    }
}
