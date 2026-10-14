use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use reqwest::header::{HeaderName, HeaderValue};

use crate::{ClientConfig, ClientError, HttpMethod, TransportFailure};

#[derive(Clone)]
pub struct TransportHeader {
    name: String,
    value: String,
    sensitive: bool,
}

impl fmt::Debug for TransportHeader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value: &dyn fmt::Debug = if self.sensitive {
            &"[REDACTED]"
        } else {
            &self.value
        };
        formatter
            .debug_struct("TransportHeader")
            .field("name", &self.name)
            .field("value", value)
            .field("sensitive", &self.sensitive)
            .finish()
    }
}

impl TransportHeader {
    pub(crate) fn public(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            sensitive: false,
        }
    }

    pub(crate) fn sensitive(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            sensitive: true,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn value(&self) -> &str {
        &self.value
    }

    pub const fn is_sensitive(&self) -> bool {
        self.sensitive
    }
}

#[derive(Clone)]
pub struct TransportRequest {
    pub method: HttpMethod,
    pub url: String,
    pub headers: Vec<TransportHeader>,
    pub body: Option<Vec<u8>>,
    pub timeout: Duration,
    pub max_response_bytes: usize,
}

impl fmt::Debug for TransportRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TransportRequest")
            .field("method", &self.method)
            .field("url", &self.url)
            .field("headers", &self.headers)
            .field("body_bytes", &self.body.as_ref().map(Vec::len))
            .field("timeout", &self.timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct TransportResponse {
    pub status: u16,
    headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl TransportResponse {
    pub fn new(
        status: u16,
        headers: impl IntoIterator<Item = (String, String)>,
        body: Vec<u8>,
    ) -> Self {
        Self {
            status,
            headers: headers
                .into_iter()
                .map(|(name, value)| (name.to_ascii_lowercase(), value))
                .collect(),
            body,
        }
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    pub fn headers(&self) -> &BTreeMap<String, String> {
        &self.headers
    }
}

pub type TransportFuture<'a> =
    Pin<Box<dyn Future<Output = Result<TransportResponse, ClientError>> + Send + 'a>>;

pub trait Transport: fmt::Debug + Send + Sync {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_>;
}

#[derive(Debug, Clone)]
pub(crate) struct ReqwestTransport {
    client: reqwest::Client,
}

impl ReqwestTransport {
    pub(crate) fn new(config: &ClientConfig) -> Result<Self, ClientError> {
        let builder = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .https_only(config.base_url.scheme() == "https")
            .min_tls_version(reqwest::tls::Version::TLS_1_3)
            .max_tls_version(reqwest::tls::Version::TLS_1_3)
            .no_proxy()
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate();
        let client = config
            .tls
            .apply(builder)
            .build()
            .map_err(|_| ClientError::configuration("TLS client could not be constructed"))?;
        Ok(Self { client })
    }
}

impl Transport for ReqwestTransport {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        Box::pin(async move {
            let method = match request.method {
                HttpMethod::Get => reqwest::Method::GET,
                HttpMethod::Post => reqwest::Method::POST,
                HttpMethod::Delete => reqwest::Method::DELETE,
            };
            let mut builder = self.client.request(method, &request.url);
            for header in request.headers {
                let name = HeaderName::from_bytes(header.name().as_bytes()).map_err(|_| {
                    ClientError::request(format!("invalid transport header {}", header.name()))
                })?;
                let mut value = HeaderValue::from_str(header.value()).map_err(|_| {
                    ClientError::request(format!("invalid transport header {}", header.name()))
                })?;
                value.set_sensitive(header.is_sensitive());
                builder = builder.header(name, value);
            }
            if let Some(body) = request.body {
                builder = builder.body(body);
            }
            let mut response = builder
                .timeout(request.timeout)
                .send()
                .await
                .map_err(map_transport_error)?;
            if response
                .content_length()
                .is_some_and(|length| length > request.max_response_bytes as u64)
            {
                return Err(ClientError::ResponseTooLarge {
                    limit: request.max_response_bytes,
                });
            }
            let status = response.status().as_u16();
            let headers = response
                .headers()
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .to_str()
                        .ok()
                        .map(|value| (name.as_str().to_owned(), value.to_owned()))
                })
                .collect::<Vec<_>>();
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(map_transport_error)? {
                let new_len =
                    body.len()
                        .checked_add(chunk.len())
                        .ok_or(ClientError::ResponseTooLarge {
                            limit: request.max_response_bytes,
                        })?;
                if new_len > request.max_response_bytes {
                    return Err(ClientError::ResponseTooLarge {
                        limit: request.max_response_bytes,
                    });
                }
                body.extend_from_slice(&chunk);
            }
            Ok(TransportResponse::new(status, headers, body))
        })
    }
}

fn map_transport_error(error: reqwest::Error) -> ClientError {
    let kind = if error.is_timeout() {
        TransportFailure::Timeout
    } else if error.is_connect() {
        TransportFailure::Connect
    } else {
        TransportFailure::RequestOrResponse
    };
    ClientError::Transport {
        kind,
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sensitive_headers_and_body_contents_are_redacted_from_debug() {
        let request = TransportRequest {
            method: HttpMethod::Post,
            url: "https://db.example/v1/query".to_owned(),
            headers: vec![TransportHeader::sensitive(
                "authorization",
                "Bearer secret-token",
            )],
            body: Some(b"top-secret-body".to_vec()),
            timeout: Duration::from_secs(1),
            max_response_bytes: 1024,
        };
        let debug = format!("{request:?}");
        assert!(!debug.contains("secret-token"));
        assert!(!debug.contains("top-secret-body"));
        assert!(debug.contains("[REDACTED]"));
        assert!(debug.contains("body_bytes: Some(15)"));
    }
}
