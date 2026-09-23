use std::{
    fmt,
    io::{self, Read},
    time::Duration,
};

use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_replication_local::{
    GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES, GenerationRepairExtentIdentity,
    GenerationRepairExtentRequest, GenerationRepairExtentResponse, GenerationRepairExtentSource,
};
use reqwest::blocking::{Client, Response};
use reqwest::header::{
    ACCEPT, ACCEPT_ENCODING, AUTHORIZATION, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, HeaderMap,
};
use reqwest::{StatusCode, Url};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};

use crate::headers::{exact, required, required_u64};
use crate::{
    PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER, ReplicationHttpConfig, ReplicationHttpError,
};

pub const REPAIR_EXTENT_CONTENT_TYPE: &str = "application/vnd.cognivium.repair-extent";
pub const REPAIR_REQUEST_DIGEST_HEADER: &str = "x-cognivium-repair-request-digest";
pub const REPAIR_BODY_DIGEST_HEADER: &str = "x-cognivium-repair-body-digest";
pub const MAX_REPAIR_REQUEST_BYTES: usize = 16 * 1024;
pub const MAX_REPAIR_TIMEOUT_MILLIS: u64 = 300_000;
const REPAIR_EXTENT_PATH: &str = "v1/replication/repair/extents/current";

/// Strict, bounded wire representation of one repair extent request.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RepairExtentWireRequest {
    pub identity: GenerationRepairExtentIdentity,
    pub maximum_response_header_bytes: u64,
    pub timeout_millis: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UncheckedRepairExtentWireRequest {
    identity: GenerationRepairExtentIdentity,
    maximum_response_header_bytes: u64,
    timeout_millis: u64,
}

impl<'de> Deserialize<'de> for RepairExtentWireRequest {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        validate_wire_object_keys(&value).map_err(D::Error::custom)?;
        let wire: UncheckedRepairExtentWireRequest =
            serde_json::from_value(value).map_err(D::Error::custom)?;
        Ok(Self {
            identity: wire.identity,
            maximum_response_header_bytes: wire.maximum_response_header_bytes,
            timeout_millis: wire.timeout_millis,
        })
    }
}

impl RepairExtentWireRequest {
    pub fn new(
        identity: GenerationRepairExtentIdentity,
        maximum_response_header_bytes: u64,
        timeout_millis: u64,
    ) -> Result<Self> {
        let request = Self {
            identity,
            maximum_response_header_bytes,
            timeout_millis,
        };
        request.validate()?;
        Ok(request)
    }

    pub fn validate(&self) -> Result<()> {
        self.identity.validate()?;
        if self.maximum_response_header_bytes == 0
            || self.maximum_response_header_bytes > GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES
            || !(1..=MAX_REPAIR_TIMEOUT_MILLIS).contains(&self.timeout_millis)
        {
            return Err(invalid("repair HTTP request bounds are invalid"));
        }
        Ok(())
    }

    pub fn into_local_request(self) -> Result<GenerationRepairExtentRequest> {
        self.validate()?;
        GenerationRepairExtentRequest::new(
            self.identity,
            Deadline::after(Duration::from_millis(self.timeout_millis)),
            self.maximum_response_header_bytes,
        )
    }
}

#[derive(Clone)]
/// Synchronous remote extent source for the blocking repair execution SPI.
///
/// Construct, invoke, and drop this source on a blocking thread when called
/// from an asynchronous runtime.
pub struct HttpGenerationRepairExtentSource {
    config: ReplicationHttpConfig,
    client: Client,
}

impl fmt::Debug for HttpGenerationRepairExtentSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HttpGenerationRepairExtentSource")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl HttpGenerationRepairExtentSource {
    pub fn new(config: ReplicationHttpConfig) -> std::result::Result<Self, ReplicationHttpError> {
        let client = Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .https_only(config.base_url.scheme() == "https")
            .user_agent(&config.user_agent)
            .build()
            .map_err(|_| ReplicationHttpError::configuration("repair HTTP client setup failed"))?;
        Ok(Self { config, client })
    }

    fn url(&self) -> Result<Url> {
        self.config
            .base_url
            .join(REPAIR_EXTENT_PATH)
            .map_err(|_| protocol("repair HTTP endpoint URL is invalid"))
    }
}

impl GenerationRepairExtentSource for HttpGenerationRepairExtentSource {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> Result<GenerationRepairExtentResponse> {
        request.validate()?;
        let timeout = request
            .deadline
            .remaining()
            .min(self.config.request_timeout);
        if timeout.is_zero() {
            return Err(StableError::new(
                "DEADLINE_EXCEEDED",
                "repair HTTP request deadline exceeded",
            ));
        }
        let millis = timeout
            .as_millis()
            .clamp(1, u128::from(MAX_REPAIR_TIMEOUT_MILLIS)) as u64;
        let header_limit = request
            .maximum_response_header_bytes
            .min(self.config.maximum_repair_response_header_bytes);
        let wire = RepairExtentWireRequest::new(request.identity.clone(), header_limit, millis)?;
        let body = serde_json::to_vec(&wire)
            .map_err(|_| protocol("repair HTTP request JSON encoding failed"))?;
        if body.len() > MAX_REPAIR_REQUEST_BYTES {
            return Err(protocol("repair HTTP request exceeds the body limit"));
        }
        request.deadline.check()?;
        let response = self
            .client
            .post(self.url()?)
            .timeout(timeout)
            .header(
                AUTHORIZATION,
                format!("Bearer {}", self.config.bearer_token),
            )
            .header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION)
            .header(ACCEPT, REPAIR_EXTENT_CONTENT_TYPE)
            .header(ACCEPT_ENCODING, "identity")
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .map_err(transport)?;
        if response.status() != StatusCode::OK {
            let status = response.status();
            return Err(StableError {
                code: "REPLICA_REPAIR_HTTP_STATUS".into(),
                message: format!("repair extent source returned HTTP {}", status.as_u16()),
                retryable: retryable_status(status),
            });
        }
        let header_bytes = header_bytes(response.headers())?;
        if header_bytes > header_limit {
            return Err(protocol(
                "repair extent response headers exceed request limit",
            ));
        }
        exact(
            response.headers(),
            PROTOCOL_VERSION_HEADER,
            PROTOCOL_VERSION,
        )
        .map_err(protocol_header)?;
        exact(
            response.headers(),
            CONTENT_TYPE.as_str(),
            REPAIR_EXTENT_CONTENT_TYPE,
        )
        .map_err(protocol_header)?;
        exact(response.headers(), CACHE_CONTROL.as_str(), "no-store").map_err(protocol_header)?;
        exact(
            response.headers(),
            REPAIR_REQUEST_DIGEST_HEADER,
            &tagged(&request.identity.request_digest),
        )
        .map_err(protocol_header)?;
        if response
            .headers()
            .contains_key(reqwest::header::CONTENT_ENCODING)
        {
            exact(
                response.headers(),
                reqwest::header::CONTENT_ENCODING.as_str(),
                "identity",
            )
            .map_err(protocol_header)?;
        }
        if required_u64(response.headers(), CONTENT_LENGTH.as_str()).map_err(protocol_header)?
            != request.identity.bytes
        {
            return Err(protocol(
                "repair extent Content-Length differs from request",
            ));
        }
        let declared_digest = parse_tagged(
            required(response.headers(), REPAIR_BODY_DIGEST_HEADER).map_err(protocol_header)?,
        )?;
        request.deadline.check()?;
        Ok(GenerationRepairExtentResponse::new(
            request.identity.clone(),
            request.identity.bytes,
            declared_digest.clone(),
            header_bytes,
            Box::new(HttpExtentReader {
                response: Some(response),
                remaining: request.identity.bytes,
                expected_digest: declared_digest,
                hasher: blake3::Hasher::new(),
                deadline: request.deadline,
                state: ReadState::Active,
            }),
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadState {
    Active,
    Verified,
    Failed,
}

struct HttpExtentReader {
    response: Option<Response>,
    remaining: u64,
    expected_digest: Digest,
    hasher: blake3::Hasher,
    deadline: Deadline,
    state: ReadState,
}

impl HttpExtentReader {
    fn finish(&mut self) -> io::Result<()> {
        let mut extra = [0_u8; 1];
        if self
            .response
            .as_mut()
            .ok_or_else(|| io::Error::other("repair HTTP response is closed"))?
            .read(&mut extra)?
            != 0
        {
            return Err(io::Error::other("repair HTTP body exceeds Content-Length"));
        }
        self.deadline.check().map_err(io::Error::other)?;
        let actual = Digest::from_blake3_bytes(*self.hasher.finalize().as_bytes());
        if actual != self.expected_digest {
            return Err(io::Error::other("repair HTTP body digest differs"));
        }
        self.state = ReadState::Verified;
        self.response = None;
        Ok(())
    }

    fn read_active(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.deadline.check().map_err(io::Error::other)?;
        if self.remaining == 0 {
            self.finish()?;
            return Ok(0);
        }
        let length = usize::try_from(self.remaining.min(buffer.len() as u64))
            .map_err(|_| io::Error::other("repair HTTP body length exceeds usize"))?;
        let read = self
            .response
            .as_mut()
            .ok_or_else(|| io::Error::other("repair HTTP response is closed"))?
            .read(&mut buffer[..length])?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "repair HTTP body ended before Content-Length",
            ));
        }
        self.hasher.update(&buffer[..read]);
        self.remaining -= read as u64;
        if self.remaining == 0 {
            self.finish()?;
        }
        Ok(read)
    }
}

impl Read for HttpExtentReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        match self.state {
            ReadState::Verified => return Ok(0),
            ReadState::Failed => return Err(io::Error::other("repair HTTP reader has failed")),
            ReadState::Active => {}
        }
        match self.read_active(buffer) {
            Ok(read) => Ok(read),
            Err(error) => {
                self.state = ReadState::Failed;
                self.response = None;
                Err(error)
            }
        }
    }
}

fn header_bytes(headers: &HeaderMap) -> Result<u64> {
    let mut bytes = 32_u64;
    for (name, value) in headers {
        bytes = bytes
            .checked_add(name.as_str().len() as u64)
            .and_then(|total| total.checked_add(value.as_bytes().len() as u64))
            .and_then(|total| total.checked_add(4))
            .ok_or_else(|| protocol("repair HTTP header byte count overflows"))?;
    }
    Ok(bytes)
}

fn tagged(digest: &Digest) -> String {
    format!("{}:{}", digest.algorithm, digest.value)
}

fn parse_tagged(value: &str) -> Result<Digest> {
    let Some(hex) = value.strip_prefix("blake3:") else {
        return Err(protocol("repair HTTP digest algorithm is invalid"));
    };
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(protocol("repair HTTP digest encoding is invalid"));
    }
    Ok(Digest {
        algorithm: "blake3".into(),
        value: hex.into(),
    })
}

fn transport(error: reqwest::Error) -> StableError {
    let message = if error.is_timeout() {
        "repair HTTP request timed out"
    } else if error.is_connect() {
        "repair HTTP connection failed"
    } else {
        "repair HTTP request or response failed"
    };
    StableError {
        code: "REPLICA_REPAIR_HTTP_TRANSPORT".into(),
        message: message.into(),
        retryable: true,
    }
}

fn retryable_status(status: StatusCode) -> bool {
    status.is_server_error()
        || matches!(
            status,
            StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_EARLY | StatusCode::TOO_MANY_REQUESTS
        )
}

fn protocol_header(error: ReplicationHttpError) -> StableError {
    protocol(error.to_string())
}

fn protocol(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_HTTP_PROTOCOL", message)
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_HTTP_INVALID", message)
}

fn validate_wire_object_keys(value: &serde_json::Value) -> std::result::Result<(), String> {
    reject_unknown(
        value,
        &[
            "identity",
            "maximum_response_header_bytes",
            "timeout_millis",
        ],
        "request",
    )?;
    let Some(identity) = field(value, "identity") else {
        return Ok(());
    };
    reject_unknown(
        identity,
        &[
            "format_version",
            "source",
            "source_file_ordinal",
            "relative_path",
            "file",
            "member",
            "offset",
            "bytes",
            "leaves",
            "request_digest",
        ],
        "identity",
    )?;
    if let Some(source) = field(identity, "source") {
        reject_unknown(
            source,
            &[
                "execution_digest",
                "generation_digest",
                "receiver_state_digest",
            ],
            "source identity",
        )?;
        for name in [
            "execution_digest",
            "generation_digest",
            "receiver_state_digest",
        ] {
            if let Some(digest) = field(source, name) {
                reject_digest(digest, name)?;
            }
        }
    }
    if let Some(file) = field(identity, "file") {
        reject_unknown(file, &["bytes", "file_digest", "merkle"], "file identity")?;
        if let Some(digest) = field(file, "file_digest") {
            reject_digest(digest, "file digest")?;
        }
        if let Some(merkle) = field(file, "merkle").filter(|value| !value.is_null()) {
            reject_unknown(
                merkle,
                &[
                    "algorithm",
                    "algorithm_config_digest",
                    "leaf_bytes",
                    "leaf_count",
                    "root_digest",
                    "sidecar_bytes",
                    "sidecar_digest",
                ],
                "Merkle identity",
            )?;
            if let Some(algorithm) = field(merkle, "algorithm") {
                reject_unknown(algorithm, &["id", "version"], "Merkle algorithm")?;
            }
            for name in ["algorithm_config_digest", "root_digest", "sidecar_digest"] {
                if let Some(digest) = field(merkle, name) {
                    reject_digest(digest, name)?;
                }
            }
        }
    }
    if let Some(leaves) = field(identity, "leaves").filter(|value| !value.is_null()) {
        reject_unknown(leaves, &["first", "end"], "leaf range")?;
    }
    if let Some(digest) = field(identity, "request_digest") {
        reject_digest(digest, "request digest")?;
    }
    Ok(())
}

fn reject_digest(value: &serde_json::Value, label: &str) -> std::result::Result<(), String> {
    reject_unknown(value, &["algorithm", "value"], label)
}

fn reject_unknown(
    value: &serde_json::Value,
    allowed: &[&str],
    label: &str,
) -> std::result::Result<(), String> {
    let Some(object) = value.as_object() else {
        return Ok(());
    };
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(format!("unknown {label} field {key}"));
    }
    Ok(())
}

fn field<'a>(value: &'a serde_json::Value, name: &str) -> Option<&'a serde_json::Value> {
    value.as_object()?.get(name)
}

#[cfg(test)]
mod tests {
    use cognivium_replication_local::{
        GenerationRepairExtentMember, GenerationRepairExtentSourceIdentity,
        GenerationRepairFileIdentity,
    };

    use super::*;

    fn identity() -> GenerationRepairExtentIdentity {
        GenerationRepairExtentIdentity::whole(
            GenerationRepairExtentSourceIdentity::new(
                Digest::blake3(b"wire-execution"),
                Digest::blake3(b"wire-generation"),
                Digest::blake3(b"wire-receiver"),
            )
            .unwrap(),
            0,
            "database/PAYLOAD",
            GenerationRepairFileIdentity {
                bytes: 7,
                file_digest: Digest::blake3(b"payload"),
                merkle: None,
            },
            GenerationRepairExtentMember::Payload,
        )
        .unwrap()
    }

    #[test]
    fn wire_request_is_strict_bounded_and_round_trips() {
        let request = RepairExtentWireRequest::new(
            identity(),
            GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
            30_000,
        )
        .unwrap();
        let encoded = serde_json::to_vec(&request).unwrap();
        assert!(encoded.len() <= MAX_REPAIR_REQUEST_BYTES);
        assert_eq!(
            serde_json::from_slice::<RepairExtentWireRequest>(&encoded).unwrap(),
            request
        );
        let mut unknown: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        unknown["unknown"] = serde_json::json!(true);
        assert!(
            serde_json::from_value::<RepairExtentWireRequest>(unknown).is_err(),
            "unknown fields must fail closed"
        );
        let mut nested_unknown: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        nested_unknown["identity"]["source"]["generation_digest"]["unknown"] =
            serde_json::json!(true);
        assert!(
            serde_json::from_value::<RepairExtentWireRequest>(nested_unknown).is_err(),
            "nested unknown fields must fail closed"
        );
        for timeout in [0, MAX_REPAIR_TIMEOUT_MILLIS + 1] {
            assert!(
                RepairExtentWireRequest::new(
                    identity(),
                    GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
                    timeout,
                )
                .is_err()
            );
        }
        assert!(RepairExtentWireRequest::new(identity(), 0, 1).is_err());
    }

    #[test]
    fn repair_client_debug_redacts_bearer() {
        let source = HttpGenerationRepairExtentSource::new(
            ReplicationHttpConfig::builder("https://db.example", "repair-super-secret")
                .build()
                .unwrap(),
        )
        .unwrap();
        let debug = format!("{source:?}");
        assert!(!debug.contains("repair-super-secret"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn only_transient_http_statuses_are_retryable() {
        for status in [
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::TOO_EARLY,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::GATEWAY_TIMEOUT,
        ] {
            assert!(retryable_status(status), "{status}");
        }
        for status in [
            StatusCode::BAD_REQUEST,
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::CONFLICT,
        ] {
            assert!(!retryable_status(status), "{status}");
        }
    }
}
