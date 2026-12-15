use std::time::Duration;

use bytes::Bytes;
use cognivium_strict_json::parse_strict_json;
use serde_json::Value;

use crate::request_context::validate_request_context;
use crate::{ClientConfig, ClientError};

pub(crate) const GRPC_METHOD: &str = "/cognivium.query.v1.QueryService/StreamPages";
pub const GRPC_QUERY_PROTO_SHA256: &str =
    "27c7d397d5eaa4610717837b21206866faebb99f53e6c7b995ae6af8363cca65";
pub(crate) const STREAM_WINDOW_BYTES: u32 = 64 * 1024;
pub(crate) const MAXIMUM_HEADER_FIELDS: usize = 64;
pub(crate) const MAXIMUM_HEADER_VALUE_BYTES: usize = 8 * 1024;

const DEFAULT_MAXIMUM_STREAMS: usize = 32;
const MAXIMUM_STREAMS: usize = 128;
const DEFAULT_CLOSE_TIMEOUT: Duration = Duration::from_secs(3);
const MAXIMUM_CLOSE_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_PAGE_ROWS: u32 = 1000;
const MAXIMUM_PAGE_ROWS: u32 = 4096;
const DEFAULT_MAXIMUM_PAGES: usize = 100;
const MAXIMUM_PAGES: usize = 10_000;
const DEFAULT_MAXIMUM_ROWS: usize = 100_000;
const MAXIMUM_ROWS: usize = 10_000_000;
const MAXIMUM_MESSAGE_BYTES: usize = 256 * 1024 * 1024;
const MAXIMUM_JSON_DEPTH: usize = 64;
const MAXIMUM_JSON_NODES: usize = 1_000_000;
const PROTOBUF_OVERHEAD_BYTES: usize = 10;
const MAXIMUM_SAFE_JSON_INTEGER: f64 = 9_007_199_254_740_991.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrpcQueryExecution {
    Materialized,
    Streaming,
    Auto,
}

impl GrpcQueryExecution {
    const fn wire(self) -> u32 {
        match self {
            Self::Materialized => 1,
            Self::Streaming => 2,
            Self::Auto => 3,
        }
    }
}

#[derive(Debug, Clone)]
pub struct GrpcClientOptions {
    maximum_streams: usize,
    close_timeout: Duration,
}

impl Default for GrpcClientOptions {
    fn default() -> Self {
        Self {
            maximum_streams: DEFAULT_MAXIMUM_STREAMS,
            close_timeout: DEFAULT_CLOSE_TIMEOUT,
        }
    }
}

impl GrpcClientOptions {
    #[must_use]
    pub const fn with_max_concurrent_streams(mut self, value: usize) -> Self {
        self.maximum_streams = value;
        self
    }

    #[must_use]
    pub const fn with_close_timeout(mut self, value: Duration) -> Self {
        self.close_timeout = value;
        self
    }

    #[must_use]
    pub const fn max_concurrent_streams(&self) -> usize {
        self.maximum_streams
    }

    #[must_use]
    pub const fn close_timeout(&self) -> Duration {
        self.close_timeout
    }

    pub(crate) fn validate(&self) -> Result<(), ClientError> {
        if !(1..=MAXIMUM_STREAMS).contains(&self.maximum_streams) {
            return Err(ClientError::configuration(
                "gRPC max concurrent streams must be within 1..=128",
            ));
        }
        if self.close_timeout.is_zero() || self.close_timeout > MAXIMUM_CLOSE_TIMEOUT {
            return Err(ClientError::configuration(
                "gRPC close timeout must be within 1ns..=30s",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct GrpcStreamOptions {
    purpose: Option<String>,
    workspace: Option<String>,
    page_rows: u32,
    execution: GrpcQueryExecution,
    maximum_pages: usize,
    maximum_rows: usize,
    maximum_stream_bytes: Option<usize>,
    total_timeout: Option<Duration>,
}

impl Default for GrpcStreamOptions {
    fn default() -> Self {
        Self {
            purpose: None,
            workspace: None,
            page_rows: DEFAULT_PAGE_ROWS,
            execution: GrpcQueryExecution::Materialized,
            maximum_pages: DEFAULT_MAXIMUM_PAGES,
            maximum_rows: DEFAULT_MAXIMUM_ROWS,
            maximum_stream_bytes: None,
            total_timeout: None,
        }
    }
}

impl GrpcStreamOptions {
    #[must_use]
    pub fn purpose(mut self, value: impl Into<String>) -> Self {
        self.purpose = Some(value.into());
        self
    }

    #[must_use]
    pub fn workspace(mut self, value: impl Into<String>) -> Self {
        self.workspace = Some(value.into());
        self
    }

    #[must_use]
    pub const fn page_rows(mut self, value: u32) -> Self {
        self.page_rows = value;
        self
    }

    #[must_use]
    pub const fn execution(mut self, value: GrpcQueryExecution) -> Self {
        self.execution = value;
        self
    }

    #[must_use]
    pub const fn max_pages(mut self, value: usize) -> Self {
        self.maximum_pages = value;
        self
    }

    #[must_use]
    pub const fn max_rows(mut self, value: usize) -> Self {
        self.maximum_rows = value;
        self
    }

    #[must_use]
    pub const fn max_stream_bytes(mut self, value: usize) -> Self {
        self.maximum_stream_bytes = Some(value);
        self
    }

    #[must_use]
    pub const fn total_timeout(mut self, value: Duration) -> Self {
        self.total_timeout = Some(value);
        self
    }

    #[must_use]
    pub fn purpose_value(&self) -> Option<&str> {
        self.purpose.as_deref()
    }

    #[must_use]
    pub fn workspace_value(&self) -> Option<&str> {
        self.workspace.as_deref()
    }

    #[must_use]
    pub const fn page_rows_value(&self) -> u32 {
        self.page_rows
    }

    #[must_use]
    pub const fn execution_value(&self) -> GrpcQueryExecution {
        self.execution
    }

    #[must_use]
    pub const fn max_pages_value(&self) -> usize {
        self.maximum_pages
    }

    #[must_use]
    pub const fn max_rows_value(&self) -> usize {
        self.maximum_rows
    }

    #[must_use]
    pub const fn max_stream_bytes_value(&self) -> Option<usize> {
        self.maximum_stream_bytes
    }

    #[must_use]
    pub const fn total_timeout_value(&self) -> Option<Duration> {
        self.total_timeout
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct GrpcQueryPage {
    rows: Vec<Value>,
    continuation: Option<String>,
    complete: bool,
    application_wire_bytes: usize,
}

impl GrpcQueryPage {
    #[must_use]
    pub fn rows(&self) -> &[Value] {
        &self.rows
    }

    #[must_use]
    pub fn continuation(&self) -> Option<&str> {
        self.continuation.as_deref()
    }

    #[must_use]
    pub const fn complete(&self) -> bool {
        self.complete
    }

    /// Returns the gRPC DATA payload bytes for this page, including the
    /// five-byte gRPC frame header and protobuf envelope but excluding HTTP/2
    /// framing, HPACK, TLS records, and lower transport layers.
    #[must_use]
    pub const fn application_wire_bytes(&self) -> usize {
        self.application_wire_bytes
    }
}

#[derive(Debug)]
pub(crate) struct PreparedGrpcStream {
    pub(crate) request_frame: Bytes,
    pub(crate) purpose: Option<String>,
    pub(crate) workspace: Option<String>,
    pub(crate) timeout: Duration,
    pub(crate) maximum_pages: usize,
    pub(crate) maximum_rows: usize,
    pub(crate) maximum_stream_bytes: usize,
    pub(crate) maximum_page_bytes: usize,
}

pub(crate) fn prepare_stream(
    config: &ClientConfig,
    query: &Value,
    options: GrpcStreamOptions,
) -> Result<PreparedGrpcStream, ClientError> {
    if !query.is_object() {
        return Err(ClientError::request("gRPC query must be a JSON object"));
    }
    validate_query_tree(query)?;
    if !(1..=MAXIMUM_PAGE_ROWS).contains(&options.page_rows) {
        return Err(ClientError::request(
            "gRPC page_rows must be within 1..=4096",
        ));
    }
    if !(1..=MAXIMUM_PAGES).contains(&options.maximum_pages) {
        return Err(ClientError::request(
            "gRPC max_pages must be within 1..=10000",
        ));
    }
    if !(1..=MAXIMUM_ROWS).contains(&options.maximum_rows) {
        return Err(ClientError::request(
            "gRPC max_rows must be within 1..=10000000",
        ));
    }
    let maximum_stream_bytes = options
        .maximum_stream_bytes
        .unwrap_or(config.max_response_bytes);
    if !(1..=MAXIMUM_MESSAGE_BYTES).contains(&maximum_stream_bytes) {
        return Err(ClientError::request(
            "gRPC max_stream_bytes must be within 1..=268435456",
        ));
    }
    let timeout = options.total_timeout.unwrap_or(config.request_timeout);
    if timeout.is_zero() || timeout > config.request_timeout {
        return Err(ClientError::request(
            "gRPC total timeout must be positive and not exceed client request timeout",
        ));
    }
    validate_request_context("gRPC", "purpose", options.purpose.as_deref())?;
    validate_request_context("gRPC", "workspace", options.workspace.as_deref())?;
    let query_json = serde_json::to_vec(query)
        .map_err(|_| ClientError::request("gRPC query must be finite UTF-8 JSON"))?;
    if query_json.len() > config.max_request_bytes {
        return Err(ClientError::RequestTooLarge {
            limit: config.max_request_bytes,
        });
    }
    let message = encode_request_message(&query_json, options.page_rows, options.execution);
    let request_frame = encode_grpc_frame(&message)?;
    Ok(PreparedGrpcStream {
        request_frame,
        purpose: options.purpose,
        workspace: options.workspace,
        timeout,
        maximum_pages: options.maximum_pages,
        maximum_rows: options.maximum_rows,
        maximum_stream_bytes,
        maximum_page_bytes: config.max_response_bytes,
    })
}

fn validate_query_tree(root: &Value) -> Result<(), ClientError> {
    let maximum_nodes = MAXIMUM_JSON_NODES.min(1024usize.max(MAXIMUM_MESSAGE_BYTES / 2));
    let mut pending = vec![(root, 1usize)];
    let mut nodes = 0usize;
    while let Some((value, depth)) = pending.pop() {
        nodes = nodes
            .checked_add(1)
            .ok_or_else(|| ClientError::request("gRPC query structure is excessive"))?;
        if depth > MAXIMUM_JSON_DEPTH || nodes > maximum_nodes {
            return Err(ClientError::request("gRPC query structure is excessive"));
        }
        match value {
            Value::Array(values) => {
                pending.extend(values.iter().map(|value| (value, depth + 1)));
            }
            Value::Object(values) => {
                pending.extend(values.values().map(|value| (value, depth + 1)));
            }
            Value::Number(number) => {
                let Some(value) = number.as_f64() else {
                    return Err(ClientError::request(
                        "gRPC query must contain finite JSON numbers",
                    ));
                };
                if !value.is_finite() {
                    return Err(ClientError::request(
                        "gRPC query must contain finite JSON numbers",
                    ));
                }
                if value.fract() == 0.0 && value.abs() > MAXIMUM_SAFE_JSON_INTEGER {
                    return Err(ClientError::request(
                        "gRPC query must contain safe JSON integers",
                    ));
                }
            }
            Value::Null | Value::Bool(_) | Value::String(_) => {}
        }
    }
    Ok(())
}

pub(crate) fn grpc_timeout(value: Duration) -> String {
    let nanos = value.as_nanos();
    for (suffix, divisor) in [
        ('n', 1u128),
        ('u', 1_000),
        ('m', 1_000_000),
        ('S', 1_000_000_000),
        ('M', 60_000_000_000),
        ('H', 3_600_000_000_000),
    ] {
        let count = nanos.div_ceil(divisor);
        if count <= 99_999_999 {
            return format!("{count}{suffix}");
        }
    }
    "99999999H".to_owned()
}

fn encode_request_message(
    query_json: &[u8],
    page_rows: u32,
    execution: GrpcQueryExecution,
) -> Vec<u8> {
    let mut output = Vec::with_capacity(query_json.len() + PROTOBUF_OVERHEAD_BYTES);
    output.push(0x0a);
    encode_varint(query_json.len() as u64, &mut output);
    output.extend_from_slice(query_json);
    output.push(0x10);
    encode_varint(u64::from(page_rows), &mut output);
    output.push(0x18);
    encode_varint(u64::from(execution.wire()), &mut output);
    output
}

fn encode_grpc_frame(message: &[u8]) -> Result<Bytes, ClientError> {
    let length = u32::try_from(message.len())
        .map_err(|_| ClientError::request("gRPC request message is too large"))?;
    let mut output = Vec::with_capacity(message.len() + 5);
    output.push(0);
    output.extend_from_slice(&length.to_be_bytes());
    output.extend_from_slice(message);
    Ok(Bytes::from(output))
}

fn encode_varint(mut value: u64, output: &mut Vec<u8>) {
    while value >= 0x80 {
        output.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

pub(crate) struct GrpcFrameDecoder {
    header: [u8; 5],
    header_bytes: usize,
    message: Vec<u8>,
    expected: Option<usize>,
    maximum_message_bytes: usize,
}

impl GrpcFrameDecoder {
    pub(crate) fn new(maximum_page_bytes: usize) -> Result<Self, ClientError> {
        let maximum_message_bytes = maximum_page_bytes
            .checked_add(PROTOBUF_OVERHEAD_BYTES)
            .ok_or(ClientError::ResponseTooLarge {
                limit: maximum_page_bytes,
            })?;
        Ok(Self {
            header: [0; 5],
            header_bytes: 0,
            message: Vec::new(),
            expected: None,
            maximum_message_bytes,
        })
    }

    pub(crate) fn push(&mut self, mut input: &[u8]) -> Result<Vec<Vec<u8>>, ClientError> {
        let mut messages = Vec::new();
        while !input.is_empty() {
            if self.expected.is_none() {
                let take = (5 - self.header_bytes).min(input.len());
                self.header[self.header_bytes..self.header_bytes + take]
                    .copy_from_slice(&input[..take]);
                self.header_bytes += take;
                input = &input[take..];
                if self.header_bytes == 5 {
                    if self.header[0] != 0 {
                        return Err(protocol("compressed gRPC response is unsupported"));
                    }
                    let expected =
                        u32::from_be_bytes(self.header[1..5].try_into().unwrap()) as usize;
                    if expected == 0 || expected > self.maximum_message_bytes {
                        return Err(ClientError::ResponseTooLarge {
                            limit: self.maximum_message_bytes,
                        });
                    }
                    self.message = Vec::with_capacity(expected);
                    self.expected = Some(expected);
                }
            } else {
                let expected = self.expected.unwrap();
                let take = (expected - self.message.len()).min(input.len());
                self.message.extend_from_slice(&input[..take]);
                input = &input[take..];
                if self.message.len() == expected {
                    messages.push(std::mem::take(&mut self.message));
                    self.expected = None;
                    self.header_bytes = 0;
                }
            }
        }
        Ok(messages)
    }

    pub(crate) fn finish(&self) -> Result<(), ClientError> {
        if self.header_bytes == 0 && self.expected.is_none() {
            Ok(())
        } else {
            Err(protocol("gRPC response ended with a truncated frame"))
        }
    }
}

pub(crate) fn decode_page_message(
    message: &[u8],
    maximum_page_bytes: usize,
) -> Result<(GrpcQueryPage, usize), ClientError> {
    if message.first() != Some(&0x0a) {
        return Err(protocol("gRPC page protobuf shape is invalid"));
    }
    let (length, consumed) = decode_varint(&message[1..])?;
    let length =
        usize::try_from(length).map_err(|_| protocol("gRPC page protobuf length is invalid"))?;
    let start = 1usize
        .checked_add(consumed)
        .ok_or_else(|| protocol("gRPC page protobuf length is invalid"))?;
    if length > maximum_page_bytes || start.checked_add(length) != Some(message.len()) {
        return Err(protocol("gRPC page protobuf shape is invalid"));
    }
    let page_json = &message[start..];
    let value = parse_strict_json(
        page_json,
        maximum_page_bytes,
        MAXIMUM_JSON_DEPTH,
        MAXIMUM_JSON_NODES.min(1024usize.max(maximum_page_bytes / 2)),
    )
    .map_err(|_| protocol("gRPC page is not bounded strict JSON"))?;
    let object = value
        .as_object()
        .ok_or_else(|| protocol("gRPC page JSON must be an object"))?;
    let rows = object
        .get("rows")
        .and_then(Value::as_array)
        .ok_or_else(|| protocol("gRPC page rows must be an array"))?
        .clone();
    let continuation = match object.get("continuation") {
        Some(Value::Null) => None,
        Some(Value::String(value)) if !value.is_empty() => Some(value.clone()),
        _ => return Err(protocol("gRPC page continuation is invalid")),
    };
    let complete = object
        .get("complete")
        .and_then(Value::as_bool)
        .ok_or_else(|| protocol("gRPC page complete must be a boolean"))?;
    Ok((
        GrpcQueryPage {
            rows,
            continuation,
            complete,
            application_wire_bytes: message.len() + 5,
        },
        page_json.len(),
    ))
}

fn decode_varint(input: &[u8]) -> Result<(u64, usize), ClientError> {
    let mut value = 0u64;
    for (index, byte) in input.iter().copied().take(10).enumerate() {
        if index == 9 && byte > 1 {
            return Err(protocol("gRPC protobuf varint is invalid"));
        }
        value |= u64::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            if index > 0 && byte == 0 {
                return Err(protocol("gRPC protobuf varint is non-canonical"));
            }
            return Ok((value, index + 1));
        }
    }
    Err(protocol("gRPC protobuf varint is truncated"))
}

pub(crate) struct StreamLimits {
    maximum_pages: usize,
    maximum_rows: usize,
    maximum_bytes: usize,
    pages: usize,
    rows: usize,
    bytes: usize,
    complete: bool,
}

impl StreamLimits {
    pub(crate) const fn new(prepared: &PreparedGrpcStream) -> Self {
        Self {
            maximum_pages: prepared.maximum_pages,
            maximum_rows: prepared.maximum_rows,
            maximum_bytes: prepared.maximum_stream_bytes,
            pages: 0,
            rows: 0,
            bytes: 0,
            complete: false,
        }
    }

    pub(crate) fn accept(
        &mut self,
        page: &GrpcQueryPage,
        page_bytes: usize,
    ) -> Result<(), ClientError> {
        if self.complete {
            return Err(protocol("gRPC stream returned data after complete page"));
        }
        let pages = self
            .pages
            .checked_add(1)
            .ok_or_else(|| ClientError::request("gRPC query stream exceeded max_pages"))?;
        let rows = self
            .rows
            .checked_add(page.rows.len())
            .ok_or_else(|| ClientError::request("gRPC query stream exceeded max_rows"))?;
        let bytes = self
            .bytes
            .checked_add(page_bytes)
            .ok_or(ClientError::ResponseTooLarge {
                limit: self.maximum_bytes,
            })?;
        if pages > self.maximum_pages {
            return Err(ClientError::request("gRPC query stream exceeded max_pages"));
        }
        if rows > self.maximum_rows {
            return Err(ClientError::request("gRPC query stream exceeded max_rows"));
        }
        if bytes > self.maximum_bytes {
            return Err(ClientError::ResponseTooLarge {
                limit: self.maximum_bytes,
            });
        }
        self.pages = pages;
        self.rows = rows;
        self.bytes = bytes;
        self.complete = page.complete;
        Ok(())
    }

    pub(crate) fn finish(&self) -> Result<(), ClientError> {
        if self.pages == 0 || !self.complete {
            Err(protocol("gRPC query stream ended without a complete page"))
        } else {
            Ok(())
        }
    }
}

pub(crate) fn protocol(message: &'static str) -> ClientError {
    ClientError::Protocol(message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_schema_golden_and_timeout_are_stable() {
        assert_eq!(GRPC_QUERY_PROTO_SHA256.len(), 64);
        let message = encode_request_message(
            br#"{"cypher":"RETURN 1"}"#,
            1000,
            GrpcQueryExecution::Materialized,
        );
        assert_eq!(
            hex(&message),
            "0a157b22637970686572223a2252455455524e2031227d10e8071801"
        );
        assert_eq!(grpc_timeout(Duration::from_secs(2)), "2000000u");
    }

    #[test]
    fn frame_and_page_codec_reject_drift_and_duplicates() {
        let json = br#"{"rows":[],"continuation":null,"complete":true}"#;
        let mut message = vec![0x0a, json.len() as u8];
        message.extend_from_slice(json);
        let mut frame = vec![0, 0, 0, 0, message.len() as u8];
        frame.extend_from_slice(&message);
        let mut decoder = GrpcFrameDecoder::new(1024).unwrap();
        let mut decoded = Vec::new();
        for byte in frame {
            decoded.extend(decoder.push(&[byte]).unwrap());
        }
        decoder.finish().unwrap();
        let (page, bytes) = decode_page_message(&decoded[0], 1024).unwrap();
        assert!(page.complete());
        assert_eq!(bytes, json.len());
        assert_eq!(page.application_wire_bytes(), decoded[0].len() + 5);

        let duplicate = br#"{"rows":[],"rows":[],"continuation":null,"complete":true}"#;
        let mut invalid = vec![0x0a, duplicate.len() as u8];
        invalid.extend_from_slice(duplicate);
        assert!(decode_page_message(&invalid, 1024).is_err());
        let mut unknown = message;
        unknown.extend_from_slice(&[0x10, 0x01]);
        assert!(decode_page_message(&unknown, 1024).is_err());

        let mut compressed = GrpcFrameDecoder::new(1024).unwrap();
        assert!(compressed.push(&[1, 0, 0, 0, 0]).is_err());
        let mut truncated = GrpcFrameDecoder::new(1024).unwrap();
        truncated.push(&[0, 0, 0, 0, 2, 0x0a]).unwrap();
        assert!(truncated.finish().is_err());

        let noncanonical_varint = [0x0a, 0x81, 0x00, b'x'];
        assert!(decode_page_message(&noncanonical_varint, 1024).is_err());
    }

    #[test]
    fn query_tree_rejects_unsafe_integer_but_allows_finite_fraction() {
        assert!(
            validate_query_tree(&serde_json::json!({
                "value": 9_007_199_254_740_992_u64
            }))
            .is_err()
        );
        assert!(
            validate_query_tree(&serde_json::json!({
                "value": 9_007_199_254_740_991_u64
            }))
            .is_ok()
        );
        assert!(
            validate_query_tree(&serde_json::json!({
                "value": 1.5_f64
            }))
            .is_ok()
        );
    }

    fn hex(bytes: &[u8]) -> String {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let mut output = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            output.push(DIGITS[(byte >> 4) as usize] as char);
            output.push(DIGITS[(byte & 0xf) as usize] as char);
        }
        output
    }
}
