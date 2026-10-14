use std::{error::Error, fmt};

use serde_json::Value;

use crate::validation::validate_json;

pub const MAX_APPROVAL_REQUEST_BYTES: usize = 4 * 1024 * 1024;
const MAX_APPROVAL_REQUEST_DEPTH: usize = 64;
const MAX_APPROVAL_REQUEST_NODES: usize = 100_000;
const PREFIX: &str = "blake3:";
const DIGEST_BYTES: usize = 32;
const ENCODED_BYTES: usize = PREFIX.len() + DIGEST_BYTES * 2;
const DOMAIN: &str = "cognivium.mcp.approval.request.v1";

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ApprovalRequestDigest([u8; DIGEST_BYTES]);

impl ApprovalRequestDigest {
    pub fn for_value(value: &Value) -> Result<Self, ApprovalDigestError> {
        if !value.is_object() {
            return Err(ApprovalDigestError::InvalidRequest);
        }
        validate_json(
            value,
            MAX_APPROVAL_REQUEST_DEPTH,
            MAX_APPROVAL_REQUEST_NODES,
        )
        .map_err(|_| ApprovalDigestError::InvalidRequest)?;
        let mut canonical = Vec::new();
        encode_canonical(value, &mut canonical)?;
        if canonical.len() > MAX_APPROVAL_REQUEST_BYTES {
            return Err(ApprovalDigestError::InvalidRequest);
        }
        let mut hasher = blake3::Hasher::new_derive_key(DOMAIN);
        hasher.update(&canonical);
        Ok(Self(*hasher.finalize().as_bytes()))
    }

    pub fn parse(encoded: &str) -> Result<Self, ApprovalDigestError> {
        if encoded.len() != ENCODED_BYTES || !encoded.starts_with(PREFIX) {
            return Err(ApprovalDigestError::InvalidDigest);
        }
        let mut bytes = [0_u8; DIGEST_BYTES];
        decode_hex(&encoded.as_bytes()[PREFIX.len()..], &mut bytes)?;
        Ok(Self(bytes))
    }

    pub fn encode(&self) -> String {
        let mut encoded = String::with_capacity(ENCODED_BYTES);
        encoded.push_str(PREFIX);
        for byte in self.0 {
            use std::fmt::Write;
            write!(encoded, "{byte:02x}").expect("writing to String cannot fail");
        }
        encoded
    }
}

impl fmt::Debug for ApprovalRequestDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ApprovalRequestDigest([REDACTED])")
    }
}

impl fmt::Display for ApprovalRequestDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalDigestError {
    InvalidRequest,
    InvalidJson,
    InvalidDigest,
}

impl fmt::Display for ApprovalDigestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidRequest => "approval request violates its structural boundary",
            Self::InvalidJson => "approval request JSON is invalid or ambiguous",
            Self::InvalidDigest => "approval request digest is invalid",
        })
    }
}

impl Error for ApprovalDigestError {}

pub fn digest_request_json(bytes: &[u8]) -> Result<ApprovalRequestDigest, ApprovalDigestError> {
    if bytes.is_empty()
        || bytes.len() > MAX_APPROVAL_REQUEST_BYTES
        || bytes.starts_with(&[0xef, 0xbb, 0xbf])
    {
        return Err(ApprovalDigestError::InvalidJson);
    }
    crate::json_frame::validate_json_bytes(
        bytes,
        MAX_APPROVAL_REQUEST_DEPTH,
        MAX_APPROVAL_REQUEST_NODES,
    )
    .map_err(|_| ApprovalDigestError::InvalidJson)?;
    let value: Value =
        serde_json::from_slice(bytes).map_err(|_| ApprovalDigestError::InvalidJson)?;
    ApprovalRequestDigest::for_value(&value)
}

fn encode_canonical(value: &Value, output: &mut Vec<u8>) -> Result<(), ApprovalDigestError> {
    match value {
        Value::Null => output.extend_from_slice(b"null"),
        Value::Bool(true) => output.extend_from_slice(b"true"),
        Value::Bool(false) => output.extend_from_slice(b"false"),
        Value::Number(number) => output.extend_from_slice(number.to_string().as_bytes()),
        Value::String(string) => serde_json::to_writer(&mut *output, string)
            .map_err(|_| ApprovalDigestError::InvalidRequest)?,
        Value::Array(values) => {
            output.push(b'[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push(b',');
                }
                encode_canonical(value, output)?;
                check_size(output)?;
            }
            output.push(b']');
        }
        Value::Object(values) => {
            output.push(b'{');
            let mut keys: Vec<&String> = values.keys().collect();
            keys.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    output.push(b',');
                }
                serde_json::to_writer(&mut *output, key)
                    .map_err(|_| ApprovalDigestError::InvalidRequest)?;
                output.push(b':');
                encode_canonical(&values[key], output)?;
                check_size(output)?;
            }
            output.push(b'}');
        }
    }
    check_size(output)
}

fn check_size(output: &[u8]) -> Result<(), ApprovalDigestError> {
    if output.len() > MAX_APPROVAL_REQUEST_BYTES {
        Err(ApprovalDigestError::InvalidRequest)
    } else {
        Ok(())
    }
}

fn decode_hex(encoded: &[u8], output: &mut [u8]) -> Result<(), ApprovalDigestError> {
    if encoded.len() != output.len() * 2 {
        return Err(ApprovalDigestError::InvalidDigest);
    }
    for (pair, byte) in encoded.as_chunks::<2>().0.iter().zip(output) {
        *byte = (hex_digit(pair[0])? << 4) | hex_digit(pair[1])?;
    }
    Ok(())
}

fn hex_digit(byte: u8) -> Result<u8, ApprovalDigestError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(ApprovalDigestError::InvalidDigest),
    }
}
