use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Map, Value};

use crate::error::{TokenError, malformed};
use crate::json::parse_strict_json;

const MAXIMUM_TOKEN_BYTES: usize = 16 * 1_024;
const MAXIMUM_HEADER_BYTES: usize = 4 * 1_024;
const MAXIMUM_PAYLOAD_BYTES: usize = 12 * 1_024;
const MAXIMUM_SIGNATURE_BYTES: usize = 1_024;

pub(crate) struct ParsedJws<'a> {
    pub(crate) algorithm: String,
    pub(crate) key_id: String,
    pub(crate) payload: Value,
    pub(crate) signing_input: &'a [u8],
    pub(crate) signature: Vec<u8>,
}

pub(crate) fn parse_compact(token: &str) -> Result<ParsedJws<'_>, TokenError> {
    if token.is_empty() || token.len() > MAXIMUM_TOKEN_BYTES || !token.is_ascii() {
        return Err(malformed("compact JWS violates its byte boundary"));
    }
    let mut segments = token.split('.');
    let header_segment = segments.next().unwrap_or_default();
    let payload_segment = segments.next().unwrap_or_default();
    let signature_segment = segments.next().unwrap_or_default();
    if header_segment.is_empty()
        || payload_segment.is_empty()
        || signature_segment.is_empty()
        || segments.next().is_some()
    {
        return Err(malformed(
            "compact JWS must contain exactly three non-empty segments",
        ));
    }

    let header_bytes = decode_segment(header_segment, MAXIMUM_HEADER_BYTES)?;
    let payload_bytes = decode_segment(payload_segment, MAXIMUM_PAYLOAD_BYTES)?;
    let signature = decode_segment(signature_segment, MAXIMUM_SIGNATURE_BYTES)?;
    let header = parse_strict_json(&header_bytes, MAXIMUM_HEADER_BYTES, 8, 64)?;
    let header = header
        .as_object()
        .ok_or_else(|| malformed("protected JWS header must be an object"))?;
    validate_header_members(header)?;
    let algorithm = required_header_string(header, "alg", 32)?;
    let key_id = required_header_string(header, "kid", 128)?;
    if !key_id.bytes().all(is_token_safe_ascii) {
        return Err(malformed("JWS kid contains a non-token-safe character"));
    }
    if required_header_string(header, "typ", 16)? != "at+jwt" {
        return Err(malformed("JWS typ must be at+jwt"));
    }
    let payload = parse_strict_json(&payload_bytes, MAXIMUM_PAYLOAD_BYTES, 16, 1_024)?;
    if !payload.is_object() {
        return Err(malformed("JWS payload must be an object"));
    }
    let signing_input_length = header_segment
        .len()
        .checked_add(1)
        .and_then(|length| length.checked_add(payload_segment.len()))
        .ok_or_else(|| malformed("JWS signing input length overflow"))?;
    Ok(ParsedJws {
        algorithm,
        key_id,
        payload,
        signing_input: &token.as_bytes()[..signing_input_length],
        signature,
    })
}

fn validate_header_members(header: &Map<String, Value>) -> Result<(), TokenError> {
    if header.len() != 3
        || header
            .keys()
            .any(|name| !matches!(name.as_str(), "alg" | "kid" | "typ"))
    {
        return Err(malformed(
            "protected JWS header contains unsupported members",
        ));
    }
    Ok(())
}

fn required_header_string(
    header: &Map<String, Value>,
    name: &'static str,
    maximum_bytes: usize,
) -> Result<String, TokenError> {
    let value = header
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= maximum_bytes)
        .ok_or_else(|| malformed("protected JWS header member is missing or invalid"))?;
    Ok(value.to_owned())
}

fn decode_segment(encoded: &str, maximum_decoded_bytes: usize) -> Result<Vec<u8>, TokenError> {
    if encoded.contains('=') || !encoded.bytes().all(is_base64url_ascii) {
        return Err(malformed("JWS segment is not unpadded base64url"));
    }
    let maximum_encoded_bytes = maximum_decoded_bytes
        .checked_add(2)
        .and_then(|value| value.checked_div(3))
        .and_then(|value| value.checked_mul(4))
        .ok_or_else(|| malformed("JWS segment limit overflow"))?;
    if encoded.len() > maximum_encoded_bytes {
        return Err(malformed("JWS segment exceeds its decoded byte boundary"));
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| malformed("JWS segment is not valid base64url"))?;
    if decoded.len() > maximum_decoded_bytes || URL_SAFE_NO_PAD.encode(&decoded) != encoded {
        return Err(malformed("JWS segment is not canonical base64url"));
    }
    Ok(decoded)
}

fn is_base64url_ascii(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')
}

fn is_token_safe_ascii(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
}
