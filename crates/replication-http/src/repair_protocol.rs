use cognivium_common::{Digest, StableError};
use reqwest::StatusCode;
use reqwest::header::HeaderMap;

use crate::ReplicationHttpError;

pub(crate) fn header_bytes(headers: &HeaderMap) -> Result<u64, StableError> {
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

pub(crate) fn tagged(digest: &Digest) -> String {
    format!("{}:{}", digest.algorithm, digest.value)
}

pub(crate) fn parse_tagged(value: &str) -> Result<Digest, StableError> {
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

pub(crate) fn transport(error: reqwest::Error) -> StableError {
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

pub(crate) fn retryable_status(status: StatusCode) -> bool {
    status.is_server_error()
        || matches!(
            status,
            StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_EARLY | StatusCode::TOO_MANY_REQUESTS
        )
}

pub(crate) fn protocol_header(error: ReplicationHttpError) -> StableError {
    protocol(error.to_string())
}

pub(crate) fn protocol(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_HTTP_PROTOCOL", message)
}
