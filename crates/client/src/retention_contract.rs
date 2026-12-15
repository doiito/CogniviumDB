//! Pure canonical command identity checks shared by administrative helpers.
use crate::{ClientError, RequestOptions};

pub(crate) fn canonical(value: &str, maximum: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum
        && value.trim() == value
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

pub(crate) fn require_key(options: &RequestOptions) -> Result<(), ClientError> {
    if !options
        .idempotency_key
        .as_deref()
        .is_some_and(|key| canonical(key, 512))
    {
        return Err(ClientError::request(
            "invalid retention write request or key",
        ));
    }
    Ok(())
}
