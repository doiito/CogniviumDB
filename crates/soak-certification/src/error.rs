use cognivium_common::StableError;

pub(crate) fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("SOAK_INVALID", message)
}

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("SOAK_CORRUPT", message)
}

pub(crate) fn conflict(message: impl Into<String>) -> StableError {
    StableError::new("SOAK_CONFLICT", message)
}

pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("SOAK_LIMIT", message)
}

pub(crate) fn io(context: &str, error: std::io::Error) -> StableError {
    StableError::new("SOAK_IO", format!("{context}: {error}"))
}
