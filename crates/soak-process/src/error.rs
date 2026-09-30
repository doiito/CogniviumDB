use cognivium_common::StableError;

pub(crate) fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("SOAK_PROCESS_INVALID", message)
}

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("SOAK_PROCESS_CORRUPT", message)
}

pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("SOAK_PROCESS_LIMIT", message)
}

pub(crate) fn io(context: &str, error: std::io::Error) -> StableError {
    StableError::new("SOAK_PROCESS_IO", format!("{context}: {error}"))
}
